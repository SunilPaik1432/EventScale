"""Repeat the HTTP comparison on a disposable, loopback-only PostgreSQL cluster.

Linux: pip install -r requirements-dev.txt pgserver==0.1.4
python -m benchmarks.postgres_stress --levels 100,250,500,750,1000,1500 --updates 5,15,30,60 --repeats 2
Or pass --pg-bin /path/to/postgresql/bin (initdb, pg_ctl).
Never uses DATABASE_URL inherited from the shell, or calls a hosted API.
"""
import argparse
import asyncio
from contextlib import contextmanager
from datetime import datetime, timezone, timedelta
import hashlib
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import tempfile
import time
import uuid

import psycopg
from psycopg import sql
from benchmarks.stress import ROOT, SECRET, burst, csv_int, token, wait_ready


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def cluster(pg_bin):
    """Create a fresh temporary cluster restricted to localhost."""
    if not pg_bin:
        import pgserver
        pg_bin = Path(pgserver.__file__).parent / "pginstall/bin"
    else:
        pg_bin = Path(pg_bin)
    with tempfile.TemporaryDirectory(prefix="eventscale-pg-") as td:
        data = Path(td) / "data"
        port = free_port()
        subprocess.run([str(pg_bin / "initdb"), "-D", str(data), "-U", "bench",
                        "--no-locale", "-E", "UTF8", "-A", "trust"], check=True,
                       stdout=subprocess.DEVNULL)
        ctl = [str(pg_bin / "pg_ctl"), "-D", str(data)]
        subprocess.run(ctl + ["-l", str(Path(td) / "postgres.log"), "-o",
                               f"-h 127.0.0.1 -p {port} -k ''", "-w", "start"],
                       check=True, stdout=subprocess.DEVNULL)
        try:
            yield f"postgresql://bench@127.0.0.1:{port}"
        finally:
            subprocess.run(ctl + ["-m", "fast", "-w", "stop"],
                           check=True, stdout=subprocess.DEVNULL)


def seed(dsn, n, fanout, kind):
    existing = fanout if kind == "update" else 0
    eid, warm = uuid.uuid4().hex, uuid.uuid4().hex
    start = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
    now = datetime.now(timezone.utc).isoformat()
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cursor:
            cursor.execute("INSERT INTO users VALUES ('org','org@example.invalid','not-a-login-hash','organizer')")
            cursor.executemany("INSERT INTO users VALUES (%s,%s,'not-a-login-hash','customer')",
                               [(f"u{i}", f"u{i}@example.invalid") for i in range(max(n, fanout, 20))])
            for event, capacity, sold in [(warm, 20, 0), (eid, max(n, existing) + 10, existing)]:
                cursor.execute("""INSERT INTO events(id, organizer_id,title,description,location,starts_at,capacity,sold)
                    VALUES (%s,'org','Benchmark event','Isolated PostgreSQL','Mumbai',%s,%s,%s)""",
                               (event, start, capacity, sold))
            if existing:
                cursor.executemany("INSERT INTO bookings VALUES (%s,%s,%s,1,'seed',%s)",
                                   [(uuid.uuid4().hex, eid, f"u{i}", now) for i in range(existing)])
    return eid, warm


def audit(dsn, eid, existing):
    with psycopg.connect(dsn) as conn:
        sold, cap, rev = conn.execute("SELECT sold,capacity,version FROM events WHERE id=%s", (eid,)).fetchone()
        count, qty = conn.execute("SELECT COUNT(*),COALESCE(SUM(quantity),0) FROM bookings WHERE event_id=%s", (eid,)).fetchone()
        missing = conn.execute("""SELECT COUNT(*) FROM bookings b LEFT JOIN outbox o ON o.id='booking-' || b.id
            WHERE b.event_id=%s AND b.idem_key<>'seed' AND o.id IS NULL""", (eid,)).fetchone()[0]
        jobs = conn.execute("SELECT COUNT(*) FROM outbox WHERE id LIKE %s", ("event-" + eid + "-%",)).fetchone()[0]
        expected = (rev - 1) * existing
        return dict(sold=sold, capacity=cap, committed_bookings=count-existing,
                    booked_quantity=qty, inventory_consistent=0 <= sold == qty <= cap,
                    missing_booking_jobs=missing, update_revisions=rev-1,
                    event_update_jobs=jobs, expected_update_jobs=expected,
                    outbox_consistent=missing == 0 and jobs == expected)


async def trial(cluster_url, args, mode, kind, n, rep):
    name = "bench_" + uuid.uuid4().hex
    with psycopg.connect(cluster_url + "/postgres", autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = cluster_url + "/" + name
    row = None
    try:
        with tempfile.TemporaryDirectory(prefix="eventscale-http-") as td:
            port = free_port()
            base = f"http://127.0.0.1:{port}"
            env = {**os.environ, "DATABASE_URL": dsn, "JWT_SECRET": SECRET,
                   "APP_ENV": "development", "REGISTRATION_CODE": "",
                   "RESEND_API_KEY": "", "EMAIL_FROM": "", "EMAIL_WORKER": "0",
                   "BOOKING_MODE": mode, "BOOKING_QUEUE_LIMIT": "8192",
                   "BOOKING_BATCH_SIZE": "64", "BOOKING_BATCH_WINDOW_MS": "3",
                   "DB_POOL_MIN": "1", "DB_POOL_MAX": "10", "DB_POOL_TIMEOUT": "10",
                   "POSTGRES_BOOKING_STRATEGY": args.strategy}
            log_path = Path(td) / "server.log"
            with log_path.open("w") as log:
                proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "app.main:app",
                                         "--host", "127.0.0.1", "--port", str(port),
                                         "--no-access-log", "--backlog", "4096"],
                                        cwd=ROOT, env=env, stdout=log, stderr=log)
                try:
                    await wait_ready(base)
                    eid, warm = seed(dsn, n, args.fanout, kind)
                    users = [token(f"u{i}", "customer") for i in range(max(n, 20))]
                    warmup = await burst(base, warm, 20, 5, users, "booking")
                    if warmup["success"] != 20:
                        raise RuntimeError(f"Warmup failed: {warmup}")
                    row = await burst(base, eid, n, args.deadline,
                                      users if kind == "booking" else [token("org", "organizer")], kind)
                except Exception:
                    print(log_path.read_text()[-6000:], file=sys.stderr)
                    raise
                finally:
                    # Graceful shutdown drains already-accepted work before auditing.
                    proc.terminate()
                    try:
                        proc.wait(timeout=35)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
                        raise RuntimeError("Server did not drain; trial invalid")
            assert row is not None
            row.update(audit(dsn, eid, args.fanout if kind == "update" else 0),
                       mode=mode, repetition=rep, fanout_customers=args.fanout if kind=="update" else 0)
            assert row["inventory_consistent"] and row["outbox_consistent"], row
            row["commits_after_client_failure"] = max(0, (row["committed_bookings"] if kind=="booking" else row["update_revisions"]) - row["success"])
            print(json.dumps(row), flush=True)
            return row
    finally:
        with psycopg.connect(cluster_url + "/postgres", autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


def fingerprints():
    return {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted((ROOT/"app").glob("*.py"))}


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--pg-bin")
    p.add_argument("--levels", type=csv_int, default=csv_int("100,250,500,750,1000,1500"))
    p.add_argument("--updates", type=csv_int, default=csv_int("5,15,30,60"))
    p.add_argument("--fanout", type=int, default=500)
    p.add_argument("--repeats", type=int, default=2)
    p.add_argument("--deadline", type=float, default=2.0)
    p.add_argument("--mode", choices=("baseline","optimized","both"), default="both")
    p.add_argument("--strategy", choices=("bulk","savepoints"), default="bulk")
    p.add_argument("--output", default="benchmarks/postgres-results.json")
    args = p.parse_args()
    with cluster(args.pg_bin) as url:
        with psycopg.connect(url + "/postgres") as conn:
            version = conn.execute("SELECT version()").fetchone()[0]
            max_conn = conn.execute("SHOW max_connections").fetchone()[0]
        report = {"environment": {"database": version, "max_connections": max_conn,
                  "platform": platform.platform(), "python": platform.python_version(),
                  "cpu_count": os.cpu_count(), "cpu_affinity": len(os.sched_getaffinity(0)) if hasattr(os,"sched_getaffinity") else None,
                  "server": "single local Uvicorn process; loopback PostgreSQL; same host as client",
                  "pool": "min=1 max=10 in BOTH paths (current GitHub code)",
                  "postgres_booking_strategy": args.strategy, "queue_limit":8192,"batch_size":64,"batch_window_ms":3,
                  "email_worker": "disabled; all fixture emails example.invalid",
                  "sla": f">=99% success and successful p95 <=1000ms; client deadline {args.deadline}s",
                  "isolation": "fresh PostgreSQL database and API server per trial",
                  "source_sha256": fingerprints()}, "results": []}
        # Interleave comparison to reduce effects from changing host load.
        for kind, levels in (("booking", args.levels), ("update", args.updates)):
            for n in levels:
                for rep in range(1, args.repeats+1):
                    modes = (("baseline", "optimized") if rep % 2 else ("optimized", "baseline")) if args.mode=="both" else (args.mode,)
                    for mode in modes:
                        report["results"].append(await trial(url, args, mode, kind, n, rep))
                        Path(args.output).write_text(json.dumps(report, indent=2)+"\n")


if __name__ == "__main__":
    asyncio.run(main())
