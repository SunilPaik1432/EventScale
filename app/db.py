"""Portable SQL adapter: SQLite for reproducibility, PostgreSQL for hosted use."""
import os, sqlite3, threading
from contextlib import contextmanager
from pathlib import Path

URL = os.getenv("DATABASE_URL", "sqlite:///eventscale.db")
POSTGRES = URL.startswith(("postgres://","postgresql://"))
_POOL = None
_POOL_LOCK = threading.Lock()

def _get_pool():
 global _POOL
 if _POOL is None:
  with _POOL_LOCK:
   if _POOL is None:
    from psycopg.rows import dict_row
    from psycopg_pool import ConnectionPool
    min_size = max(1, int(os.getenv("DB_POOL_MIN", "1")))
    max_size = max(min_size, int(os.getenv("DB_POOL_MAX", "10")))
    timeout = float(os.getenv("DB_POOL_TIMEOUT", "10"))
    _POOL = ConnectionPool(
     conninfo=URL,
     min_size=min_size,
     max_size=max_size,
     timeout=timeout,
     open=True,
     kwargs={"row_factory": dict_row, "autocommit": True, "connect_timeout": 5},
    )
 return _POOL

def close_pool():
 global _POOL
 with _POOL_LOCK:
  if _POOL is not None:
   _POOL.close()
   _POOL = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
 id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, password TEXT NOT NULL,
 role TEXT NOT NULL CHECK(role IN ('organizer','customer'))
);
CREATE TABLE IF NOT EXISTS events (
 id TEXT PRIMARY KEY, organizer_id TEXT NOT NULL REFERENCES users(id),
 title TEXT NOT NULL, description TEXT NOT NULL, location TEXT NOT NULL,
 starts_at TEXT NOT NULL, capacity INTEGER NOT NULL CHECK(capacity > 0),
 sold INTEGER NOT NULL DEFAULT 0 CHECK(sold >= 0 AND sold <= capacity),
 version INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL DEFAULT 'active'
 CHECK(status IN ('active','cancelled'))
);
CREATE TABLE IF NOT EXISTS bookings (
 id TEXT PRIMARY KEY, event_id TEXT NOT NULL REFERENCES events(id),
 customer_id TEXT NOT NULL REFERENCES users(id), quantity INTEGER NOT NULL CHECK(quantity BETWEEN 1 AND 20),
 idem_key TEXT NOT NULL, created_at TEXT NOT NULL,
 UNIQUE(event_id,customer_id,idem_key)
);
CREATE TABLE IF NOT EXISTS outbox (
 id TEXT PRIMARY KEY, recipient TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL,
 kind TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','sending','sent','dead')),
 attempts INTEGER NOT NULL DEFAULT 0, available_at BIGINT NOT NULL DEFAULT 0,
 lease_until BIGINT NOT NULL DEFAULT 0, provider_id TEXT, last_error TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_owner ON events(organizer_id,id);
CREATE INDEX IF NOT EXISTS idx_events_status ON events(status,id);
CREATE INDEX IF NOT EXISTS idx_bookings_customer ON bookings(customer_id,id);
CREATE INDEX IF NOT EXISTS idx_bookings_event_customer ON bookings(event_id,customer_id);
CREATE INDEX IF NOT EXISTS idx_jobs_ready ON outbox(state,available_at,lease_until);
"""
class DB:
 def __init__(self):
  self._pooled = POSTGRES
  if POSTGRES:
   self.conn = _get_pool().getconn()
  else:
   self.conn=sqlite3.connect(URL.removeprefix("sqlite:///"), timeout=10, isolation_level=None)
   self.conn.row_factory=sqlite3.Row
   self.conn.execute("PRAGMA foreign_keys=ON")
   self.conn.execute("PRAGMA busy_timeout=10000")
   self.conn.execute("PRAGMA synchronous=NORMAL")
 def execute(self, sql, args=()):
  return self.conn.execute(sql.replace("?", "%s") if POSTGRES else sql,args)
 def one(self,sql,args=()):
  row=self.execute(sql,args).fetchone()
  return dict(row) if row is not None else None
 def all(self,sql,args=()):
  return [dict(x) for x in self.execute(sql,args).fetchall()]
 def begin(self,write=False):
  self.execute("BEGIN IMMEDIATE" if write and not POSTGRES else "BEGIN")
 def commit(self): self.execute("COMMIT")
 def rollback(self): self.execute("ROLLBACK")
 def close(self):
  if self._pooled:
   _get_pool().putconn(self.conn)
  else:
   self.conn.close()

@contextmanager
def db(write=False):
 d=DB()
 try:
  if write: d.begin(True)
  yield d
  if write: d.commit()
 except BaseException:
  if write:
   try: d.rollback()
   except Exception: pass
  raise
 finally: d.close()

def init():
 with db() as d:
  if not POSTGRES: d.execute("PRAGMA journal_mode=WAL")
  for statement in SCHEMA.split(";"):
   if statement.strip(): d.execute(statement)
