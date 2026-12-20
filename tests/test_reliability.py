"""Failure-injection and concurrency regression cases; never sends real email."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch
import uuid

os.environ.setdefault("DATABASE_URL", "sqlite:///" + str(Path(tempfile.mkdtemp()) / "reliability.db"))
os.environ["JWT_SECRET"] = "test-secret-not-for-production-123456789"
os.environ["EMAIL_WORKER"] = "0"

import httpx
import jwt
from fastapi.testclient import TestClient
from app import worker
from app.db import DB, db, POSTGRES
from app.service import MODE, PG_STRATEGY, batch_book
from fastapi import HTTPException
from app.main import app
from app import security


class Reliability(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ctx = TestClient(app, raise_server_exceptions=False)
        cls.client = cls.ctx.__enter__()
        cls.org = cls.account("organizer")
        cls.customer = cls.account("customer")
        cls.other = cls.account("customer")

    @classmethod
    def tearDownClass(cls):
        cls.ctx.__exit__(None, None, None)

    @classmethod
    def account(cls, role):
        data = dict(email=uuid.uuid4().hex+"@example.invalid", password="test-only-password", role=role)
        registration = cls.client.post("/api/v1/auth/register", json=data)
        assert registration.status_code == 201, registration.text
        login = cls.client.post("/api/v1/auth/login", json={k:data[k] for k in ("email","password")})
        assert login.status_code == 200, login.text
        return {"Authorization": "Bearer " + login.json()["access_token"]}

    def event(self, capacity=40):
        r = self.client.post("/api/v1/events", headers=self.org, json=dict(
            title="Reliability fixture", description="Synthetic test", location="Mumbai",
            starts_at=(datetime.now(timezone.utc)+timedelta(days=30)).isoformat(), capacity=capacity))
        self.assertEqual(r.status_code, 201, r.text)
        return r.json()["id"]

    def book(self, eid, key, who=None):
        return self.client.post(f"/api/v1/events/{eid}/bookings",
            headers={**(who or self.customer), "Idempotency-Key":key}, json={"quantity":1})

    def test_transaction_rolls_back_inventory_and_booking_if_outbox_insert_fails(self):
        eid = self.event()
        execute = DB.execute
        def fail_outbox(d, statement, args=()):
            if "INSERT INTO outbox" in statement:
                raise RuntimeError("injected outbox write failure")
            return execute(d, statement, args)
        with patch.object(DB,"execute",fail_outbox):
            self.assertIn(self.book(eid,"retryable").status_code, (500,503))
        with db() as d:
            self.assertEqual(d.one("SELECT sold FROM events WHERE id=?",(eid,))["sold"],0)
            self.assertEqual(d.one("SELECT COUNT(*) AS n FROM bookings WHERE event_id=?",(eid,))["n"],0)
        r = self.book(eid,"retryable")
        self.assertEqual(r.status_code,201,r.text)
        self.assertEqual(self.book(eid,"retryable").json()["id"],r.json()["id"])
        with db() as d:
            self.assertEqual(d.one("SELECT sold FROM events WHERE id=?",(eid,))["sold"],1)
            self.assertEqual(d.one("SELECT COUNT(*) AS n FROM outbox WHERE id=?",("booking-"+r.json()["id"],))["n"],1)

    def test_event_update_and_fanout_are_atomic_on_insert_failure(self):
        eid = self.event()
        self.assertEqual(self.book(eid,"one").status_code,201)
        execute = DB.execute
        def fail_outbox(d, statement, args=()):
            if "INSERT INTO outbox" in statement:
                raise RuntimeError("injected fanout write failure")
            return execute(d, statement, args)
        with patch.object(DB,"execute",fail_outbox):
            r = self.client.patch(f"/api/v1/events/{eid}", headers=self.org, json={"location":"Pune"})
            self.assertEqual(r.status_code,500,r.text)
        with db() as d:
            self.assertEqual(d.one("SELECT version,location FROM events WHERE id=?",(eid,)),{"version":1,"location":"Mumbai"})
            self.assertEqual(d.one("SELECT COUNT(*) AS n FROM outbox WHERE id LIKE ?",("event-"+eid+"-%",))["n"],0)
        update=self.client.patch(f"/api/v1/events/{eid}", headers=self.org,json={"location":"Pune"})
        self.assertEqual(update.status_code,200,update.text)
        with db() as d:
            self.assertEqual(d.one("SELECT COUNT(*) AS n FROM outbox WHERE id LIKE ?",("event-"+eid+"-%",))["n"],1)
        self.assertEqual(self.client.get(f"/api/v1/events/{eid}/notifications/me",headers=self.other).status_code,404)

    def test_concurrent_update_versions_and_distinct_customer_fanout(self):
        eid=self.event()
        for who,key in ((self.customer,"a"),(self.customer,"b"),(self.other,"c")):
            self.assertEqual(self.book(eid,key,who).status_code,201)
        def change(i):
            return self.client.patch(f"/api/v1/events/{eid}", headers=self.org,json={"location":f"Venue-{i}"})
        with ThreadPoolExecutor(max_workers=12) as pool:
            responses=list(pool.map(change,range(12)))
        self.assertTrue(all(r.status_code==200 for r in responses),[r.status_code for r in responses])
        self.assertEqual(sorted(r.json()["version"] for r in responses),list(range(2,14)))
        with db() as d:
            rows=d.all("SELECT id,recipient FROM outbox WHERE id LIKE ?",("event-"+eid+"-%",))
        self.assertEqual(len(rows),24)
        self.assertEqual(len({r["id"] for r in rows}),24)
        for version in range(2,14):
            recipients={r["recipient"] for r in rows if r["id"].startswith(f"event-{eid}-{version}-")}
            self.assertEqual(len(recipients),2)

    def test_expired_worker_lease_recovery_and_stale_ack_fencing(self):
        job="lease-"+uuid.uuid4().hex
        with db(True) as d:
            d.execute("DELETE FROM outbox")
            d.execute("INSERT INTO outbox(id,recipient,subject,body,kind) VALUES (?,?,?,?,?)",
                      (job,"test@example.invalid","Synthetic","Synthetic","booking"))
        first=worker.claim()
        self.assertEqual(first["id"],job)
        with db(True) as d:
            d.execute("UPDATE outbox SET lease_until=0 WHERE id=?",(job,))
        second=worker.claim()
        self.assertEqual(second["attempts"],2)
        worker.finish(first,provider_id="stale-provider-id")
        with db() as d:
            self.assertEqual(d.one("SELECT state FROM outbox WHERE id=?",(job,))["state"],"sending")
        worker.finish(second,provider_id="current-provider-id")
        with db() as d:
            self.assertEqual(d.one("SELECT state,provider_id FROM outbox WHERE id=?",(job,)),
                             {"state":"sent","provider_id":"current-provider-id"})

    def test_parallel_worker_claims_are_unique(self):
        ids=["parallel-"+uuid.uuid4().hex for _ in range(24)]
        with db(True) as d:
            d.execute("DELETE FROM outbox")
            for job in ids:
                d.execute("INSERT INTO outbox(id,recipient,subject,body,kind) VALUES (?,?,?,?,?)",
                          (job,"test@example.invalid","Synthetic","Synthetic","booking"))
        with ThreadPoolExecutor(max_workers=12) as pool:
            claimed=list(pool.map(lambda _:worker.claim(),range(24)))
        self.assertTrue(all(claimed))
        self.assertEqual({j["id"] for j in claimed},set(ids))
        self.assertIsNone(worker.claim())

    def test_provider_retry_after_and_terminal_403(self):
        job="provider-"+uuid.uuid4().hex
        with db(True) as d:
            d.execute("DELETE FROM outbox")
            d.execute("INSERT INTO outbox(id,recipient,subject,body,kind) VALUES (?,?,?,?,?)",
                      (job,"test@example.invalid","Synthetic","Synthetic","booking"))
        async def deliver(j, response):
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _:response)) as client:
                await worker.deliver(client,j)
        before=int(time.time())
        asyncio.run(deliver(worker.claim(),httpx.Response(429,headers={"Retry-After":"47"})))
        with db(True) as d:
            r=d.one("SELECT state,available_at,attempts FROM outbox WHERE id=?",(job,))
            self.assertEqual(r["state"],"pending")
            self.assertGreaterEqual(r["available_at"],before+47)
            self.assertLessEqual(r["available_at"],int(time.time())+47)
            d.execute("UPDATE outbox SET available_at=0 WHERE id=?",(job,))
        asyncio.run(deliver(worker.claim(),httpx.Response(403)))
        with db() as d:
            self.assertEqual(d.one("SELECT state,last_error FROM outbox WHERE id=?",(job,)),
                             {"state":"dead","last_error":"Resend HTTP 403"})

    @unittest.skipUnless(POSTGRES and MODE=="optimized" and PG_STRATEGY=="bulk","PostgreSQL bulk batch only")
    def test_postgres_bulk_batch_multi_event_fifo_and_idempotency(self):
        first, second = self.event(2), self.event(3)
        a=jwt.decode(self.customer["Authorization"].split(" ",1)[1],options={"verify_signature":False})
        b=jwt.decode(self.other["Authorization"].split(" ",1)[1],options={"verify_signature":False})
        results=batch_book([
            (first,a,1,"same"),
            (second,a,2,"other-event"),
            (first,a,1,"same"),
            (first,a,2,"same"),
            (first,b,1,"new"),
            (first,a,1,"sold-out"),
            ("missing-event",a,1,"missing"),
            (second,b,1,"remaining")
        ])
        self.assertEqual(results[0]["id"],results[2]["id"])
        self.assertTrue(results[2]["replayed"])
        self.assertIsInstance(results[3],HTTPException)
        self.assertEqual(results[3].status_code,409)
        self.assertEqual(results[5].status_code,409)
        self.assertEqual(results[6].status_code,404)
        self.assertEqual(self.client.get(f"/api/v1/events/{first}").json()["sold"],2)
        self.assertEqual(self.client.get(f"/api/v1/events/{second}").json()["sold"],3)
        ids=[results[i]["id"] for i in (0,1,4,7)]
        with db() as d:
            for bid in ids:
                self.assertEqual(d.one("SELECT COUNT(*) AS n FROM outbox WHERE id=?",("booking-"+bid,))["n"],1)

    def test_jwt_tamper_expiry_and_audience(self):
        original=self.customer["Authorization"].split(" ",1)[1]
        payload=jwt.decode(original,options={"verify_signature":False})
        foreign=jwt.encode({**payload,"role":"organizer"},"different-signing-secret-32-characters",algorithm="HS256")
        expired=jwt.encode({**payload,"exp":int(time.time())-1},security.SECRET,algorithm="HS256")
        wrong_aud=jwt.encode({**payload,"aud":"different-api"},security.SECRET,algorithm="HS256")
        for invalid in (foreign,expired,wrong_aud):
            self.assertEqual(self.client.get("/api/v1/auth/me",headers={"Authorization":"Bearer "+invalid}).status_code,401)


if __name__ == "__main__":
    unittest.main(verbosity=2)
