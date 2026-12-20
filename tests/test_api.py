import os, tempfile, unittest, asyncio
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
os.environ.setdefault("DATABASE_URL","sqlite:///"+str(Path(tempfile.mkdtemp())/"test.db"))
os.environ["JWT_SECRET"]="test-secret-not-for-production-123456789"
os.environ["EMAIL_WORKER"]="0"
os.environ.setdefault("BOOKING_MODE","optimized")
from fastapi.testclient import TestClient
from app.main import app
from app.db import db
from app import worker
import httpx

class EndToEnd(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.ctx=TestClient(app); cls.client=cls.ctx.__enter__()
  cls.org=cls.account("organizer","org")
  cls.other=cls.account("organizer","other")
  cls.c1=cls.account("customer","c1")
  cls.c2=cls.account("customer","c2")
 @classmethod
 def tearDownClass(cls): cls.ctx.__exit__(None,None,None)
 @classmethod
 def account(cls,role,name):
  data={"email":name+"@example.com","password":"strong-password","role":role}
  r=cls.client.post("/api/v1/auth/register",json=data); assert r.status_code==201,r.text
  r=cls.client.post("/api/v1/auth/login",json={k:data[k] for k in ("email","password")}); assert r.status_code==200,r.text
  return {"Authorization":"Bearer "+r.json()["access_token"]}
 def create(self,cap=5):
  r=self.client.post("/api/v1/events",headers=self.org,json={"title":"Tech Expo","location":"Mumbai","description":"Testing","starts_at":(datetime.now(timezone.utc)+timedelta(days=30)).isoformat(),"capacity":cap})
  self.assertEqual(r.status_code,201,r.text); return r.json()["id"]
 def book(self,eid,key,qty=1,who=None):
  return self.client.post(f"/api/v1/events/{eid}/bookings",json={"quantity":qty},headers={**(who or self.c1),"Idempotency-Key":key})
 def test_01_auth_rbac(self):
  self.assertEqual(self.client.get("/api/v1/auth/me").status_code,401)
  self.assertEqual(self.client.get("/api/v1/auth/me",headers={"Authorization":"Bearer bad"}).status_code,401)
  self.assertEqual(self.client.get("/api/v1/auth/me",headers=self.c1).json()["role"],"customer")
  data={"email":"c1@example.com","password":"strong-password","role":"customer"}
  self.assertEqual(self.client.post("/api/v1/auth/register",json=data).status_code,409)
  self.assertEqual(self.client.post("/api/v1/auth/login",json={"email":data["email"],"password":"wrong"}).status_code,401)
  eid=self.create()
  self.assertEqual(self.client.patch(f"/api/v1/events/{eid}",headers=self.c1,json={"title":"No"}).status_code,403)
  self.assertEqual(self.client.patch(f"/api/v1/events/{eid}",headers=self.other,json={"title":"No"}).status_code,403)
  self.assertEqual(self.book(eid,"no",who=self.org).status_code,403)
  self.assertEqual(self.client.get(f"/api/v1/events/{eid}").status_code,200)
  self.assertEqual(self.client.get(f"/api/v1/events/{eid}/bookings",headers=self.other).status_code,403)
 def test_02_idempotency_and_privacy(self):
  eid=self.create(4)
  a=self.book(eid,"repeat",2)
  self.assertEqual(a.status_code,201,a.text)
  b=self.book(eid,"repeat",2)
  self.assertEqual(b.json()["id"],a.json()["id"])
  self.assertTrue(b.json()["replayed"])
  self.assertEqual(self.book(eid,"repeat",1).status_code,409)
  self.assertEqual(self.book(eid,"different",3).status_code,409)
  self.assertEqual(self.client.get("/api/v1/events/"+eid).json()["available"],2)
  bid=a.json()["id"]
  self.assertEqual(self.client.get("/api/v1/bookings/"+bid,headers=self.c2).status_code,404)
  self.assertEqual(self.client.get("/api/v1/bookings/"+bid+"/notification",headers=self.c1).json()["state"],"pending")
  with db() as d: self.assertEqual(d.one("SELECT COUNT(*) AS n FROM outbox WHERE id=?",("booking-"+bid,))["n"],1)
 def test_03_concurrent_no_oversell(self):
  eid=self.create(10)
  with ThreadPoolExecutor(max_workers=40) as pool:
   res=list(pool.map(lambda i:self.book(eid,"race-"+str(i)).status_code,range(40)))
  self.assertEqual(res.count(201),10,res)
  self.assertEqual(res.count(409),30,res)
  with db() as d:
   self.assertEqual(d.one("SELECT SUM(quantity) AS n FROM bookings WHERE event_id=?",(eid,))["n"],10)
   self.assertEqual(d.one("SELECT sold FROM events WHERE id=?",(eid,))["sold"],10)
 def test_04_concurrent_retries(self):
  eid=self.create(20)
  with ThreadPoolExecutor(max_workers=16) as pool:
   res=list(pool.map(lambda _:self.book(eid,"same"),range(16)))
  self.assertTrue(all(r.status_code==201 for r in res))
  self.assertEqual(len({r.json()["id"] for r in res}),1)
  self.assertEqual(self.client.get("/api/v1/events/"+eid).json()["sold"],1)
 def test_05_update_fanout(self):
  eid=self.create()
  self.book(eid,"a"); self.book(eid,"b"); self.book(eid,"c",who=self.c2)
  r=self.client.patch(f"/api/v1/events/{eid}",headers=self.org,json={"location":"Pune"})
  self.assertEqual(r.status_code,200,r.text)
  self.assertEqual(r.json()["version"],2)
  self.client.patch(f"/api/v1/events/{eid}",headers=self.org,json={"location":"Pune"})
  with db() as d:
   j=d.all("SELECT recipient,body FROM outbox WHERE id LIKE ?",("event-"+eid+"-%",))
   self.assertEqual({x["recipient"] for x in j},{"c1@example.com","c2@example.com"})
   self.assertEqual(len(j),2)
   self.assertEqual(len(self.client.get(f"/api/v1/events/{eid}/notifications/me",headers=self.c1).json()),1)
   self.assertTrue(all("Pune" in x["body"] for x in j))
  self.assertEqual(self.client.patch(f"/api/v1/events/{eid}",headers=self.org,json={"capacity":2}).status_code,409)
  self.assertEqual(self.client.delete(f"/api/v1/events/{eid}",headers=self.org).status_code,200)
  self.assertEqual(self.book(eid,"cancelled").status_code,409)
 def test_06_validation(self):
  eid=self.create()
  self.assertEqual(self.book(eid,"badqty",0).status_code,422)
  self.assertEqual(self.client.post(f"/api/v1/events/{eid}/bookings",headers=self.c1,json={"quantity":1}).status_code,422)
  self.assertEqual(self.client.patch(f"/api/v1/events/{eid}",headers=self.org,json={"title":None}).status_code,422)
 def test_07_outbox_provider_contract(self):
  with db(True) as d:
   d.execute("DELETE FROM outbox")
   d.execute("INSERT INTO outbox(id,recipient,subject,body,kind) VALUES (?,?,?,?,?)",("contract","test@example.com","Test","Body","booking"))
  j=worker.claim(); self.assertEqual(j["id"],"contract")
  seen=[]
  async def handler(req):
   seen.append(req)
   return httpx.Response(200,json={"id":"mock-provider-id"})
  async def send():
   async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c: await worker.deliver(c,j)
  asyncio.run(send())
  self.assertEqual(seen[0].headers["Idempotency-Key"],"contract")
  self.assertEqual(str(seen[0].url),"https://api.resend.com/emails")
  with db() as d:
   result=d.one("SELECT * FROM outbox WHERE id='contract'")
   self.assertEqual(result["state"],"sent")
   self.assertEqual(result["provider_id"],"mock-provider-id")
 def test_08_worker_retry(self):
  with db(True) as d:
   d.execute("INSERT INTO outbox(id,recipient,subject,body,kind) VALUES (?,?,?,?,?)",("retry","test@example.com","Test","Body","event_update"))
  j=worker.claim()
  async def send():
   async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:httpx.Response(429))) as c: await worker.deliver(c,j)
  asyncio.run(send())
  with db() as d:
   result=d.one("SELECT * FROM outbox WHERE id='retry'")
   self.assertEqual(result["state"],"pending")
   self.assertEqual(result["attempts"],1)
   self.assertGreater(result["available_at"],0)
if __name__=="__main__": unittest.main(verbosity=2)
