"""Reproducible HTTP burst tests, local isolated databases; never sends benchmark email.
Run from repository: python -m benchmarks.stress --levels 50,100,250,500,1000,2000 --repeats 2
"""
import argparse, asyncio, collections, json, os, platform, socket, subprocess, sys, tempfile, time, uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
import aiohttp
import jwt

ROOT=Path(__file__).resolve().parents[1]
SECRET="benchmark-only-not-for-deployment-123456789"
def token(user,role):
 return jwt.encode({"sub":user,"email":user+"@example.invalid","role":role,"iat":int(time.time()),"exp":int(time.time())+3600,"iss":"eventscale","aud":"eventscale-api"},SECRET,algorithm="HS256")
def connect(path):
 import sqlite3
 c=sqlite3.connect(path,timeout=20)
 c.execute("PRAGMA journal_mode=WAL")
 return c
def seed(path,customers):
 with connect(path) as c:
  c.execute("INSERT INTO users VALUES ('org','org@example.invalid','not-a-login-hash','organizer')")
  c.executemany("INSERT INTO users VALUES (?,?,?,'customer')",((f"u{i}",f"u{i}@example.invalid","not-a-login-hash") for i in range(customers)))
def seed_event(path,cap,existing=0):
 eid=uuid.uuid4().hex
 with connect(path) as c:
  c.execute("INSERT INTO events(id,organizer_id,title,description,location,starts_at,capacity,sold) VALUES (?,?,?,?,?,?,?,?)",(eid,"org","Benchmark event","Isolated stress run","Mumbai",(datetime.now(timezone.utc)+timedelta(days=30)).isoformat(),max(cap,existing),existing))
  if existing:
   c.executemany("INSERT INTO bookings VALUES (?,?,?,?,?,?)",((uuid.uuid4().hex,eid,f"u{i}",1,"seed",datetime.now(timezone.utc).isoformat()) for i in range(existing)))
 return eid
def audit(path,eid):
 with connect(path) as c:
  sold=c.execute("SELECT sold FROM events WHERE id=?",(eid,)).fetchone()[0]
  qty=c.execute("SELECT COALESCE(SUM(quantity),0) FROM bookings WHERE event_id=?",(eid,)).fetchone()[0]
  jobs=c.execute("SELECT COUNT(*) FROM outbox WHERE id LIKE ?",("event-"+eid+"-%",)).fetchone()[0]
  return {"sold":sold,"booked_quantity":qty,"inventory_consistent":sold==qty,"event_update_jobs":jobs}
def pct(data,q):
 if not data:return None
 return round(sorted(data)[min(len(data)-1,int((len(data)-1)*q))]*1000,2)

async def wait_ready(base):
 async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=1),trust_env=False) as s:
  for _ in range(100):
   try:
    async with s.get(base+"/ready") as r:
     if r.status==200:return
   except (aiohttp.ClientError,TimeoutError):pass
   await asyncio.sleep(.1)
 raise RuntimeError("API failed to start")

async def burst(base,eid,n,deadline,tokens,kind):
 connector=aiohttp.TCPConnector(limit=0,force_close=False)
 async with aiohttp.ClientSession(connector=connector,timeout=aiohttp.ClientTimeout(total=deadline),trust_env=False) as client:
  # All tasks wait on the same barrier. TCP establishment is part of latency.
  barrier=asyncio.Event()
  async def request(i):
   await barrier.wait()
   t=time.perf_counter()
   try:
    if kind=="booking":
     async with client.post(base+f"/api/v1/events/{eid}/bookings",json={"quantity":1},headers={"Authorization":"Bearer "+tokens[i],"Idempotency-Key":f"req-{i}"}) as r:
      await r.read(); status=str(r.status)
    else:
     async with client.patch(base+f"/api/v1/events/{eid}",json={"location":f"Location {i}"},headers={"Authorization":"Bearer "+tokens[0]}) as r:
      await r.read(); status=str(r.status)
   except asyncio.TimeoutError:status="timeout"
   except aiohttp.ClientError as e:status=type(e).__name__
   return status,time.perf_counter()-t
  tasks=[asyncio.create_task(request(i)) for i in range(n)]
  await asyncio.sleep(0)
  start=time.perf_counter(); barrier.set()
  results=await asyncio.gather(*tasks)
  seconds=time.perf_counter()-start
 counts=collections.Counter(s for s,_ in results)
 ok="201" if kind=="booking" else "200"
 good=counts[ok]; latency=[v for s,v in results if s==ok]
 return {"kind":kind,"concurrent":n,"success":good,"dropped_or_failed":n-good,"statuses":dict(counts),"success_pct":round(100*good/n,2),"elapsed_s":round(seconds,3),"success_per_s":round(good/seconds,2),"p50_ms":pct(latency,.50),"p95_ms":pct(latency,.95),"p99_ms":pct(latency,.99),"deadline_s":deadline,"passes_sla":good/n>=0.99 and bool(latency) and pct(latency,.95)<=1000}

async def trial(mode,args,kind,n,repetition):
 # Each trial starts a fresh server and database. Slow timed-out requests
 # cannot contaminate later levels or the event-update workload.
 with tempfile.TemporaryDirectory(prefix="eventscale-bench-") as td:
  path=str(Path(td)/"bench.db")
  sock=socket.socket();sock.bind(("127.0.0.1",0));port=sock.getsockname()[1];sock.close()
  base=f"http://127.0.0.1:{port}"
  env={**os.environ,"DATABASE_URL":"sqlite:///"+path,"JWT_SECRET":SECRET,"BOOKING_MODE":mode,"EMAIL_WORKER":"0","BOOKING_QUEUE_LIMIT":"8192","BOOKING_BATCH_SIZE":"64","BOOKING_BATCH_WINDOW_MS":"3"}
  log=open(Path(td)/"server.log","w")
  server=subprocess.Popen([sys.executable,"-m","uvicorn","app.main:app","--host","127.0.0.1","--port",str(port),"--no-access-log","--backlog","4096"],cwd=ROOT,env=env,stdout=log,stderr=log)
  try:
   await wait_ready(base)
   seed(path,max(n,args.fanout,20))
   users=[token(f"u{i}","customer") for i in range(max(n,20))]
   warm=seed_event(path,20)
   await burst(base,warm,20,args.deadline,users,"booking")
   if kind=="booking":
    eid=seed_event(path,n+10)
    row=await burst(base,eid,n,args.deadline,users,kind)
   else:
    eid=seed_event(path,args.fanout+10,args.fanout)
    row=await burst(base,eid,n,args.deadline,[token("org","organizer")],kind)
    row["fanout_customers"]=args.fanout
   # A client timeout does not imply a failed commit. Snapshot after draining,
   # then stop the instance so delayed requests never affect the next trial.
   await asyncio.sleep(0.5)
   if row["dropped_or_failed"]:
    previous=None;stable=0
    for _ in range(20):
     current=await asyncio.to_thread(audit,path,eid)
     if current==previous:stable+=1
     else:stable=0
     if stable>=3:break
     previous=current
     await asyncio.sleep(0.25)
   row.update(audit(path,eid));row.update(mode=mode,repetition=repetition)
   print(json.dumps(row),flush=True)
   return row
  finally:
   server.terminate()
   try:server.wait(timeout=12)
   except subprocess.TimeoutExpired:server.kill();server.wait()
   log.close()

async def run_mode(mode,args):
 rows=[]
 for kind,levels in (("booking",args.levels),("update",args.updates)):
  for n in levels:
   for repetition in range(1,args.repeats+1):
    rows.append(await trial(mode,args,kind,n,repetition))
 return rows

def csv_int(s):return [int(x) for x in s.split(",")]
async def main():
 p=argparse.ArgumentParser()
 p.add_argument("--levels",type=csv_int,default=csv_int("50,100,250,500,750,1000"))
 p.add_argument("--updates",type=csv_int,default=csv_int("5,15,30,60"))
 p.add_argument("--fanout",type=int,default=500)
 p.add_argument("--repeats",type=int,default=2)
 p.add_argument("--deadline",type=float,default=2.0)
 p.add_argument("--mode",choices=["baseline","optimized","both"],default="both")
 p.add_argument("--output",default="benchmarks/results.json")
 args=p.parse_args()
 rows=[]
 for mode in (["baseline","optimized"] if args.mode=="both" else [args.mode]):
  rows+=await run_mode(mode,args)
 report={"environment":{"platform":platform.platform(),"python":platform.python_version(),"cpu_count":os.cpu_count(),"database":"SQLite WAL, local disk","server":"1 uvicorn process; same host as load generator","email_worker":"disabled (isolated synthetic data)","scenario":"fresh server and database per trial; simultaneous one-request-per-user burst, no artificial delays; update bursts target the same event with fixed distinct customer fanout","sla":"at least 99% responses successful, successful request p95 <= 1000 ms; client deadline "+str(args.deadline)+" seconds"},"results":rows}
 Path(args.output).write_text(json.dumps(report,indent=2)+"\n")
if __name__=="__main__":asyncio.run(main())
