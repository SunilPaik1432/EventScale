import asyncio, os, re, logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Literal
from fastapi import FastAPI, Depends, HTTPException, Header, Query
from pydantic import BaseModel, Field, ConfigDict, field_validator
from starlette.concurrency import run_in_threadpool
from .db import db, init, close_pool
from .security import password_hash,password_ok,token,normalized_email,principal,require
from .service import MODE,BOOKING_STRATEGY,uid,event_view,direct_book,batch_book,change_event
from . import worker

BATCH_SIZE=int(os.getenv("BOOKING_BATCH_SIZE","64"))
QUEUE_LIMIT=int(os.getenv("BOOKING_QUEUE_LIMIT","4096"))
BATCH_WINDOW=float(os.getenv("BOOKING_BATCH_WINDOW_MS","3"))/1000
DEMO_CODE=os.getenv("REGISTRATION_CODE","")
if os.getenv("APP_ENV")=="production" and len(DEMO_CODE)<12:
 raise RuntimeError("REGISTRATION_CODE must be at least 12 characters in production")
class BatchWriter:
 def __init__(self): self.q=asyncio.Queue(maxsize=QUEUE_LIMIT)
 async def submit(self,item):
  f=asyncio.get_running_loop().create_future()
  try: self.q.put_nowait((item,f))
  except asyncio.QueueFull: raise HTTPException(503,"Booking queue full; retry with the same idempotency key",headers={"Retry-After":"1"})
  return await asyncio.shield(f)
 async def run(self):
  while True:
   first=await self.q.get()
   group=[first]
   if BATCH_WINDOW: await asyncio.sleep(BATCH_WINDOW)
   while len(group)<BATCH_SIZE:
    try: group.append(self.q.get_nowait())
    except asyncio.QueueEmpty: break
   try: results=await asyncio.to_thread(batch_book,[x[0] for x in group])
   except Exception:
    logging.exception("Booking transaction failed")
    results=[HTTPException(503,"Booking database unavailable; retry with the same idempotency key")]*len(group)
   for (_,f),result in zip(group,results):
    if not f.done():
     if isinstance(result,Exception): f.set_exception(result)
     else: f.set_result(result)
    self.q.task_done()

@asynccontextmanager
async def lifespan(app):
 await asyncio.to_thread(init)
 stop=asyncio.Event()
 app.state.writer=BatchWriter()
 jobs=[asyncio.create_task(worker.run(stop))]
 if MODE=="optimized": jobs.append(asyncio.create_task(app.state.writer.run()))
 yield
 if MODE=="optimized":
  try: await asyncio.wait_for(app.state.writer.q.join(),15)
  except TimeoutError: pass
 stop.set()
 for t in jobs: t.cancel()
 await asyncio.gather(*jobs,return_exceptions=True)
 await asyncio.to_thread(close_pool)

app=FastAPI(title="EventScale",version="1.0.0",description="Role-based, transaction-safe event booking and email notifications.",lifespan=lifespan)
organizer=require("organizer")
customer=require("customer")

class Register(BaseModel):
 model_config=ConfigDict(extra="forbid")
 email:str=Field(min_length=5,max_length=254)
 password:str=Field(min_length=8,max_length=128)
 role:Literal["customer","organizer"]
 registration_code:str|None=None

class Login(BaseModel):
 model_config=ConfigDict(extra="forbid")
 email:str=Field(max_length=254)
 password:str=Field(min_length=1,max_length=128)

def start_time(v):
 if v.tzinfo is None or v.utcoffset() is None: raise ValueError("Timezone required")
 if v<=datetime.now(timezone.utc): raise ValueError("Event must start in the future")
 return v.astimezone(timezone.utc)

class EventCreate(BaseModel):
 model_config=ConfigDict(extra="forbid",str_strip_whitespace=True)
 title:str=Field(min_length=1,max_length=140)
 description:str=Field(default="",max_length=2000)
 location:str=Field(min_length=1,max_length=250)
 starts_at:datetime
 capacity:int=Field(ge=1,le=10_000_000)
 @field_validator("starts_at")
 @classmethod
 def time_valid(cls,v): return start_time(v)

class EventPatch(BaseModel):
 model_config=ConfigDict(extra="forbid",str_strip_whitespace=True)
 title:str|None=Field(default=None,min_length=1,max_length=140)
 description:str|None=Field(default=None,max_length=2000)
 location:str|None=Field(default=None,min_length=1,max_length=250)
 starts_at:datetime|None=None
 capacity:int|None=Field(default=None,ge=1,le=10_000_000)
 @field_validator("starts_at")
 @classmethod
 def time_valid(cls,v): return start_time(v) if v else v

class BookingCreate(BaseModel):
 model_config=ConfigDict(extra="forbid")
 quantity:int=Field(ge=1,le=20)

@app.get("/")
def root(): return {"service":"EventScale","docs":"/docs","mode":MODE}

@app.get("/health")
def health():
 queue={"pending":0,"sending":0,"sent":0,"dead":0}
 try:
  with db() as d:
   for row in d.all("SELECT state, COUNT(*) AS cnt FROM outbox GROUP BY state"):
    if row["state"] in queue: queue[row["state"]]=int(row["cnt"])
 except Exception:
  queue=None
 return {"status":"ok","mode":MODE,"booking_strategy":BOOKING_STRATEGY,"email_provider":worker.PROVIDER,"email_configured":bool(worker.API_KEY and worker.FROM and worker.ENABLED),"outbox":queue}

@app.get("/ready")
def ready():
 with db() as d: d.one("SELECT 1 AS ok")
 return {"status":"ready"}

@app.post("/api/v1/auth/register",status_code=201)
def register(v:Register):
 import hmac
 if DEMO_CODE and not hmac.compare_digest(v.registration_code or "",DEMO_CODE): raise HTTPException(403,"Registration code required")
 email=normalized_email(v.email)
 hashed=password_hash(v.password)
 user={"id":uid(),"email":email,"role":v.role}
 with db(True) as d:
  if not d.execute("INSERT INTO users(id,email,password,role) VALUES (?,?,?,?) ON CONFLICT(email) DO NOTHING",(user["id"],email,hashed,v.role)).rowcount: raise HTTPException(409,"Email already registered")
 return user

@app.post("/api/v1/auth/login")
def login(v:Login):
 email=normalized_email(v.email)
 with db() as d: u=d.one("SELECT * FROM users WHERE email=?",(email,))
 if not u or not password_ok(v.password,u["password"]): raise HTTPException(401,"Invalid credentials")
 return {"access_token":token(u),"token_type":"bearer"}

@app.get("/api/v1/auth/me")
def me(p=Depends(principal)): return {"id":p["sub"],"email":p["email"],"role":p["role"]}

@app.post("/api/v1/events",status_code=201)
def create_event(v:EventCreate,p=Depends(organizer)):
 eid=uid()
 with db(True) as d:
  d.execute("INSERT INTO events(id,organizer_id,title,description,location,starts_at,capacity) VALUES (?,?,?,?,?,?,?)",(eid,p["sub"],v.title,v.description,v.location,v.starts_at.isoformat(),v.capacity))
  return event_view(d.one("SELECT * FROM events WHERE id=?",(eid,)))

@app.get("/api/v1/events")
def events(limit:int=Query(30,ge=1,le=100),after:str=""):
 with db() as d:
  rows=d.all("SELECT * FROM events WHERE status='active' AND id>? ORDER BY id LIMIT ?",(after,limit+1))
 return {"items":[event_view(e) for e in rows[:limit]],"next_cursor":rows[limit-1]["id"] if len(rows)>limit else None}

@app.get("/api/v1/organizer/events")
def owned(p=Depends(organizer),limit:int=Query(30,ge=1,le=100),after:str=""):
 with db() as d: return [event_view(e) for e in d.all("SELECT * FROM events WHERE organizer_id=? AND id>? ORDER BY id LIMIT ?",(p["sub"],after,limit))]

@app.get("/api/v1/events/{eid}")
def detail(eid:str):
 with db() as d: e=d.one("SELECT * FROM events WHERE id=?",(eid,))
 if not e: raise HTTPException(404,"Event not found")
 return event_view(e)

@app.patch("/api/v1/events/{eid}")
def patch(eid:str,v:EventPatch,p=Depends(organizer)):
 values=v.model_dump(exclude_unset=True)
 if any(x is None for x in values.values()): raise HTTPException(422,"Fields cannot be null")
 if "starts_at" in values: values["starts_at"]=values["starts_at"].isoformat()
 return change_event(eid,p,values)

@app.delete("/api/v1/events/{eid}")
def cancel(eid:str,p=Depends(organizer)): return change_event(eid,p,{},True)

@app.post("/api/v1/events/{eid}/bookings",status_code=201)
async def create_booking(eid:str,v:BookingCreate,p=Depends(customer),key:str=Header(alias="Idempotency-Key",min_length=1,max_length=100)):
 if not re.fullmatch(r"[A-Za-z0-9_.:-]+",key): raise HTTPException(422,"Invalid idempotency key")
 item=(eid,p,v.quantity,key)
 if MODE=="baseline": return await run_in_threadpool(direct_book,*item)
 return await app.state.writer.submit(item)

@app.get("/api/v1/bookings/me")
def my_bookings(p=Depends(customer),limit:int=Query(30,ge=1,le=100),after:str=""):
 with db() as d: return d.all("SELECT * FROM bookings WHERE customer_id=? AND id>? ORDER BY id LIMIT ?",(p["sub"],after,limit))

@app.get("/api/v1/bookings/{bid}")
def booking(bid:str,p=Depends(customer)):
 with db() as d: b=d.one("SELECT * FROM bookings WHERE id=? AND customer_id=?",(bid,p["sub"]))
 if not b: raise HTTPException(404,"Booking not found")
 return b

@app.get("/api/v1/events/{eid}/bookings")
def event_bookings(eid:str,p=Depends(organizer),limit:int=Query(30,ge=1,le=100),after:str=""):
 with db() as d:
  e=d.one("SELECT organizer_id FROM events WHERE id=?",(eid,))
  if not e: raise HTTPException(404,"Event not found")
  if e["organizer_id"]!=p["sub"]: raise HTTPException(403,"Not the event owner")
  return d.all("SELECT id,event_id,customer_id,quantity,created_at FROM bookings WHERE event_id=? AND id>? ORDER BY id LIMIT ?",(eid,after,limit))

@app.get("/api/v1/bookings/{bid}/notification")
def confirmation_status(bid:str,p=Depends(customer)):
 with db() as d:
  b=d.one("SELECT id FROM bookings WHERE id=? AND customer_id=?",(bid,p["sub"]))
  if not b: raise HTTPException(404,"Booking not found")
  return d.one("SELECT state,attempts,provider_id,last_error FROM outbox WHERE id=?",("booking-"+bid,))

@app.get("/api/v1/events/{eid}/notifications/me")
def update_status(eid:str,p=Depends(customer),limit:int=Query(30,ge=1,le=100)):
 """A customer can see only their own event-update notification records."""
 with db() as d:
  if not d.one("SELECT id FROM bookings WHERE event_id=? AND customer_id=? LIMIT 1",(eid,p["sub"])):
   raise HTTPException(404,"No booking for this event")
  return d.all("SELECT id,state,attempts,provider_id,last_error FROM outbox WHERE kind='event_update' AND recipient=? AND id LIKE ? ORDER BY id DESC LIMIT ?",(p["email"],"event-"+eid+"-%-"+p["sub"],limit))
