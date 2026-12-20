import os, uuid
from datetime import datetime, timezone
from fastapi import HTTPException
from .db import db, POSTGRES

MODE=os.getenv("BOOKING_MODE","optimized")
if MODE not in ("baseline","optimized"): raise RuntimeError("Invalid BOOKING_MODE")
def uid(): return uuid.uuid4().hex
def now(): return datetime.now(timezone.utc).isoformat()
def event_view(e):
 return {**e,"available":e["capacity"]-e["sold"]}
def event_lock(d,eid):
 return d.one("SELECT * FROM events WHERE id=?"+(" FOR UPDATE" if POSTGRES else ""),(eid,))
def enqueue(d,job_id,recipient,subject,body,kind):
 d.execute("INSERT INTO outbox(id,recipient,subject,body,kind) VALUES (?,?,?,?,?) ON CONFLICT(id) DO NOTHING",(job_id,recipient,subject,body,kind))

def book(d,eid,p,quantity,key,mode):
 e=event_lock(d,eid)
 if not e: raise HTTPException(404,"Event not found")
 existing=d.one("SELECT * FROM bookings WHERE event_id=? AND customer_id=? AND idem_key=?",(eid,p["sub"],key))
 if existing:
  if existing["quantity"]!=quantity: raise HTTPException(409,"Idempotency key already used with different quantity")
  return {**existing,"replayed":True}
 if e["status"]!="active" or datetime.fromisoformat(e["starts_at"])<=datetime.now(timezone.utc):
  raise HTTPException(409,"Event not bookable")
 if mode=="baseline":
  if e["capacity"]-e["sold"]<quantity: raise HTTPException(409,"Insufficient tickets")
  d.execute("UPDATE events SET sold=? WHERE id=?",(e["sold"]+quantity,eid))
 else:
  changed=d.execute("UPDATE events SET sold=sold+? WHERE id=? AND sold+?<=capacity AND status='active'",(quantity,eid,quantity))
  if changed.rowcount!=1: raise HTTPException(409,"Insufficient tickets")
 bid=uid()
 b={"id":bid,"event_id":eid,"customer_id":p["sub"],"quantity":quantity,"idem_key":key,"created_at":now()}
 d.execute("INSERT INTO bookings(id,event_id,customer_id,quantity,idem_key,created_at) VALUES (?,?,?,?,?,?)",tuple(b.values()))
 enqueue(d,"booking-"+bid,p["email"],"Booking confirmed: "+e["title"],f"Your booking {bid} is confirmed. Tickets: {quantity}. Event: {e['title']}. Location: {e['location']}. Starts: {e['starts_at']}.","booking")
 return {**b,"replayed":False}

def direct_book(eid,p,quantity,key):
 with db(True) as d: return book(d,eid,p,quantity,key,"baseline")

def batch_book(items):
 """One transaction per batch; savepoints isolate business errors.
 Results are released only after the transaction commits."""
 results=[]
 with db(True) as d:
  for eid,p,quantity,key in items:
   d.execute("SAVEPOINT item")
   try:
    result=book(d,eid,p,quantity,key,"optimized")
    d.execute("RELEASE SAVEPOINT item")
    results.append(result)
   except HTTPException as exc:
    d.execute("ROLLBACK TO SAVEPOINT item")
    d.execute("RELEASE SAVEPOINT item")
    results.append(exc)
 return results

def change_event(eid,p,changes,cancel=False):
 with db(True) as d:
  event=event_lock(d,eid)
  if not event: raise HTTPException(404,"Event not found")
  if event["organizer_id"]!=p["sub"]: raise HTTPException(403,"Not the event owner")
  if event["status"]!="active": raise HTTPException(409,"Event cancelled")
  if changes.get("capacity",event["capacity"])<event["sold"]: raise HTTPException(409,"Capacity cannot be below sold tickets")
  modifications={k:v for k,v in changes.items() if v!=event[k]}
  if cancel: modifications["status"]="cancelled"
  if not modifications: return event_view(event)
  modifications["version"]=event["version"]+1
  d.execute("UPDATE events SET "+",".join(k+"=?" for k in modifications)+" WHERE id=?",(*modifications.values(),eid))
  e=d.one("SELECT * FROM events WHERE id=?",(eid,))
  subject=("Event cancelled: " if cancel else "Event updated: ")+e["title"]
  body=f"Event {e['title']} is {e['status']}. Location: {e['location']}. Starts: {e['starts_at']}. Description: {e['description']}. Event revision: {e['version']}."
  prefix=f"event-{eid}-{e['version']}-"
  if MODE=="baseline":
   for recipient in d.all("SELECT DISTINCT u.id,u.email FROM bookings b JOIN users u ON u.id=b.customer_id WHERE b.event_id=?",(eid,)):
    enqueue(d,prefix+recipient["id"],recipient["email"],subject,body,"event_update")
  else:
   d.execute("""INSERT INTO outbox(id,recipient,subject,body,kind)
     SELECT DISTINCT ? || u.id,u.email,?,?,'event_update'
     FROM bookings b JOIN users u ON u.id=b.customer_id WHERE b.event_id=?
     ON CONFLICT(id) DO NOTHING""",(prefix,subject,body,eid))
  return event_view(e)
