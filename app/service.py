import os, uuid
from collections import defaultdict
from datetime import datetime, timezone
from fastapi import HTTPException
from .db import db, POSTGRES

MODE=os.getenv("BOOKING_MODE","optimized")
if MODE not in ("baseline","optimized"): raise RuntimeError("Invalid BOOKING_MODE")
PG_STRATEGY=os.getenv("POSTGRES_BOOKING_STRATEGY","bulk")
if PG_STRATEGY not in ("bulk","savepoints"): raise RuntimeError("Invalid POSTGRES_BOOKING_STRATEGY")
BOOKING_STRATEGY="per-request" if MODE=="baseline" else ("bulk-postgres" if POSTGRES and PG_STRATEGY=="bulk" else "savepoint-batch")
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

def _bulk_values(d, statement, rows):
 """Build parameter placeholders only; all values remain bound parameters."""
 if rows:
  marks="("+",".join("?" for _ in rows[0])+")"
  d.execute(statement+",".join(marks for _ in rows),tuple(value for row in rows for value in row))

def postgres_batch_book(items):
 """Lock each affected event once, resolve retries in bulk, and commit atomic writes.

 Requests for one event retain FIFO order. Locks are taken in sorted event-ID
 order across batches to prevent multi-event lock-order deadlocks. Booking
 and outbox inserts remain in the same transaction; unexpected database
 errors roll back the complete batch, identical to the savepoint writer.
 """
 results=[None]*len(items)
 groups=defaultdict(list)
 for index,(eid,p,quantity,key) in enumerate(items):
  groups[eid].append((index,p,quantity,key))
 with db(True) as d:
  for eid in sorted(groups):
   group=groups[eid]
   event=event_lock(d,eid)
   if not event:
    for index,*_ in group: results[index]=HTTPException(404,"Event not found")
    continue
   # Query only the requested composite keys, not every booking for this event.
   keys=list(dict.fromkeys((p["sub"],key) for _,p,_,key in group))
   marks=",".join("(?,?)" for _ in keys)
   existing=d.all("SELECT b.* FROM bookings b JOIN (VALUES "+marks+
                  ") AS k(customer_id,idem_key) ON b.customer_id=k.customer_id AND b.idem_key=k.idem_key WHERE b.event_id=?",
                  (*[value for pair in keys for value in pair],eid))
   known={(b["customer_id"],b["idem_key"]):b for b in existing}
   sold=event["sold"]
   bookings=[]; jobs=[]
   for index,p,quantity,key in group:
    pair=(p["sub"],key)
    if pair in known:
     b=known[pair]
     results[index]=HTTPException(409,"Idempotency key already used with different quantity") if b["quantity"]!=quantity else {**b,"replayed":True}
     continue
    if event["status"]!="active" or datetime.fromisoformat(event["starts_at"])<=datetime.now(timezone.utc):
     results[index]=HTTPException(409,"Event not bookable")
     continue
    if sold+quantity>event["capacity"]:
     results[index]=HTTPException(409,"Insufficient tickets")
     continue
    bid=uid()
    b={"id":bid,"event_id":eid,"customer_id":p["sub"],"quantity":quantity,"idem_key":key,"created_at":now()}
    known[pair]=b
    results[index]={**b,"replayed":False}
    sold+=quantity
    bookings.append(tuple(b.values()))
    jobs.append(("booking-"+bid,p["email"],"Booking confirmed: "+event["title"],
                 f"Your booking {bid} is confirmed. Tickets: {quantity}. Event: {event['title']}. Location: {event['location']}. Starts: {event['starts_at']}.","booking"))
   if bookings:
    delta=sold-event["sold"]
    updated=d.execute("UPDATE events SET sold=sold+? WHERE id=? AND sold+?<=capacity AND status='active'",(delta,eid,delta))
    if updated.rowcount!=1: raise RuntimeError("Locked inventory changed unexpectedly")
    _bulk_values(d,"INSERT INTO bookings(id,event_id,customer_id,quantity,idem_key,created_at) VALUES ",bookings)
    _bulk_values(d,"INSERT INTO outbox(id,recipient,subject,body,kind) VALUES ",jobs)
 return results

def batch_book(items):
 """One transaction per batch; results are released only after commit.
 PostgreSQL groups writes; SQLite and explicit fallback use savepoints.
 """
 if POSTGRES and PG_STRATEGY=="bulk": return postgres_batch_book(items)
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
