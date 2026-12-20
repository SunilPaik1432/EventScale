"""Durable transactional outbox with claim leases, retry and provider idempotency."""
import asyncio, os, time, logging
import httpx
from .db import db, POSTGRES
log=logging.getLogger("eventscale.worker")
API_KEY=os.getenv("RESEND_API_KEY","")
FROM=os.getenv("EMAIL_FROM","")
ENABLED=os.getenv("EMAIL_WORKER","1")=="1"
MAX_ATTEMPTS=5

def claim():
 now=int(time.time())
 with db(True) as d:
  d.execute("UPDATE outbox SET state='dead',last_error='retry budget exhausted after expired lease' WHERE state='sending' AND lease_until<=? AND attempts>=?",(now,MAX_ATTEMPTS))
  j=d.one("""SELECT * FROM outbox WHERE attempts<? AND
    ((state='pending' AND available_at<=?) OR (state='sending' AND lease_until<=?))
    ORDER BY available_at,id LIMIT 1"""+(" FOR UPDATE SKIP LOCKED" if POSTGRES else ""),(MAX_ATTEMPTS,now,now))
  if not j: return None
  d.execute("UPDATE outbox SET state='sending',lease_until=?,attempts=attempts+1 WHERE id=?",(now+90,j["id"]))
  j["attempts"]+=1
  return j

def finish(j,provider_id=None,error=None,permanent=False,retry_after=None):
 with db(True) as d:
  if provider_id:
   d.execute("UPDATE outbox SET state='sent',provider_id=?,lease_until=0,last_error=NULL WHERE id=? AND attempts=?",(provider_id,j["id"],j["attempts"]))
  else:
   state="dead" if permanent or j["attempts"]>=MAX_ATTEMPTS else "pending"
   delay=retry_after if retry_after is not None else min(300,2**j["attempts"]*5)
   d.execute("UPDATE outbox SET state=?,last_error=?,available_at=?,lease_until=0 WHERE id=? AND attempts=?",(state,error,int(time.time())+delay,j["id"],j["attempts"]))

async def deliver(client,j):
 try:
  response=await client.post("https://api.resend.com/emails",headers={"Authorization":"Bearer "+API_KEY,"Idempotency-Key":j["id"]},json={"from":FROM,"to":[j["recipient"]],"subject":j["subject"],"text":j["body"]})
  if response.is_success:
   provider_id=response.json().get("id")
   if not provider_id: raise ValueError("Missing provider message id")
   await asyncio.to_thread(finish,j,provider_id)
  else:
   status=response.status_code
   retry_after=None
   if status==429:
    raw=response.headers.get("Retry-After")
    if raw and raw.isdigit(): retry_after=max(1,min(300,int(raw)))
   await asyncio.to_thread(finish,j,None,f"Resend HTTP {status}",400<=status<500 and status not in (408,409,429),retry_after)
 except (httpx.HTTPError,ValueError):
  await asyncio.to_thread(finish,j,None,"Resend transport/response error")

async def run(stop):
 if not ENABLED or not API_KEY or not FROM:
  log.warning("Email worker disabled or unconfigured: jobs remain pending, never marked sent")
  return
 async with httpx.AsyncClient(timeout=15) as client:
  while not stop.is_set():
   try:
    j=await asyncio.to_thread(claim)
    if j:
     await deliver(client,j)
     await asyncio.sleep(0.55) # conservative provider-rate pacing
    else: await asyncio.sleep(0.5)
   except asyncio.CancelledError: raise
   except Exception:
    log.exception("Outbox worker iteration failed")
    await asyncio.sleep(2)
