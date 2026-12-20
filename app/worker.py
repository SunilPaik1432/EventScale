"""Durable transactional outbox with claim leases, retry and provider idempotency."""
import asyncio, os, time, logging, uuid
import httpx
from .db import db, POSTGRES
log=logging.getLogger("eventscale.worker")
PROVIDER=os.getenv("EMAIL_PROVIDER","resend").strip().lower()
if PROVIDER not in ("resend","brevo"):
 raise RuntimeError("EMAIL_PROVIDER must be resend or brevo")
API_KEY=os.getenv("BREVO_API_KEY" if PROVIDER=="brevo" else "RESEND_API_KEY","")
FROM=os.getenv("BREVO_SENDER_EMAIL" if PROVIDER=="brevo" else "EMAIL_FROM","")
BREVO_SENDER_NAME=os.getenv("BREVO_SENDER_NAME","EventScale")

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
  if PROVIDER=="brevo":
   # The provider's deduplication token stays stable across leases and retries.
   # No automatic cross-provider failover: an ambiguous timeout may have sent mail.
   key=str(uuid.uuid5(uuid.NAMESPACE_URL,"eventscale:outbox:"+j["id"]))
   response=await client.post("https://api.brevo.com/v3/smtp/email",
    headers={"api-key":API_KEY,"Accept":"application/json"},
    json={"sender":{"name":BREVO_SENDER_NAME,"email":FROM},"to":[{"email":j["recipient"]}],
          "subject":j["subject"],"textContent":j["body"],"headers":{"idempotencyKey":key}})
   id_field="messageId"
  else:
   response=await client.post("https://api.resend.com/emails",headers={"Authorization":"Bearer "+API_KEY,"Idempotency-Key":j["id"]},json={"from":FROM,"to":[j["recipient"]],"subject":j["subject"],"text":j["body"]})
   id_field="id"
  label="Brevo" if PROVIDER=="brevo" else "Resend"
  if response.is_success:
   provider_id=response.json().get(id_field)
   if not provider_id: raise ValueError("Missing provider message id")
   await asyncio.to_thread(finish,j,provider_id)
  else:
   status=response.status_code
   retry_after=None
   if status==429:
    raw=response.headers.get("Retry-After")
    if raw and raw.isdigit(): retry_after=max(1,min(300,int(raw)))
   # A provider-reported duplicate requires reconciliation; do not fabricate a
   # message ID or submit the same content through another provider.
   error=f"{label} HTTP {status}"
   if PROVIDER=="brevo" and status==400:
    try:
     if response.json().get("code")=="duplicate_parameter":
      error="Brevo duplicate_parameter; reconcile in provider logs"
    except (ValueError,AttributeError):
     pass
   await asyncio.to_thread(finish,j,None,error,400<=status<500 and status not in (408,409,429),retry_after)
 except (httpx.HTTPError,ValueError,AttributeError):
  label="Brevo" if PROVIDER=="brevo" else "Resend"
  await asyncio.to_thread(finish,j,None,f"{label} transport/response error")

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
