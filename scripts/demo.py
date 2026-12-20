"""Live demo against a deployment. Use addresses you own/control; sends real emails."""
import argparse, getpass, time, uuid
from datetime import datetime, timedelta, timezone
import httpx

p=argparse.ArgumentParser()
p.add_argument("base_url")
p.add_argument("--organizer-email",required=True)
p.add_argument("--customer-email",required=True)
p.add_argument("--wait",type=int,default=45)
args=p.parse_args()
code=getpass.getpass("Registration code (blank for local dev): ")
password=getpass.getpass("Account password (8+ characters; existing accounts must use this password): ")
client=httpx.Client(base_url=args.base_url.rstrip("/"),timeout=25)
def call(method,path,expected,**kwargs):
 r=client.request(method,path,**kwargs)
 if r.status_code not in expected: raise RuntimeError(f"{method} {path}: HTTP {r.status_code}: {r.text}")
 print(f"{method} {path} -> HTTP {r.status_code}",flush=True)
 return r.json()
def account(email,role):
 call("POST","/api/v1/auth/register",[201,409],json={"email":email,"password":password,"role":role,"registration_code":code})
 login=call("POST","/api/v1/auth/login",[200],json={"email":email,"password":password})
 h={"Authorization":"Bearer "+login["access_token"]}
 actual=call("GET","/api/v1/auth/me",[200],headers=h)
 if actual["role"]!=role:raise RuntimeError("Wrong account role")
 return h
health=call("GET","/health",[200]); print("Health:",health)
if not health["email_configured"]: raise SystemExit("Real email worker is not configured. Set Resend variables first.")
org=account(args.organizer_email,"organizer"); customer=account(args.customer_email,"customer")
event=call("POST","/api/v1/events",[201],headers=org,json={"title":"EventScale Developer Demo","location":"Mumbai","description":"Live API demonstration","capacity":5,"starts_at":(datetime.now(timezone.utc)+timedelta(days=30)).isoformat()})
eid=event["id"]
call("GET","/api/v1/events",[200])
call("PATCH",f"/api/v1/events/{eid}",[403],headers=customer,json={"location":"Unauthorized"})
key=uuid.uuid4().hex
booking=call("POST",f"/api/v1/events/{eid}/bookings",[201],headers={**customer,"Idempotency-Key":key},json={"quantity":2})
bid=booking["id"]; print("Booking:",booking)
retry=call("POST",f"/api/v1/events/{eid}/bookings",[201],headers={**customer,"Idempotency-Key":key},json={"quantity":2})
assert retry["id"]==bid and retry["replayed"]
inventory=call("GET",f"/api/v1/events/{eid}",[200]); print("Available tickets:",inventory["available"]); assert inventory["available"]==3
updated=call("PATCH",f"/api/v1/events/{eid}",[200],headers=org,json={"location":"Pune"})
print("Updated:",updated)
until=time.monotonic()+args.wait
while time.monotonic()<until:
 state=call("GET",f"/api/v1/bookings/{bid}/notification",[200],headers=customer)
 updates=call("GET",f"/api/v1/events/{eid}/notifications/me",[200],headers=customer)
 print("Confirmation:",state,"Event update:",updates,flush=True)
 if state["state"]=="sent" and updates and all(x["state"]=="sent" for x in updates):
  print("Both messages accepted by Resend. Open your inbox to verify delivery.");break
 if state["state"]=="dead" or any(x["state"]=="dead" for x in updates):
  raise SystemExit("Email provider rejected a message; inspect dashboard and configuration.")
 time.sleep(2)
else:raise SystemExit("Still pending; check the producer/worker and Resend delivery logs.")
