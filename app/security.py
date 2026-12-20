import base64, hashlib, hmac, os, re, secrets, time
import jwt
from fastapi import Depends, HTTPException
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

SECRET=os.getenv("JWT_SECRET")
if not SECRET:
 if os.getenv("APP_ENV")=="production":
  raise RuntimeError("JWT_SECRET is mandatory in production")
 SECRET=secrets.token_urlsafe(48)
if len(SECRET)<32: raise RuntimeError("JWT_SECRET must be at least 32 characters")

def password_hash(password):
 salt=os.urandom(16)
 digest=hashlib.scrypt(password.encode(),salt=salt,n=2**14,r=8,p=1)
 return base64.b64encode(salt+digest).decode()

def password_ok(password,stored):
 raw=base64.b64decode(stored)
 return hmac.compare_digest(raw[16:],hashlib.scrypt(password.encode(),salt=raw[:16],n=2**14,r=8,p=1))

def token(user):
 now=int(time.time())
 return jwt.encode({"sub":user["id"],"role":user["role"],"email":user["email"],"iat":now,"exp":now+3600,"iss":"eventscale","aud":"eventscale-api"},SECRET,algorithm="HS256")

bearer=HTTPBearer(auto_error=False)
async def principal(credentials: HTTPAuthorizationCredentials|None=Depends(bearer)):
 if not credentials: raise HTTPException(401,"Bearer token required")
 try:
  payload=jwt.decode(credentials.credentials,SECRET,algorithms=["HS256"],audience="eventscale-api",issuer="eventscale",options={"require":["sub","role","email","exp","iat"]})
  if payload["role"] not in ("organizer","customer"): raise ValueError()
  return payload
 except (jwt.PyJWTError,ValueError,TypeError): raise HTTPException(401,"Invalid or expired token")
def require(role):
 async def check(p=Depends(principal)):
  if p["role"]!=role: raise HTTPException(403,"Role not permitted")
  return p
 return check

def normalized_email(email):
 email=email.strip().lower()
 if len(email)>254 or not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+",email): raise HTTPException(422,"Invalid email")
 return email
