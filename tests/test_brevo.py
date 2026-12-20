"""Provider-contract regression cases: no real email leaves this test suite."""
import asyncio
import json
import os
import unittest
from unittest.mock import patch
import uuid

import httpx

# The API suite initializes an isolated database; mock finish for provider-only tests.
os.environ.setdefault("JWT_SECRET", "test-secret-not-for-production-123456789")
os.environ["EMAIL_WORKER"]="0"
from app import worker


class BrevoContract(unittest.TestCase):
    def setUp(self):
        self.job={"id":"booking-"+uuid.uuid4().hex,"recipient":"customer@example.invalid",
                  "subject":"Booking confirmed","body":"Two tickets","attempts":1}

    def send(self, handler, provider="brevo", job=None):
        calls=[]
        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                await worker.deliver(client, job or self.job)
        with patch.object(worker,"PROVIDER",provider), patch.object(worker,"API_KEY","test-key"),                 patch.object(worker,"FROM","sender@example.invalid"),                 patch.object(worker,"BREVO_SENDER_NAME","EventScale"),                 patch.object(worker,"finish",side_effect=lambda *args,**kwargs:calls.append((args,kwargs))):
            asyncio.run(run())
        return calls

    def test_brevo_actual_contract_and_stable_retry_key(self):
        keys=[]
        def handler(req):
            self.assertEqual(str(req.url),"https://api.brevo.com/v3/smtp/email")
            self.assertEqual(req.headers["api-key"],"test-key")
            self.assertNotIn("authorization",req.headers)
            data=json.loads(req.content)
            self.assertEqual(data["sender"],{"name":"EventScale","email":"sender@example.invalid"})
            self.assertEqual(data["to"],[{"email":"customer@example.invalid"}])
            self.assertEqual(data["subject"],self.job["subject"])
            self.assertEqual(data["textContent"],self.job["body"])
            key=data["headers"]["idempotencyKey"]
            self.assertEqual(uuid.UUID(key).version,5)
            keys.append(key)
            return httpx.Response(201,json={"messageId":"<test@relay.example>"})
        self.assertEqual(self.send(handler)[0][0][1],"<test@relay.example>")
        self.send(handler,job={**self.job,"attempts":2})
        self.assertEqual(keys[0],keys[1])

    def test_brevo_429_respects_retry_after(self):
        a,_=self.send(lambda _:httpx.Response(429,headers={"Retry-After":"45"}))[0]
        self.assertEqual(a[1:],(None,"Brevo HTTP 429",False,45))

    def test_brevo_403_is_terminal(self):
        a,_=self.send(lambda _:httpx.Response(403))[0]
        self.assertEqual(a[1:],(None,"Brevo HTTP 403",True,None))

    def test_duplicate_idempotency_requires_reconciliation(self):
        a,_=self.send(lambda _:httpx.Response(400,json={"code":"duplicate_parameter"}))[0]
        self.assertEqual(a[1:],(None,"Brevo duplicate_parameter; reconcile in provider logs",True,None))

    def test_brevo_timeout_does_not_switch_to_resend(self):
        endpoints=[]
        def handler(req):
            endpoints.append(str(req.url))
            raise httpx.ReadTimeout("synthetic timeout",request=req)
        a,_=self.send(handler)[0]
        self.assertEqual(a[1:],(None,"Brevo transport/response error"))
        self.assertEqual(endpoints,["https://api.brevo.com/v3/smtp/email"])

    def test_malformed_success_does_not_mark_sent(self):
        a,_=self.send(lambda _:httpx.Response(201,json={}))[0]
        self.assertEqual(a[1:],(None,"Brevo transport/response error"))
