import json
import os
import socket
import threading
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import httpx
import uvicorn
from fastapi.testclient import TestClient

import dispatch
import store
from main import app
from simulate import auth, payment, CENTER


class API(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.enterContext(patch.object(store, "PATH", tmp.name+"/test.db"))
        self.enterContext(patch.dict(os.environ, ENABLE_EVAL="1", WEBHOOK_SECRET="test"))
        self.client = self.enterContext(TestClient(app))
        people = self.client.post("/api/eval/actors", json=dict(
            riders=2, restaurants=1, customers=2, near=CENTER, rider_capacity=1)).json()
        self.shop = people["restaurants"][0]
        self.buyer, self.other = people["customers"]
        self.first, self.second = people["riders"]
        self.body = dict(restaurant_id=self.shop["id"], total=500, dropoff=CENTER)

    def create(self, key):
        return self.client.post("/api/orders", headers={**auth(self.buyer), "Idempotency-Key": key},
                                json=self.body).json()

    def change(self, job, status, who=None):
        return self.client.post(f"/api/orders/{job['id']}/status", headers=auth(who or self.shop),
                                json={"status": status})

    def ready(self, key):
        job = self.create(key)
        self.client.post("/api/payments/webhook", **payment(job, "test")).raise_for_status()
        for state in ("ACCEPTED", "READY"):
            self.change(job, state).raise_for_status()
        return job

    def ping(self, rider, lat):
        self.client.post(f"/api/riders/{rider['id']}/location", headers=auth(rider),
                         json=dict(lat=lat, lng=CENTER["lng"])).raise_for_status()

    def inbox(self, rider):
        return self.client.get(f"/api/riders/{rider['id']}/offers",
                               headers=auth(rider)).json()["offers"]

    def wait_offer(self, rider):
        for _ in range(100):
            offers = self.inbox(rider)
            if offers:
                return offers[0]
            time.sleep(.05)
        self.fail("No offer")

    def accept(self, rider, offer):
        return self.client.post(f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                                headers=auth(rider)).status_code

    def test_home_opens_docs(self):
        response = self.client.get("/", follow_redirects=True)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.url.path, "/docs")
        self.assertIn("SwaggerUIBundle", response.text)

    def test_payment_and_access(self):
        with ThreadPoolExecutor(6) as pool:
            jobs = list(pool.map(self.create, ["same"]*6))
        self.assertEqual(len({job["id"] for job in jobs}), 1)
        job = jobs[0]
        self.assertEqual(self.change(job, "ACCEPTED").status_code, 409)
        path = "/api/payments/webhook"
        self.assertEqual(self.client.post(path, **payment(job, "wrong")).status_code, 401)
        bad = payment(dict(job, total=501), "test")
        self.assertEqual(self.client.post(path, **bad).status_code, 409)
        signed = payment(job, "test")
        for _ in range(2):
            self.client.post(path, **signed).raise_for_status()
        self.assertEqual(self.change(job, "READY").status_code, 409)
        self.assertEqual(self.change(job, "ACCEPTED", self.buyer).status_code, 403)
        for question, tool in [("where is my order?", "locate"), ("why is it late?", "explain")]:
            body = dict(question=question, order_id=job["id"])
            for person, code in [(self.other, 403), (self.buyer, 200)]:
                result = self.client.post("/api/support/ask", headers=auth(person), json=body)
                self.assertEqual(result.status_code, code)
            self.assertEqual(result.json()["tool"], tool)
        self.change(job, "CANCELLED", self.buyer).raise_for_status()
        self.assertEqual(self.change(job, "ACCEPTED").status_code, 409)

    def test_parallel_capacity_and_delivery(self):
        self.ping(self.first, 12.971)
        with ThreadPoolExecutor(6) as pool:
            jobs = list(pool.map(self.ready, ["a", "b", "c"]))
            list(pool.map(lambda _: dispatch.dispatch_one(), range(10)))
            offer = self.wait_offer(self.first)
            self.assertEqual(len(self.inbox(self.first)), 1)
            results = list(pool.map(lambda _: self.accept(self.first, offer), range(10)))
        self.assertEqual(results.count(200), 1)
        self.assertEqual(results.count(409), 9)
        job = next(j for j in jobs if j["id"] == offer["order_id"])
        self.assertEqual(self.inbox(self.first), [])
        self.change(job, "PICKED_UP", self.first).raise_for_status()
        self.assertEqual(self.change(job, "CANCELLED").status_code, 409)
        self.change(job, "DELIVERED", self.first).raise_for_status()
        self.assertNotEqual(self.wait_offer(self.first)["order_id"], job["id"])

    def test_timeout_and_cancellation(self):
        self.ping(self.second, 12.98)
        self.ping(self.first, 12.97)
        job = self.ready("a")
        old = self.wait_offer(self.first)
        with store.transaction(True) as db:
            db.execute("UPDATE offers SET expires=1")
            db.execute("UPDATE queue SET due=1")
        new = self.wait_offer(self.second)
        self.assertEqual(self.accept(self.first, old), 409)
        self.change(job, "CANCELLED").raise_for_status()
        self.assertEqual(self.accept(self.second, new), 409)

    def test_live_tracking(self):
        self.ping(self.first, 12.98)
        job = self.ready("live")
        self.assertEqual(self.accept(self.first, self.wait_offer(self.first)), 200)
        path = f"/api/orders/{job['id']}/track"
        self.assertEqual(self.client.get(path, headers=auth(self.other)).status_code, 403)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
            server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="error"))
            thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]})
            thread.start()
            try:
                for _ in range(100):
                    if server.started:
                        break
                    time.sleep(.02)
                with httpx.stream("GET", f"http://127.0.0.1:{port}{path}",
                                  headers=auth(self.buyer), trust_env=False) as response:
                    response.raise_for_status()
                    events = (json.loads(line[6:]) for line in response.iter_lines()
                              if line.startswith("data: "))
                    first = next(events)
                    self.ping(self.first, 12.971)
                    self.assertLess(next(events)["eta_seconds"], first["eta_seconds"])
                    with store.transaction(True) as db:
                        db.execute("UPDATE actors SET seen=seen-61 WHERE id=?", (self.first["id"],))
                    offline = next(events)
                    self.assertIsNone(offline["location"])
                    self.assertIsNone(offline["eta_seconds"])
                    self.change(job, "CANCELLED").raise_for_status()
                    self.assertEqual(next(events)["status"], "CANCELLED")
            finally:
                server.should_exit = True
                thread.join(5)
