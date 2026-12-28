"""Run against an isolated evaluation service. Creates two orders and test actors."""
import json
import sys
import time
from uuid import uuid4

import httpx

from simulate import auth, payment


def verify(client):
    tested = set()

    def call(method, path, person=None, expected=200, **kwargs):
        headers = kwargs.pop("headers", {})
        if person:
            headers.update(auth(person))
        response = client.request(method, path, headers=headers, **kwargs)
        if response.status_code != expected:
            raise RuntimeError(f"{method} {path} expected {expected}, got {response.status_code}")
        print(method, path, expected, flush=True)
        if expected >= 400:
            assert "error" in response.json()
        else:
            tested.add((method, path))
        return response.json() if path != "/docs" else response.text

    assert call("GET", "/health")["ok"]
    assert "SwaggerUIBundle" in call("GET", "/docs")
    paths = call("GET", "/openapi.json")["paths"]
    point = {"lat": 12.97, "lng": 77.59}
    actors = call("POST", "/api/eval/actors", json=dict(
        riders=2, restaurants=1, customers=2, rider_capacity=2, near=point))
    buyer, other = actors["customers"]
    shop = actors["restaurants"][0]
    rider, backup = actors["riders"]
    call("POST", "/api/admin/actors", buyer, 403, json={"near": point})
    base = "/api/riders/" + rider["id"]
    second = "/api/riders/" + backup["id"]
    for path, who, lat in [(base, rider, 12.971), (second, backup, 12.98)]:
        call("POST", path+"/location", who, json=dict(point, lat=lat))
    call("POST", base+"/location", backup, 403, json=point)
    call("POST", base+"/location", rider, 422, json=dict(point, lat=91))
    body = dict(restaurant_id=shop["id"], total=500, dropoff=point)

    def create(key):
        return call("POST", "/api/orders", buyer, 201, json=body, headers={"Idempotency-Key": key})

    key = uuid4().hex
    job = create(key)
    assert job["status"] == "PLACED" and job["id"] == create(key)["id"]
    path = "/api/orders/" + job["id"]
    call("GET", path, expected=401)
    call("GET", path, other, 403)
    call("GET", path+"/track", other, 403)
    call("POST", path+"/status", shop, 409, json={"status": "ACCEPTED"})
    hook = "/api/payments/webhook"
    call("POST", hook, expected=401, **payment(job, "invalid"))
    signed = payment(job, "whsec_aiopen_r2_test")
    for _ in range(2):
        call("POST", hook, **signed)
    assert call("GET", path, buyer)["paid"]
    for state in ("ACCEPTED", "READY"):
        assert call("POST", path+"/status", shop, json={"status": state})["status"] == state
    for _ in range(12):
        offers = call("GET", base+"/offers", rider)["offers"]
        match = next((o for o in offers if o["order_id"] == job["id"]), None)
        if match:
            break
        time.sleep(.4)
    assert match, "No offer for nearest rider"
    accept = base+"/offers/"+match["offer_id"]+"/accept"
    assert call("POST", accept, rider)["rider_id"] == rider["id"]
    call("POST", accept, rider, 409)
    for question, tool in [("where is my order?", "locate"), ("why is it late?", "explain")]:
        result = call("POST", "/api/support/ask", buyer, json=dict(order_id=job["id"], question=question))
        assert result["tool"] == tool and result["order"]["status"] == "READY"

    with client.stream("GET", path+"/track", headers=auth(buyer), timeout=20) as stream:
        assert stream.status_code == 200 and "text/event-stream" in stream.headers["content-type"]
        events = (json.loads(line[6:]) for line in stream.iter_lines() if line.startswith("data: "))
        initial = next(events)
        call("POST", base+"/location", rider, json=dict(point, lat=12.9701))
        moved = next(events)
        assert moved["eta_seconds"] < initial["eta_seconds"]
        print("SSE ETA", initial["eta_seconds"], moved["eta_seconds"])
        for state in ("PICKED_UP", "DELIVERED"):
            call("POST", path+"/status", rider, json={"status": state})
            assert next(events)["status"] == state
        tested.add(("GET", path+"/track"))
    assert call("GET", path, buyer)["status"] == "DELIVERED"
    cancel = "/api/orders/"+create(uuid4().hex)["id"]+"/status"
    assert call("POST", cancel, buyer, json={"status": "CANCELLED"})["status"] == "CANCELLED"
    print("Passed", len(tested), "successful method/path pairs.", len(paths), "OpenAPI paths.")


if __name__ == "__main__":
    with httpx.Client(base_url=sys.argv[1], timeout=100) as client:
        verify(client)
