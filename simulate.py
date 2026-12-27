"""Exercise the public HTTP contract against a disposable evaluation instance."""
import asyncio
import hashlib
import hmac
import json
import os
import time
from uuid import uuid4

import httpx

CENTER = {"lat": 12.97, "lng": 77.59}


def auth(person):
    return {"Authorization": "Bearer " + person["token"]}


def payment(job, secret, event_id=None):
    stamp = str(int(time.time()))
    body = json.dumps({"id": event_id or uuid4().hex, "type": "payment.succeeded",
                       "data": {"order_id": job["id"], "amount": job["total"]}})
    signature = hmac.new(secret.encode(), f"{stamp}.{body}".encode(), hashlib.sha256)
    return dict(content=body, headers={"X-Signature": f"t={stamp},v1={signature.hexdigest()}",
                                       "Content-Type": "application/json"})


async def simulate():
    secret = os.environ["WEBHOOK_SECRET"]
    async with httpx.AsyncClient(base_url=os.getenv("URL", "http://127.0.0.1:8000")+"/api/",
                                 timeout=60, limits=httpx.Limits(max_connections=16)) as client:
        async def post(path, **kwargs):
            return (await client.post(path, **kwargs)).raise_for_status().json()

        people = await post("eval/actors", json=dict(riders=100, customers=200,
                            restaurants=1, near=CENTER, rider_capacity=2))
        shop = people["restaurants"][0]

        async def status(oid, who, state):
            await post(f"orders/{oid}/status", headers=auth(who), json={"status": state})

        async def place(customer):
            job = await post("orders", headers={**auth(customer), "Idempotency-Key": uuid4().hex},
                             json=dict(restaurant_id=shop["id"], total=500, dropoff=CENTER))
            await post("payments/webhook", **payment(job, secret))
            for state in ("ACCEPTED", "READY"):
                await status(job["id"], shop, state)
            return job["id"]

        async def move():
            step = 0
            while True:
                await asyncio.gather(*(post(f"riders/{r['id']}/location", headers=auth(r),
                    json=dict(lat=12.97+i*.0001, lng=77.59+.0001*(step%20)))
                    for i, r in enumerate(people["riders"])))
                step += 1
                await asyncio.sleep(5)

        async def collect(rider):
            path = f"riders/{rider['id']}/offers"
            result = await client.get(path, headers=auth(rider))
            for offer in result.raise_for_status().json()["offers"]:
                if offer["order_id"] in remaining:
                    response = await client.post(f"{path}/{offer['offer_id']}/accept",
                                                 headers=auth(rider))
                    if response.status_code == 409:
                        continue
                    response.raise_for_status()
                    remaining.remove(offer["order_id"])
                    assigned.append((offer["order_id"], rider))

        movement = asyncio.create_task(move())
        assigned = []
        try:
            remaining = set(await asyncio.gather(*map(place, people["customers"])))
            async with asyncio.timeout(150):
                while remaining:
                    if movement.done():
                        movement.result()
                    await asyncio.gather(*map(collect, people["riders"]))
                    print(len(assigned), "assigned")
                    await asyncio.sleep(1)
            for state in ("PICKED_UP", "DELIVERED"):
                await asyncio.gather(*(status(oid, rider, state) for oid, rider in assigned))
                print(len(assigned), state)
        finally:
            movement.cancel()
            await asyncio.gather(movement, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(simulate())
