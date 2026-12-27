import asyncio
import json
import math
import time

from dispatch import OFFLINE
from store import actor, distance, order, transaction


def snapshot(db, job):
    data = {k: job[k] for k in ("id", "status", "total", "rider_id", "changed")}
    data.update(paid=bool(job["paid"]), location=None, eta_seconds=None)
    if job["status"] in ("DELIVERED", "CANCELLED"):
        return data
    if job["rider_id"]:
        rider = actor(db, job["rider_id"])
        if rider["seen"] > time.time() - OFFLINE:
            data["location"] = {k: rider[k] for k in ("lat", "lng", "seen")}
            if job["status"] == "READY":
                pickup = actor(db, job["restaurant_id"])
                km = distance(rider, pickup) + distance(pickup, job)
            else:
                km = distance(rider, job)
            data["eta_seconds"] = math.ceil(km * 180)
    return data


def latest(oid):
    with transaction() as db:
        return snapshot(db, order(db, oid))


async def stream(oid, expiry):
    previous = None
    heartbeat = 0
    while time.time() < expiry:
        data = await asyncio.to_thread(latest, oid)
        if data != previous:
            yield "data: " + json.dumps(data) + "\n\n"
            previous = data
            if data["status"] in ("DELIVERED", "CANCELLED"):
                return
        elif time.time() >= heartbeat:
            yield ": alive\n\n"
            heartbeat = time.time() + 15
        await asyncio.sleep(.5)


def classify(data):
    status = data["status"]
    age = time.time() - data["changed"]
    if status in ("CANCELLED", "DELIVERED"):
        return "closed", "The order is closed."
    if not data["paid"]:
        return "payment_pending", "Payment has not been confirmed."
    if status == "PLACED":
        return "awaiting_restaurant", "The restaurant has not accepted yet."
    if status == "ACCEPTED":
        if age > 1200:
            return "long_preparation", "Preparation has taken over 20 minutes."
        return "preparing", "The restaurant has not marked the food ready."
    if not data["rider_id"]:
        return "awaiting_rider", "No rider has accepted the pickup yet."
    if not data["location"]:
        return "stale_location", "There has been no rider update for at least a minute."
    if status == "READY":
        return "awaiting_pickup", "A rider is assigned and pickup is pending."
    return "in_transit", "There is no confirmed cause for a delay."
