import hashlib
import hmac
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, RedirectResponse, StreamingResponse
from pydantic import BaseModel, Field, ValidationError
from starlette.exceptions import HTTPException

import dispatch
from auth import User, authorize, require, token
from store import actor, initialize, order, transaction
from tracking import snapshot, stream
from support import ask


@asynccontextmanager
async def lifespan(app):
    initialize()
    stop = threading.Event()
    worker = threading.Thread(target=dispatch.run, args=(stop,), daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join()


app = FastAPI(title="Tomato", lifespan=lifespan)


@app.api_route("/", methods=["GET", "HEAD"], include_in_schema=False)
def home():
    return RedirectResponse("/docs")


@app.get("/health")
def health():
    with transaction() as db:
        db.execute("SELECT 1 FROM queue LIMIT 1")
    return {"ok": True}


@app.exception_handler(Exception)
@app.exception_handler(HTTPException)
@app.exception_handler(RequestValidationError)
async def error(request, exc):
    if isinstance(exc, RequestValidationError):
        first = exc.errors()[0]
        code, message = 422, ".".join(map(str, first["loc"])) + " " + first["msg"]
    elif isinstance(exc, HTTPException):
        code, message = exc.status_code, exc.detail
    else:
        logging.exception("Request failed")
        code, message = 500, "Internal error"
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=code)


class Point(BaseModel):
    lat: float = Field(ge=-90, le=90, strict=True)
    lng: float = Field(ge=-180, le=180, strict=True)


class Actors(BaseModel):
    riders: int = Field(0, ge=0, le=1000, strict=True)
    restaurants: int = Field(0, ge=0, le=1000, strict=True)
    customers: int = Field(0, ge=0, le=1000, strict=True)
    near: Point
    rider_capacity: int = Field(2, ge=1, le=20, strict=True)


def provision(body):
    result = {}
    with transaction(True) as db:
        for role in ("rider", "restaurant", "customer"):
            group = result[role+"s"] = []
            for _ in range(getattr(body, role+"s")):
                uid = uuid4().hex
                record = dict(id=uid, token=token(uid, role))
                if role == "rider":
                    record["capacity"] = body.rider_capacity
                db.execute("INSERT INTO actors VALUES (?,?,?,?,?,0)",
                           (uid, role, record.get("capacity"), body.near.lat, body.near.lng))
                group.append(record)
    return result


@app.post("/api/eval/actors")
def evaluate(body: Actors):
    require(os.getenv("ENABLE_EVAL") == "1", "Not found", 404)
    return provision(body)


@app.post("/api/admin/actors")
def register(body: Actors, user: User):
    authorize(user, "admin")
    return provision(body)


class CreateOrder(BaseModel):
    restaurant_id: str = Field(min_length=1, max_length=100)
    total: int = Field(gt=0, le=10**10, strict=True)
    dropoff: Point


@app.post("/api/orders", status_code=201)
def create(body: CreateOrder, user: User,
           idempotency_key: str = Header(min_length=1, max_length=128)):
    require(user["role"] == "customer", "Customer required", 403)
    require(idempotency_key.strip(), "Empty key", 422)
    payload = body.model_dump_json()
    with transaction(True) as db:
        previous = db.execute("SELECT * FROM orders WHERE customer_id=? AND request_key=?",
                              (user["sub"], idempotency_key)).fetchone()
        if previous:
            require(previous["payload"] == payload, "Key reused with different order")
            return snapshot(db, previous)
        restaurant = actor(db, body.restaurant_id)
        require(restaurant and restaurant["role"] == "restaurant", "Unknown restaurant", 404)
        oid = uuid4().hex
        now = time.time()
        db.execute("""INSERT INTO orders(id,customer_id,restaurant_id,status,total,
                      lat,lng,created,changed,request_key,payload)
                      VALUES (?,?,?,'PLACED',?,?,?,?,?,?,?)""",
                   (oid, user["sub"], body.restaurant_id, body.total, body.dropoff.lat,
                    body.dropoff.lng, now, now, idempotency_key, payload))
        return snapshot(db, order(db, oid))


def visible(db, oid, user):
    job = order(db, oid)
    require(job, "Order not found", 404)
    require(user["role"] == "admin" or user["sub"] in
            (job["customer_id"], job["restaurant_id"], job["rider_id"]), "Access denied", 403)
    return job


@app.get("/api/orders/{id}")
def read(id: str, user: User):
    with transaction() as db:
        return snapshot(db, visible(db, id, user))


class Question(BaseModel):
    order_id: str
    question: str = Field(min_length=1, max_length=500, pattern=r"\S")


@app.post("/api/support/ask")
def support(body: Question, user: User):
    with transaction() as db:
        job = visible(db, body.order_id, user)
        authorize(user, "customer", job["customer_id"])
        return ask(body.question, snapshot(db, job))


@app.get("/api/orders/{id}/track", response_class=StreamingResponse)
def track(id: str, user: User):
    with transaction() as db:
        authorize(user, "customer", visible(db, id, user)["customer_id"])
    return StreamingResponse(stream(id, user["exp"]), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


class Transition(BaseModel):
    status: str = Field(pattern="^(ACCEPTED|READY|PICKED_UP|DELIVERED|CANCELLED)$")


NEXT = {"ACCEPTED": "PLACED", "READY": "ACCEPTED",
        "PICKED_UP": "READY", "DELIVERED": "PICKED_UP"}


@app.post("/api/orders/{id}/status")
def change(id: str, body: Transition, user: User):
    target = body.status
    with transaction(True) as db:
        job = visible(db, id, user)
        current = job["status"]
        if target == "CANCELLED":
            require(user["role"] != "rider", "Riders cannot cancel", 403)
            allowed = ("PLACED",) if user["role"] == "customer" else ("PLACED","ACCEPTED","READY")
            require(current in allowed, "Too late to cancel")
            db.execute("DELETE FROM queue WHERE order_id=?", (id,))
            db.execute("UPDATE offers SET state='cancelled' WHERE order_id=? AND state='open'", (id,))
        else:
            role = "restaurant" if target in ("ACCEPTED", "READY") else "rider"
            authorize(user, role, job[role+"_id"])
            require(current == NEXT[target], "Illegal transition")
            require(job["paid"], "Payment required")
            if role == "rider":
                require(job["rider_id"], "No rider assigned")
            if target == "READY":
                db.execute("INSERT INTO queue VALUES (?,?)", (id, time.time()))
        db.execute("UPDATE orders SET status=?,changed=? WHERE id=?", (target, time.time(), id))
        return snapshot(db, order(db, id))


@app.post("/api/riders/{id}/location")
def ping(id: str, body: Point, user: User):
    authorize(user, "rider", id)
    with transaction(True) as db:
        updated = db.execute("UPDATE actors SET lat=?,lng=?,seen=? WHERE id=? AND role='rider'",
                             (body.lat, body.lng, time.time(), id))
        require(updated.rowcount, "Unknown rider", 404)
    return {"ok": True}


@app.get("/api/riders/{id}/offers")
def offers(id: str, user: User):
    authorize(user, "rider", id)
    with transaction() as db:
        rows = db.execute("""SELECT offer_id, order_id FROM offers
                             WHERE rider_id=? AND state='open' AND expires>?""", (id, time.time()))
        return {"offers": [dict(row) for row in rows]}


@app.post("/api/riders/{id}/offers/{offerId}/accept")
def accept(id: str, offerId: str, user: User):
    authorize(user, "rider", id)
    with transaction(True) as db:
        offer = db.execute("SELECT * FROM offers WHERE offer_id=? AND rider_id=?",
                           (offerId, id)).fetchone()
        require(offer, "Offer not found", 404)
        oid = offer["order_id"]
        now = time.time()
        require(offer["state"] == "open" and offer["expires"] > now, "Offer closed")
        rider = actor(db, id)
        require(rider["seen"] > now-dispatch.OFFLINE, "Rider offline")
        load = db.execute("""SELECT count(*) FROM orders WHERE rider_id=?
                             AND status IN ('READY','PICKED_UP')""", (id,)).fetchone()[0]
        require(load < rider["capacity"], "At capacity")
        assigned = db.execute("""UPDATE orders SET rider_id=?,changed=?
                                 WHERE id=? AND rider_id IS NULL AND status='READY'""", (id, now, oid))
        require(assigned.rowcount, "Order unavailable")
        db.execute("UPDATE offers SET state='accepted' WHERE offer_id=?", (offerId,))
        db.execute("DELETE FROM queue WHERE order_id=?", (oid,))
        return snapshot(db, order(db, oid))


class Payment(BaseModel):
    order_id: str
    amount: int = Field(strict=True, gt=0, le=10**10)


class Event(BaseModel):
    id: str = Field(min_length=1, max_length=200)
    type: str
    data: Payment


@app.post("/api/payments/webhook", openapi_extra={
    "requestBody": {"required": True, "content": {"application/json": {"example": {
        "id": "evt_1", "type": "payment.succeeded", "data": {"order_id": "abc", "amount": 500}
    }}}}})
async def webhook(request: Request, x_signature: str = Header()):
    from starlette.concurrency import run_in_threadpool

    secret = os.getenv("WEBHOOK_SECRET")
    require(secret, "Payments not configured", 503)
    raw = await request.body()
    try:
        parts = dict(pair.strip().split("=", 1) for pair in x_signature.split(","))
        stamp = parts["t"]
        valid = abs(time.time()-int(stamp)) <= 300 and hmac.compare_digest(
            hmac.digest(secret.encode(), stamp.encode()+b"."+raw, "sha256").hex(), parts["v1"])
    except (ValueError, KeyError, TypeError):
        valid = False
    require(valid, "Invalid signature or timestamp", 401)
    try:
        event = Event.model_validate_json(raw)
    except ValidationError:
        raise HTTPException(422, "Invalid payment event")
    require(event.type == "payment.succeeded", "Unsupported event", 422)
    return await run_in_threadpool(settle, event)


def settle(event):
    with transaction(True) as db:
        oid = event.data.order_id
        job = order(db, oid)
        require(job, "Unknown order", 404)
        require(job["total"] == event.data.amount, "Amount mismatch")
        previous = db.execute("SELECT order_id FROM payments WHERE id=?", (event.id,)).fetchone()
        if previous:
            require(previous[0] == oid, "Event ID conflict")
        else:
            require(job["status"] != "CANCELLED", "Order cancelled")
            db.execute("INSERT INTO payments VALUES (?,?)", (event.id, oid))
            db.execute("UPDATE orders SET paid=1 WHERE id=?", (oid,))
    return {"ok": True}
