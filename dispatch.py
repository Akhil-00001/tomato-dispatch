import logging
import time
from uuid import uuid4

from store import actor, distance, order, transaction

RADIUS = 5
LEASE = 30
OFFLINE = 60


def nearest(db, job, now):
    pickup = actor(db, job["restaurant_id"])
    # Reserve capacity for unanswered offers too. Revisit riders only after
    # everyone currently eligible has had a turn.
    candidates = db.execute("""
        SELECT a.*, (SELECT max(expires) FROM offers
            WHERE order_id=? AND rider_id=a.id) AS last_try
        FROM actors a
        WHERE role='rider' AND lat BETWEEN ? AND ? AND seen>?
          AND capacity > (SELECT count(*) FROM orders
              WHERE rider_id=a.id AND status IN ('READY','PICKED_UP'))
            + (SELECT count(*) FROM offers
              WHERE rider_id=a.id AND state='open' AND expires>?)
    """, (job["id"], pickup["lat"]-.046, pickup["lat"]+.046, now-OFFLINE, now))
    choices = []
    for rider in candidates:
        km = distance(pickup, rider)
        if km <= RADIUS:
            choices.append((rider["last_try"] or 0, km, rider["id"]))
    return min(choices)[2] if choices else None


def dispatch_one():
    # Claim, expire and reschedule in one transaction. A crash rolls all
    # three back, leaving the original job available for another worker.
    with transaction(True) as db:
        now = time.time()
        item = db.execute("SELECT * FROM queue WHERE due<=? ORDER BY due LIMIT 1",
                          (now,)).fetchone()
        if not item:
            return False
        oid = item["order_id"]
        job = order(db, oid)
        db.execute("UPDATE offers SET state='expired' WHERE order_id=? AND state='open'",
                   (oid,))
        if job["status"] != "READY" or job["rider_id"]:
            db.execute("DELETE FROM queue WHERE order_id=?", (oid,))
            return True
        rider = nearest(db, job, now)
        due = now + (LEASE if rider else 1)
        if rider:
            db.execute("INSERT INTO offers VALUES (?,?,?,?,'open')",
                       (uuid4().hex, oid, rider, due))
        db.execute("UPDATE queue SET due=? WHERE order_id=?", (due, oid))
        return True


def run(stop):
    while not stop.is_set():
        try:
            if not dispatch_one():
                stop.wait(.15)
        except Exception:
            logging.exception("Dispatch failed, retrying")
            stop.wait(1)
