import math
import os
import sqlite3
from contextlib import contextmanager

PATH = os.getenv("DATABASE", "tomato.db")


@contextmanager
def transaction(write=False):
    db = sqlite3.connect(PATH, timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    try:
        db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        yield db
        db.commit()
    finally:
        db.close()


def initialize():
    with transaction() as db:
        db.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS actors(
            id TEXT PRIMARY KEY, role TEXT, capacity INTEGER, lat REAL, lng REAL, seen REAL
        );
        CREATE INDEX IF NOT EXISTS nearby ON actors(lat,seen) WHERE role='rider';
        CREATE TABLE IF NOT EXISTS orders(
            id TEXT PRIMARY KEY, customer_id TEXT, restaurant_id TEXT, rider_id TEXT,
            status TEXT, total INTEGER, paid INTEGER DEFAULT 0, lat REAL, lng REAL,
            created REAL, changed REAL, request_key TEXT, payload TEXT,
            UNIQUE(customer_id,request_key)
        );
        CREATE INDEX IF NOT EXISTS workload ON orders(rider_id,status);
        CREATE TABLE IF NOT EXISTS payments(id TEXT PRIMARY KEY, order_id TEXT);
        CREATE TABLE IF NOT EXISTS queue(order_id TEXT PRIMARY KEY, due REAL);
        CREATE INDEX IF NOT EXISTS scheduled ON queue(due);
        CREATE TABLE IF NOT EXISTS offers(
            offer_id TEXT PRIMARY KEY, order_id TEXT, rider_id TEXT, expires REAL, state TEXT
        );
        CREATE UNIQUE INDEX IF NOT EXISTS one_live ON offers(order_id)
            WHERE state IN ('open','accepted');
        CREATE INDEX IF NOT EXISTS inbox ON offers(rider_id,state,expires);
        CREATE INDEX IF NOT EXISTS history ON offers(order_id,expires);
        """)


def distance(a, b):
    """Great-circle distance in kilometres."""
    x, y = map(math.radians, (a["lat"], b["lat"]))
    delta = math.radians(a["lng"] - b["lng"])
    h = math.sin((x-y)/2)**2 + math.cos(x)*math.cos(y)*math.sin(delta/2)**2
    return 12742 * math.asin(math.sqrt(min(1, h)))


def actor(db, uid):
    return db.execute("SELECT * FROM actors WHERE id=?", (uid,)).fetchone()


def order(db, oid):
    return db.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
