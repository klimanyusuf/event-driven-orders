"""Event-driven order flow: transactional outbox, at-least-once broker, idempotent consumers, saga compensation.

Flow:
  place_order -> OrderPlaced
    inventory:  OrderPlaced -> InventoryReserved | InventoryRejected
    payment:    InventoryReserved -> PaymentSucceeded | PaymentFailed
    orders:     PaymentSucceeded -> CONFIRMED;  PaymentFailed -> CANCELLED + InventoryReleaseRequested
    inventory:  InventoryReleaseRequested -> stock restored (compensation)

Guarantees:
  * An order and its event are written in ONE transaction (outbox), so no event is lost or orphaned.
  * The broker may deliver twice (relay retries). Each consumer records processed event ids in the
    SAME transaction as its effects, so a duplicate is a no-op.
  * A consumer that fails rolls back its effects and does not advance its offset, so the event is retried.
"""
from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from contextlib import contextmanager
from typing import Callable, Iterator

PAYMENT_LIMIT = 1000.0

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, sku TEXT, qty INTEGER, amount REAL, status TEXT);
CREATE TABLE IF NOT EXISTS stock (sku TEXT PRIMARY KEY, qty INTEGER NOT NULL CHECK (qty >= 0));
CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, type TEXT NOT NULL,
                                   payload TEXT NOT NULL, published INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS processed (grp TEXT NOT NULL, event_id TEXT NOT NULL, PRIMARY KEY (grp, event_id));
"""


class Db:
    def __init__(self, path: str = ":memory:") -> None:
        self.conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield self.conn
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        self.conn.execute("COMMIT")

    def one(self, sql: str, args: tuple = ()):
        return self.conn.execute(sql, args).fetchone()

    def all(self, sql: str, args: tuple = ()):
        return self.conn.execute(sql, args).fetchall()


class Broker:
    """In-memory log with per-(topic, group) committed offsets. Stands in for Kafka or SQS."""

    def __init__(self) -> None:
        self.log: dict[str, list[dict]] = defaultdict(list)
        self.offsets: dict[tuple[str, str], int] = defaultdict(int)

    def publish(self, topic: str, event: dict) -> None:
        self.log[topic].append(event)

    def read(self, topic: str, group: str) -> list[dict]:
        return self.log[topic][self.offsets[(topic, group)]:]

    def commit(self, topic: str, group: str) -> None:
        self.offsets[(topic, group)] += 1


def emit(c: sqlite3.Connection, event_type: str, payload: dict) -> None:
    c.execute("INSERT INTO outbox (type, payload) VALUES (?, ?)", (event_type, json.dumps(payload)))


Handler = Callable[[sqlite3.Connection, dict], None]


class OrderSystem:
    def __init__(self, db: Db, broker: Broker) -> None:
        self.db = db
        self.broker = broker

    # ---- commands ----
    def add_stock(self, sku: str, qty: int) -> None:
        with self.db.tx() as c:
            c.execute("INSERT INTO stock (sku, qty) VALUES (?, ?) ON CONFLICT(sku) DO UPDATE SET qty = qty + excluded.qty",
                      (sku, qty))

    def place_order(self, order_id: str, sku: str, qty: int, amount: float) -> None:
        with self.db.tx() as c:
            c.execute("INSERT INTO orders (id, sku, qty, amount, status) VALUES (?, ?, ?, ?, 'PENDING')",
                      (order_id, sku, qty, amount))
            emit(c, "OrderPlaced", {"order_id": order_id, "sku": sku, "qty": qty, "amount": amount})

    def order_status(self, order_id: str) -> str | None:
        row = self.db.one("SELECT status FROM orders WHERE id = ?", (order_id,))
        return row["status"] if row else None

    def stock(self, sku: str) -> int:
        return self.db.one("SELECT qty FROM stock WHERE sku = ?", (sku,))["qty"]

    # ---- relay: outbox -> broker (at-least-once) ----
    def relay(self, crash_after: int | None = None) -> int:
        """Publish unpublished outbox rows. `crash_after` simulates dying after N publishes and before marking them."""
        sent = 0
        for row in self.db.all("SELECT id, type, payload FROM outbox WHERE published = 0 ORDER BY id"):
            self.broker.publish(row["type"], {"id": f"evt-{row['id']}", "type": row["type"], **json.loads(row["payload"])})
            sent += 1
            if crash_after is not None and sent >= crash_after:
                raise RuntimeError("relay crashed after publish, before marking")
            self.db.conn.execute("UPDATE outbox SET published = 1 WHERE id = ?", (row["id"],))
        return sent

    # ---- consumers ----
    def consume(self, group: str, topics: list[str], handler: Handler) -> int:
        handled = 0
        for topic in topics:
            for ev in self.broker.read(topic, group):
                with self.db.tx() as c:
                    seen = c.execute("SELECT 1 FROM processed WHERE grp = ? AND event_id = ?",
                                     (group, ev["id"])).fetchone()
                    if not seen:
                        handler(c, ev)
                        c.execute("INSERT INTO processed (grp, event_id) VALUES (?, ?)", (group, ev["id"]))
                self.broker.commit(topic, group)  # only after the transaction committed
                handled += 1
        return handled

    def run_until_idle(self, max_rounds: int = 50) -> None:
        for _ in range(max_rounds):
            moved = self.relay()
            moved += sum(self.consume(g, t, h) for g, t, h in consumers())
            if moved == 0:
                return
        raise RuntimeError("did not reach idle; possible event loop")


# ---- handlers: pure functions of (connection, event), so the transaction wraps all effects ----

def inventory_handler(c: sqlite3.Connection, ev: dict) -> None:
    if ev["type"] == "OrderPlaced":
        row = c.execute("SELECT qty FROM stock WHERE sku = ?", (ev["sku"],)).fetchone()
        if row and row["qty"] >= ev["qty"]:
            c.execute("UPDATE stock SET qty = qty - ? WHERE sku = ?", (ev["qty"], ev["sku"]))
            emit(c, "InventoryReserved", {k: ev[k] for k in ("order_id", "sku", "qty", "amount")})
        else:
            emit(c, "InventoryRejected", {"order_id": ev["order_id"]})
    elif ev["type"] == "InventoryReleaseRequested":
        c.execute("UPDATE stock SET qty = qty + ? WHERE sku = ?", (ev["qty"], ev["sku"]))


def payment_handler(c: sqlite3.Connection, ev: dict) -> None:
    base = {k: ev[k] for k in ("order_id", "sku", "qty", "amount")}
    if ev["amount"] > PAYMENT_LIMIT:  # stand-in for a real card decline
        emit(c, "PaymentFailed", base)
    else:
        emit(c, "PaymentSucceeded", {"order_id": ev["order_id"]})


def orders_handler(c: sqlite3.Connection, ev: dict) -> None:
    if ev["type"] == "PaymentSucceeded":
        c.execute("UPDATE orders SET status = 'CONFIRMED' WHERE id = ?", (ev["order_id"],))
    elif ev["type"] == "PaymentFailed":
        c.execute("UPDATE orders SET status = 'CANCELLED' WHERE id = ?", (ev["order_id"],))
        emit(c, "InventoryReleaseRequested", {"sku": ev["sku"], "qty": ev["qty"]})  # compensation
    elif ev["type"] == "InventoryRejected":
        c.execute("UPDATE orders SET status = 'CANCELLED' WHERE id = ?", (ev["order_id"],))


def consumers() -> list[tuple[str, list[str], Handler]]:
    """Consumer groups, each with the topics it reads and its handler."""
    return [
        ("inventory", ["OrderPlaced", "InventoryReleaseRequested"], inventory_handler),
        ("payment", ["InventoryReserved"], payment_handler),
        ("orders", ["PaymentSucceeded", "PaymentFailed", "InventoryRejected"], orders_handler),
    ]
