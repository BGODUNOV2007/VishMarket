from datetime import UTC, datetime
from uuid import uuid4

from fastapi import HTTPException

from common.contracts import Charge, NewOrder, PaymentResult
from common.db import Database, enqueue

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY, user_id TEXT NOT NULL, amount INTEGER NOT NULL CHECK(amount>0),
    description TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'NEW'
        CHECK(status IN ('NEW','FINISHED','CANCELLED')),
    reason TEXT, created_at TEXT NOT NULL, request_key TEXT,
    UNIQUE(user_id,request_key)
);
CREATE INDEX IF NOT EXISTS by_user ON orders(user_id,created_at DESC);
"""
FIELDS = "id,user_id,amount,description,status,reason,created_at"


class Orders(Database):
    def __init__(self, path):
        super().__init__(path, SCHEMA)

    def create(self, user: str, body: NewOrder, key=None):
        with self.connect(write=True) as db:
            if key:
                old = db.execute(
                    f"SELECT {FIELDS} FROM orders WHERE user_id=? AND request_key=?", (user, key)
                ).fetchone()
                if old:
                    if (old["amount"], old["description"]) != (body.amount, body.description):
                        raise HTTPException(409, "Этот ключ уже использован для другого заказа")
                    return dict(old)
            event = Charge(event_id=uuid4(), order_id=uuid4(), user_id=user, amount=body.amount)
            row = db.execute(
                f"""INSERT INTO orders(id,user_id,amount,description,created_at,request_key)
                VALUES (?,?,?,?,?,?) RETURNING {FIELDS}""",
                (
                    str(event.order_id),
                    user,
                    body.amount,
                    body.description,
                    datetime.now(UTC).isoformat(),
                    key,
                ),
            ).fetchone()
            enqueue(db, event)
            return dict(row)

    def list_for(self, user):
        with self.connect() as db:
            return [
                dict(row)
                for row in db.execute(
                    f"SELECT {FIELDS} FROM orders WHERE user_id=? ORDER BY created_at DESC", (user,)
                )
            ]

    def get(self, user, order_id):
        with self.connect() as db:
            row = db.execute(
                f"SELECT {FIELDS} FROM orders WHERE user_id=? AND id=?", (user, str(order_id))
            ).fetchone()
            if not row:
                raise HTTPException(404, "Заказ не найден")
            return dict(row)

    def complete(self, event: PaymentResult):
        status = "CANCELLED" if event.reason else "FINISHED"
        with self.connect(write=True) as db:
            row = db.execute("SELECT * FROM orders WHERE id=?", (str(event.order_id),)).fetchone()
            if not row or (row["user_id"], row["amount"]) != (event.user_id, event.amount):
                raise ValueError("Результат не соответствует заказу")
            if row["status"] != "NEW" and row["reason"] != event.reason:
                raise ValueError("Противоречивый результат оплаты")
            db.execute(
                "UPDATE orders SET status=?,reason=? WHERE id=? AND status='NEW'",
                (status, event.reason, str(event.order_id)),
            )
