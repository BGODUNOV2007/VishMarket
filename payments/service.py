from fastapi import HTTPException

from common.contracts import Charge
from common.db import Database, enqueue

MAX_BALANCE = 10**15
SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (
    user_id TEXT PRIMARY KEY, balance INTEGER NOT NULL DEFAULT 0 CHECK(balance>=0)
) STRICT;
CREATE TABLE IF NOT EXISTS credits (
    user_id TEXT NOT NULL, request_key TEXT NOT NULL, amount INTEGER NOT NULL,
    balance_after INTEGER NOT NULL, PRIMARY KEY(user_id,request_key)
);
CREATE TABLE IF NOT EXISTS inbox (
    event_id TEXT PRIMARY KEY, order_id TEXT NOT NULL UNIQUE,
    user_id TEXT NOT NULL, amount INTEGER NOT NULL CHECK(amount>0), reason TEXT
);
"""


class Payments(Database):
    def __init__(self, path):
        super().__init__(path, SCHEMA)

    def create(self, user):
        with self.connect(write=True) as db:
            if not db.execute("INSERT OR IGNORE INTO accounts(user_id) VALUES (?)", (user,)).rowcount:
                raise HTTPException(409, "Счёт уже открыт")
            return {"user_id": user, "balance": 0}

    def balance(self, user):
        with self.connect() as db:
            row = db.execute("SELECT * FROM accounts WHERE user_id=?", (user,)).fetchone()
            if not row:
                raise HTTPException(404, "Счёт не найден")
            return dict(row)

    def credit(self, user, amount, key=None):
        with self.connect(write=True) as db:
            if key:
                old = db.execute(
                    "SELECT * FROM credits WHERE user_id=? AND request_key=?", (user, key)
                ).fetchone()
                if old:
                    if old["amount"] != amount:
                        raise HTTPException(409, "Ключ уже использован для другой суммы")
                    return {"user_id": user, "balance": old["balance_after"]}
            row = db.execute(
                """UPDATE accounts SET balance=balance+?
                WHERE user_id=? AND balance<=? RETURNING balance""",
                (amount, user, MAX_BALANCE - amount),
            ).fetchone()
            if not row:
                if db.execute("SELECT 1 FROM accounts WHERE user_id=?", (user,)).fetchone():
                    raise HTTPException(409, "Превышен лимит баланса")
                raise HTTPException(404, "Счёт не найден")
            if key:
                db.execute("INSERT INTO credits VALUES (?,?,?,?)", (user, key, amount, row["balance"]))
            return {"user_id": user, "balance": row["balance"]}

    def charge(self, event: Charge):
        # Оба ключа защищают от повторной доставки, в том числе с новым event_id.
        identity = (str(event.event_id), str(event.order_id), event.user_id, event.amount)
        with self.connect(write=True) as db:
            inserted = db.execute(
                """INSERT INTO inbox(event_id,order_id,user_id,amount)
                VALUES (?,?,?,?) ON CONFLICT DO NOTHING""",
                identity,
            )
            if not inserted.rowcount:
                rows = db.execute(
                    "SELECT order_id,user_id,amount FROM inbox WHERE event_id=? OR order_id=?", identity[:2]
                ).fetchall()
                if len(rows) != 1 or tuple(rows[0]) != identity[1:]:
                    raise ValueError("Конфликт данных повторного сообщения")
                return

            debit = db.execute(
                """UPDATE accounts SET balance=balance-?
                WHERE user_id=? AND balance>=?""",
                (event.amount, event.user_id, event.amount),
            )
            reason = None
            if not debit.rowcount:
                exists = db.execute("SELECT 1 FROM accounts WHERE user_id=?", (event.user_id,)).fetchone()
                reason = "INSUFFICIENT_FUNDS" if exists else "NO_ACCOUNT"
                db.execute("UPDATE inbox SET reason=? WHERE order_id=?", (reason, str(event.order_id)))
            enqueue(db, event.result(reason))
