import os
from pathlib import Path

from fastapi import FastAPI

from common.broker import REQUESTS, RESULTS, worker
from common.contracts import Account, Charge, Credit, Key, User
from payments.service import Payments

store = Payments(Path(os.getenv("DATA_DIR", "data/payments")) / "payments.db")
app = FastAPI(
    title="ВышМаркет · Payments",
    lifespan=worker(
        store, name="payments", incoming=REQUESTS, outgoing=RESULTS, model=Charge, handle=store.charge
    ),
)


@app.post("/accounts", status_code=201, response_model=Account)
def create(user: User):
    return store.create(user)


@app.post("/accounts/top-up", response_model=Account)
def credit(user: User, body: Credit, key: Key = None):
    return store.credit(user, body.amount, key)


@app.get("/accounts/balance", response_model=Account)
def balance(user: User):
    return store.balance(user)


@app.get("/health")
def health():
    return {"service": "payments", "broker": app.state.broker}
