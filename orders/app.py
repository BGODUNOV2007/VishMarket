import os
from pathlib import Path
from uuid import UUID

from fastapi import FastAPI

from common.broker import REQUESTS, RESULTS, worker
from common.contracts import Key, NewOrder, Order, PaymentResult, User
from orders.service import Orders

store = Orders(Path(os.getenv("DATA_DIR", "data/orders")) / "orders.db")
app = FastAPI(
    title="ВышМаркет · Orders",
    lifespan=worker(
        store, name="orders", incoming=RESULTS, outgoing=REQUESTS, model=PaymentResult, handle=store.complete
    ),
)


@app.post("/orders", status_code=202, response_model=Order)
def create(user: User, body: NewOrder, key: Key = None):
    return store.create(user, body, key)


@app.get("/orders", response_model=list[Order])
def orders(user: User):
    return store.list_for(user)


@app.get("/orders/{order_id}", response_model=Order)
def status(user: User, order_id: UUID):
    return store.get(user, order_id)


@app.get("/health")
def health():
    return {"service": "orders", "broker": app.state.broker}
