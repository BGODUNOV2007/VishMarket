"""Проверки через HTTP с настоящим JetStream и остановкой процессов."""

import asyncio
import json
import shutil
import socket
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from uuid import uuid4

import httpx
import nats
import pytest

from common.broker import REQUESTS, STREAM
from common.contracts import Charge
from payments.service import Payments
from run_local import BROKER, Cluster

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not shutil.which(BROKER), reason="Нужен nats-server"),
]


def wait(check, timeout=18):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        try:
            if result := check():
                return result
        except httpx.RequestError:
            pass
        time.sleep(0.1)
    raise AssertionError("Состояние не достигнуто за отведённое время")


def ready(cluster):
    with httpx.Client(timeout=1, trust_env=False) as http:
        for name in ("gateway", "orders", "payments"):
            wait(lambda: http.get(cluster.url(name) + "/health").json().get("broker", name == "gateway"))


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    path = tmp_path_factory.mktemp("market")
    sockets = [socket.socket() for _ in range(4)]
    for sock in sockets:
        sock.bind(("127.0.0.1", 0))
    instance = Cluster(
        path, dict(zip(("gateway", "orders", "payments", "nats"), [s.getsockname()[1] for s in sockets]))
    )
    for sock in sockets:
        sock.close()
    with (path / "run.log").open("a") as log:
        instance.log = log
        try:
            for name in ("nats", "orders", "payments", "gateway"):
                instance.start(name, log)
            ready(instance)
            yield instance
        finally:
            instance.close()


@pytest.fixture
def api(cluster):
    with httpx.Client(
        base_url=cluster.url("gateway"), headers={"X-User-Id": str(uuid4())}, trust_env=False
    ) as client:
        yield client


def order(api, amount=300, **kwargs):
    r = api.post("/orders", json={"amount": amount, "description": "Кружка"}, **kwargs)
    assert r.status_code == 202, r.text
    return r.json()


def final(api, item):
    def check():
        response = api.get("/orders/" + item["id"])
        response.raise_for_status()
        row = response.json()
        return row if row["status"] != "NEW" else None

    return wait(check)


def fund(api, amount=500):
    assert api.post("/accounts").status_code == 201
    assert api.post("/accounts/top-up", json={"amount": amount}).json()["balance"] == amount


def balance(api):
    return api.get("/accounts/balance").json()["balance"]


def test_purchase_and_permissions(api):
    fund(api)
    assert api.post("/accounts").status_code == 409
    item = order(api)
    assert item["status"] == "NEW"
    paid = final(api, item)
    assert paid["status"] == "FINISHED" and paid["reason"] is None
    assert balance(api) == 200
    assert api.get("/orders").json() == [paid]
    other = {"X-User-Id": "other"}
    assert api.get("/orders/" + item["id"], headers=other).status_code == 404
    assert api.get("/orders", headers=other).json() == []
    assert api.get("/accounts/balance", headers=other).status_code == 404


def test_declines(api):
    assert api.post("/accounts/top-up", json={"amount": 300}).status_code == 404
    first = final(api, order(api))
    assert (first["status"], first["reason"]) == ("CANCELLED", "NO_ACCOUNT")
    fund(api, 200)
    second = final(api, order(api))
    assert (second["status"], second["reason"]) == ("CANCELLED", "INSUFFICIENT_FUNDS")
    assert balance(api) == 200


def test_http_retries(api):
    api.post("/accounts")
    key = {"Idempotency-Key": "same"}
    for _ in range(2):
        assert api.post("/accounts/top-up", json={"amount": 300}, headers=key).json()["balance"] == 300
    assert api.post("/accounts/top-up", json={"amount": 301}, headers=key).status_code == 409
    first = order(api, headers=key)
    assert order(api, headers=key)["id"] == first["id"]
    assert api.post("/orders", json={"amount": 1, "description": "Кружка"}, headers=key).status_code == 409
    assert final(api, first)["status"] == "FINISHED"
    assert balance(api) == 0


def test_broker_outage_and_restart(api, cluster):
    fund(api)
    cluster.stop("nats")
    try:
        item = order(api)
        assert api.get("/orders/" + item["id"]).json()["status"] == "NEW"
        cluster.stop("orders")
        cluster.start("orders", cluster.log)
        wait(lambda: api.get("/orders/" + item["id"]).status_code == 200)
    finally:
        cluster.start("nats", cluster.log)
    ready(cluster)
    assert final(api, item)["status"] == "FINISHED"
    assert balance(api) == 200


def test_payments_down(api, cluster):
    fund(api)
    cluster.stop("payments")
    try:
        assert api.get("/accounts/balance").status_code == 503
        item = order(api)
        assert api.get("/orders/" + item["id"]).json()["status"] == "NEW"
        with closing(sqlite3.connect(cluster.data / "orders/orders.db")) as db:
            wait(
                lambda: db.execute(
                    "SELECT sent_at FROM outbox WHERE json_extract(payload,'$.order_id')=?", (item["id"],)
                ).fetchone()[0]
            )
    finally:
        cluster.start("payments", cluster.log)
    ready(cluster)
    assert final(api, item)["status"] == "FINISHED"
    assert balance(api) == 200


def test_duplicate_messages_via_jetstream(api, cluster):
    fund(api, 1000)
    item = order(api)
    assert final(api, item)["status"] == "FINISHED"
    with closing(sqlite3.connect(cluster.data / "orders/orders.db")) as db:
        payload = json.loads(
            db.execute(
                "SELECT payload FROM outbox WHERE json_extract(payload,'$.order_id')=?", (item["id"],)
            ).fetchone()[0]
        )

    async def replay():
        nc = await nats.connect(f"nats://127.0.0.1:{cluster.ports['nats']}")
        try:
            js = nc.jetstream()
            # Без заголовка дедупликации, чтобы копии дошли непосредственно до Payments.
            await js.publish(REQUESTS, json.dumps(payload).encode())
            payload["event_id"] = str(uuid4())
            await js.publish(REQUESTS, json.dumps(payload).encode())
        finally:
            await nc.close()

    asyncio.run(replay())
    # Следующий запрос в той же очереди подтверждает прохождение обеих копий.
    assert final(api, order(api, 100))["status"] == "FINISHED"
    assert balance(api) == 600


def test_crash_after_commit_before_ack(api, cluster):
    fund(api, 1000)
    cluster.stop("payments")

    async def commit_without_ack():
        nc = await nats.connect(f"nats://127.0.0.1:{cluster.ports['nats']}")
        try:
            sub = await nc.jetstream().pull_subscribe(REQUESTS, durable="payments", stream=STREAM)
            (msg,) = await sub.fetch(1, timeout=5)
            event = Charge.model_validate_json(msg.data)
            assert str(event.order_id) == item["id"]
            Payments(cluster.data / "payments/payments.db").charge(event)
            # Имитируем завершение процесса сразу после COMMIT.
            return msg.metadata.sequence.stream
        finally:
            await nc.close()

    async def wait_for_ack(seq):
        nc = await nats.connect(f"nats://127.0.0.1:{cluster.ports['nats']}")
        try:
            js = nc.jetstream()
            async with asyncio.timeout(12):
                while (await js.consumer_info(STREAM, "payments")).ack_floor.stream_seq < seq:
                    await asyncio.sleep(0.1)
        finally:
            await nc.close()

    try:
        item = order(api)
        seq = asyncio.run(commit_without_ack())
    finally:
        cluster.start("payments", cluster.log)
    ready(cluster)
    assert final(api, item)["status"] == "FINISHED"
    asyncio.run(wait_for_ack(seq))
    assert balance(api) == 700


def test_competing_orders(api):
    fund(api, 500)
    with ThreadPoolExecutor(8) as pool:
        items = list(pool.map(lambda _: order(api, 100), range(12)))
    statuses = [final(api, i)["status"] for i in items]
    assert statuses.count("FINISHED") == 5 and statuses.count("CANCELLED") == 7
    assert balance(api) == 0


@pytest.mark.parametrize("amount", [0, -1, True, 1.5, "100", 10**12 + 1])
def test_bad_amount(api, amount):
    assert api.post("/accounts/top-up", json={"amount": amount}).status_code == 422
    assert api.post("/orders", json={"amount": amount, "description": "Худи"}).status_code == 422


def test_contract(api):
    paths = api.get("/openapi.json").json()["paths"]
    for path in ("/orders", "/orders/{order_id}", "/accounts", "/accounts/top-up", "/accounts/balance"):
        for route in paths[path].values():
            assert any(p["name"] == "X-User-Id" and p["required"] for p in route["parameters"])
    assert api.get("/orders", headers={"X-User-Id": "bad id"}).status_code == 422
    assert httpx.get(str(api.base_url) + "/orders", trust_env=False).status_code == 422
    assert api.post("/orders", json={"amount": 1, "description": "  "}).status_code == 422
