from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from common.contracts import Charge, NewOrder, PaymentResult
from orders.service import Orders
from payments.service import Payments


def request(amount=100):
    return Charge(event_id=uuid4(), order_id=uuid4(), user_id="student", amount=amount)


@pytest.fixture
def payments(tmp_path):
    service = Payments(tmp_path / "payments.db")
    service.create("student")
    service.credit("student", 1000)
    return service


def crash(*_):
    raise RuntimeError("Искусственный сбой записи в outbox")


def test_payment_rollback(payments, monkeypatch):
    event = request()
    with monkeypatch.context() as patch:
        patch.setattr("payments.service.enqueue", crash)
        with pytest.raises(RuntimeError):
            payments.charge(event)
    assert payments.balance("student")["balance"] == 1000
    assert not payments.pending()
    payments.charge(event)
    assert payments.balance("student")["balance"] == 900
    assert len(payments.pending()) == 1


def test_order_rollback(tmp_path, monkeypatch):
    orders = Orders(tmp_path / "orders.db")
    monkeypatch.setattr("orders.service.enqueue", crash)
    with pytest.raises(RuntimeError):
        orders.create("student", NewOrder(description="Тетрадь", amount=100))
    assert not orders.list_for("student")
    assert not orders.pending()


def test_charge_repeated_concurrently(payments):
    event = request()
    with ThreadPoolExecutor(12) as pool:
        list(pool.map(payments.charge, [event] * 30))
    assert payments.balance("student")["balance"] == 900
    assert len(payments.pending()) == 1


def test_concurrent_credits_and_debits(payments):
    def operation(n):
        if n % 2:
            payments.charge(request(15))
        else:
            payments.credit("student", 10)

    with ThreadPoolExecutor(10) as pool:
        list(pool.map(operation, range(100)))
    assert payments.balance("student")["balance"] == 750
    assert len(payments.pending()) == 50


def test_cancelled_order_stays_cancelled_after_credit(payments):
    event = request(1100)
    payments.charge(event)
    payments.credit("student", 500)
    payments.charge(event.model_copy(update={"event_id": uuid4()}))
    assert payments.balance("student")["balance"] == 1500
    (row,) = payments.pending()
    assert PaymentResult.model_validate_json(row["payload"]).reason == "INSUFFICIENT_FUNDS"


def test_conflicting_replay(payments):
    event = request()
    payments.charge(event)
    for change in ({"amount": 20}, {"user_id": "unknown"}, {"order_id": uuid4()}):
        with pytest.raises(ValueError):
            payments.charge(event.model_copy(update=change))
    assert payments.balance("student")["balance"] == 900


def test_final_status_is_immutable(tmp_path):
    orders = Orders(tmp_path / "orders.db")
    order = orders.create("student", NewOrder(description="Тетрадь", amount=100))
    (row,) = orders.pending()
    event = Charge.model_validate_json(row["payload"])
    orders.complete(event.result(None))
    orders.complete(event.result(None))
    with pytest.raises(ValueError):
        orders.complete(event.result("NO_ACCOUNT"))
    assert orders.get("student", order["id"])["status"] == "FINISHED"
