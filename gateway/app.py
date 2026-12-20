"""Маршрутизация HTTP. Состояние заказов и денег принадлежит бизнес-сервисам."""

import os
from contextlib import asynccontextmanager
from uuid import UUID

import httpx
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import RedirectResponse

from common.contracts import Account, Credit, Key, NewOrder, Order, User

ORDERS = os.getenv("ORDERS_URL", "http://127.0.0.1:8001")
PAYMENTS = os.getenv("PAYMENTS_URL", "http://127.0.0.1:8002")


@asynccontextmanager
async def lifespan(app):
    async with httpx.AsyncClient(timeout=8, trust_env=False) as client:
        app.state.http = client
        yield


app = FastAPI(
    title="ВышМаркет",
    version="1.0",
    lifespan=lifespan,
    description="""Укажите один и тот же X-User-Id во всех запросах. Суммы задаются в копейках.
    Откройте счёт, пополните баланс, создайте заказ и запросите его статус.
    Для безопасного повтора пополнения или заказа передайте прежний Idempotency-Key.""",
    responses={503: {"description": "Сервис недоступен"}, 504: {"description": "Истекло время ожидания"}},
)


async def forward(base, method, path, user, body=None, key=None):
    headers = {"X-User-Id": user}
    if key:
        headers["Idempotency-Key"] = key
    try:
        r = await app.state.http.request(
            method, base + path, headers=headers, json=body.model_dump() if body else None
        )
    except httpx.TimeoutException as exc:
        raise HTTPException(504, "Истекло время ожидания сервиса") from exc
    except httpx.RequestError as exc:
        raise HTTPException(503, "Сервис временно недоступен") from exc
    if r.status_code >= 500:
        raise HTTPException(502, "Внутренний сервис вернул ошибку")
    return Response(r.content, r.status_code, media_type="application/json")


@app.post(
    "/accounts",
    tags=["Счёт"],
    summary="Открыть счёт",
    status_code=201,
    response_model=Account,
    responses={409: {"description": "Счёт уже открыт"}},
)
async def create_account(user: User):
    return await forward(PAYMENTS, "POST", "/accounts", user)


@app.post(
    "/accounts/top-up",
    tags=["Счёт"],
    summary="Пополнить счёт",
    response_model=Account,
    responses={404: {"description": "Счёт не найден"}, 409: {"description": "Лимит или конфликт ключа"}},
)
async def top_up(user: User, body: Credit, key: Key = None):
    return await forward(PAYMENTS, "POST", "/accounts/top-up", user, body, key)


@app.get(
    "/accounts/balance",
    tags=["Счёт"],
    summary="Проверить баланс",
    response_model=Account,
    responses={404: {"description": "Счёт не найден"}},
)
async def balance(user: User):
    return await forward(PAYMENTS, "GET", "/accounts/balance", user)


@app.post(
    "/orders",
    tags=["Заказы"],
    summary="Создать заказ и запустить оплату",
    status_code=202,
    response_model=Order,
    responses={409: {"description": "Конфликт ключа"}},
)
async def create_order(user: User, body: NewOrder, key: Key = None):
    """Первый ответ содержит NEW. После обработки платежа статус станет FINISHED или CANCELLED."""
    return await forward(ORDERS, "POST", "/orders", user, body, key)


@app.get("/orders", tags=["Заказы"], summary="Получить свои заказы", response_model=list[Order])
async def orders(user: User):
    return await forward(ORDERS, "GET", "/orders", user)


@app.get(
    "/orders/{order_id}",
    tags=["Заказы"],
    summary="Узнать статус заказа",
    response_model=Order,
    responses={404: {"description": "Заказ не найден"}},
)
async def status(user: User, order_id: UUID):
    return await forward(ORDERS, "GET", f"/orders/{order_id}", user)


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse("/docs")


@app.get("/health", tags=["Состояние"], summary="Проверить доступность шлюза")
def health():
    return {"service": "gateway", "status": "ok"}
