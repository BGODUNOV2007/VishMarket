"""Каждый сервис публикует свой outbox и читает свою очередь JetStream."""

import asyncio
import logging
import os
from contextlib import asynccontextmanager, suppress

import nats
from nats.js.api import AckPolicy, ConsumerConfig, RetentionPolicy, StorageType

from common.db import Database

STREAM = "MARKET"
REQUESTS = "market.charge"
RESULTS = "market.result"
logger = logging.getLogger("uvicorn.error")


async def publish(js, store: Database, subject: str):
    while True:
        rows = await asyncio.to_thread(store.pending)
        for row in rows:
            # PubAck означает, что JetStream принял событие. До него строка остаётся в outbox.
            await js.publish(subject, row["payload"].encode(), headers={"Nats-Msg-Id": row["event_id"]})
            await asyncio.to_thread(store.mark_sent, row["event_id"])
        if not rows:
            await asyncio.sleep(0.15)


async def consume(subscription, store, model, handle):
    while True:
        try:
            messages = await subscription.fetch(1, timeout=1)
        except nats.errors.TimeoutError:
            continue
        for msg in messages:
            try:
                event = model.model_validate_json(msg.data)
                await asyncio.to_thread(handle, event)
            except ValueError as exc:
                # Невалидное сообщение не исправится при повторе. Сохраняем его для разбора.
                await asyncio.to_thread(store.reject, msg.metadata.sequence.stream, msg.data, str(exc))
                logger.warning("Отклонено событие %s: %s", msg.subject, exc)
            # При сбое БД до этой строки не дойдём. JetStream доставит сообщение снова.
            await msg.ack_sync()


def worker(store: Database, *, name, incoming, outgoing, model, handle):
    async def run(app):
        while True:
            connection = None
            try:
                connection = await nats.connect(
                    os.getenv("NATS_URL", "nats://127.0.0.1:4222"),
                    name=name,
                    allow_reconnect=False,
                    connect_timeout=2,
                    reconnect_time_wait=1,
                    max_reconnect_attempts=1,
                    ping_interval=5,
                )
                js = connection.jetstream(timeout=3)
                await js.add_stream(
                    name=STREAM,
                    subjects=[REQUESTS, RESULTS],
                    storage=StorageType.FILE,
                    retention=RetentionPolicy.WORK_QUEUE,
                )
                sub = await js.pull_subscribe(
                    incoming,
                    stream=STREAM,
                    durable=name,
                    config=ConsumerConfig(ack_policy=AckPolicy.EXPLICIT, ack_wait=5, max_deliver=-1),
                )
                app.state.broker = True
                async with asyncio.TaskGroup() as tasks:
                    tasks.create_task(publish(js, store, outgoing))
                    tasks.create_task(consume(sub, store, model, handle))
            except Exception:
                logger.exception("Ошибка очереди %s, повтор через секунду", name)
            finally:
                app.state.broker = False
                if connection:
                    await connection.close()
            await asyncio.sleep(1)

    @asynccontextmanager
    async def lifespan(app):
        app.state.broker = False
        task = asyncio.create_task(run(app))
        try:
            yield
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    return lifespan
