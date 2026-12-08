import asyncio
import json
import logging
import os
import random
import signal
import socket
import math
from collections import Counter
from contextlib import suppress
from uuid import UUID, uuid4

import aio_pika
import asyncpg

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("worker")

CHANNELS = ("email", "sms", "push")
EMULATION_DEFAULTS = {"email": (50, 0.05), "sms": (100, 0.10), "push": (20, 0.02)}


WORKER_ID = socket.gethostname()
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "4"))
RETRY_BASE_DELAY = float(os.getenv("RETRY_BASE_DELAY", "2"))
PREFETCH = int(os.getenv("WORKER_PREFETCH", "4"))
CONCURRENCY = int(os.getenv("WORKER_CONCURRENCY", "5"))
LEASE_SECONDS = float(os.getenv("LEASE_SECONDS", "30"))
BUSY_REQUEUE_DELAY = float(os.getenv("BUSY_REQUEUE_DELAY", "0.5"))
SHUTDOWN_WAIT = float(os.getenv("SHUTDOWN_WAIT", "20"))
LOG_DELIVERIES = os.getenv("LOG_DELIVERIES", "0") == "1"

if not 1 <= MAX_ATTEMPTS <= 4:
    raise ValueError("MAX_ATTEMPTS must be between 1 and 4 (limited by schema.sql)")
if CONCURRENCY < 1:
    raise ValueError("WORKER_CONCURRENCY must be positive")
if os.getenv("EMULATION_SEED"):
    random.seed(os.environ["EMULATION_SEED"])

def emulation_for(channel):
    latency_ms, fail_rate = EMULATION_DEFAULTS[channel]
    key = channel.upper()
    return (float(os.getenv(f"{key}_LATENCY_MS", latency_ms)) / 1000,
            float(os.getenv(f"{key}_FAIL_RATE", fail_rate)))


EMULATION = {channel: emulation_for(channel) for channel in CHANNELS}
stats = Counter()

if PREFETCH < 1:
    raise ValueError("WORKER_PREFETCH must be positive")

if not math.isfinite(LEASE_SECONDS) or LEASE_SECONDS < 10:
    raise ValueError("LEASE_SECONDS must be finite and at least 10")

for value in (RETRY_BASE_DELAY, BUSY_REQUEUE_DELAY, SHUTDOWN_WAIT):
    if not math.isfinite(value) or value <= 0:
        raise ValueError("Delays must be finite and positive")

for latency, probability in EMULATION.values():
    if (not math.isfinite(latency) or latency < 0 or not math.isfinite(probability) or not 0 <= probability <= 1):
        raise ValueError("Invalid emulation settings")

class DeliveryError(Exception):
    pass


async def deliver(channel):
    latency, fail_rate = EMULATION[channel]
    await asyncio.sleep(latency * random.uniform(0.5, 1.5))
    if random.random() < fail_rate:
        raise DeliveryError(f"emulated {channel} provider failure")


class InvalidEvent(ValueError):
    pass


def parse(message):
    try:
        event = json.loads(message.body)
        if not isinstance(event, dict):
            raise ValueError("event must be an object")

        if (type(event.get("schema_version")) is not int or event["schema_version"] != 1):
            raise ValueError("unsupported schema_version")
        if event.get("event_type") != "notification.requested":
            raise ValueError("unsupported event_type")

        channel = event["channel"]
        if channel not in CHANNELS or channel != message.routing_key:
            raise ValueError("channel/routing_key mismatch")

        attempt = event["attempt_no"]
        if type(attempt) is not int or not 1 <= attempt <= MAX_ATTEMPTS:
            raise ValueError("invalid attempt_no")

        for key in ("notification_id", "event_id"):
            if not isinstance(event[key], str):
                raise ValueError(f"{key} must be a UUID string")
            UUID(event[key])

        if message.message_id != event["event_id"]:
            raise ValueError("event_id/message_id mismatch")

        for key in ("user_id", "message"):
            if not isinstance(event[key], str) or not event[key].strip():
                raise ValueError(f"invalid {key}")

        return event, UUID(event["notification_id"]), attempt, channel

    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise InvalidEvent(str(exc)) from exc


async def claim(conn, notification_id, attempt, token, event):
    async with conn.transaction():
        row = await conn.fetchrow("SELECT * FROM notifications WHERE id = $1 FOR UPDATE", notification_id)
        if row is None:
            raise InvalidEvent("unknown notification_id")

        if any(row[key] != event[key] for key in ("user_id", "channel", "message")):
            raise InvalidEvent("payload differs from PostgreSQL")
        if row["status"] != "queued" or row["attempts"] >= attempt:
            return "duplicate"
        if attempt != row["attempts"] + 1:
            raise InvalidEvent("out-of-order attempt")

        updated = await conn.fetchval(
            """
            UPDATE notifications
            SET processing_token = $2,
                processing_worker = $3,
                processing_until = clock_timestamp() + $4::double precision * interval '1 second'
            WHERE id = $1
              AND (processing_until IS NULL OR processing_until <= clock_timestamp())
            RETURNING 1
            """, notification_id, token, WORKER_ID, LEASE_SECONDS)

        return "claimed" if updated else "busy"


async def release(pool, notification_id, token):
    with suppress(Exception):
        async with asyncio.timeout(3):
            async with pool.acquire() as conn:
                await conn.execute(
                    """
                    UPDATE notifications
                    SET processing_until = NULL,
                        processing_token = NULL,
                        processing_worker = NULL
                    WHERE id = $1 AND processing_token = $2
                    """, notification_id, token)


async def renew(pool, notification_id, token):
    while True:
        await asyncio.sleep(LEASE_SECONDS / 3)

        async with pool.acquire(timeout=3) as conn:
            updated = await conn.fetchval(
                """
                UPDATE notifications
                SET processing_until = clock_timestamp() + $3::double precision * interval '1 second'
                WHERE id = $1
                  AND processing_token = $2
                  AND status = 'queued'
                  AND processing_until > clock_timestamp()
                RETURNING 1
                """, notification_id, token, LEASE_SECONDS, timeout=3)

        if not updated:
            raise RuntimeError("Delivery lease lost")


async def process(pool, event, notification_id, attempt, channel):
    token = uuid4()
    async with pool.acquire(timeout=3) as conn:
        state = await claim(conn, notification_id, attempt, token, event)

    if state != "claimed":
        return state

    stats["delivery_attempts"] += 1
    if LOG_DELIVERIES:
        log.info(json.dumps({
            "event": "delivery_started",
            "id": str(notification_id),
            "attempt": attempt,
            "worker": WORKER_ID,
        }))

    sending = asyncio.create_task(deliver(channel))
    renewing = asyncio.create_task(renew(pool, notification_id, token))
    try:
        done, _ = await asyncio.wait((sending, renewing), return_when=asyncio.FIRST_COMPLETED)
        if renewing in done:
            renewing.result()
            raise RuntimeError("Lease renewal stopped")

        error = None
        try:
            sending.result()
        except DeliveryError as exc:
            error = str(exc)

        renewing.cancel()
        await asyncio.gather(renewing, return_exceptions=True)
        return await finalize(pool, event, notification_id, attempt, channel, error, token)

    finally:
        sending.cancel()
        renewing.cancel()
        await asyncio.gather(sending, renewing, return_exceptions=True)
        await release(pool, notification_id, token)


async def finalize(pool, event, notification_id, attempt, channel, error, token):
    status = ("sent" if error is None else ("failed" if attempt >= MAX_ATTEMPTS else "queued"))

    async with pool.acquire(timeout=3) as conn:
        async with conn.transaction():
            updated = await conn.fetchval(
                """
                UPDATE notifications
                SET status = $3,
                    attempts = $2,
                    last_error = $4,
                    processing_until = NULL,
                    processing_token = NULL,
                    processing_worker = NULL,
                    updated_at = clock_timestamp(),
                    completed_at = CASE
                        WHEN $3 = 'queued' THEN NULL
                        ELSE clock_timestamp()
                    END
                WHERE id = $1
                  AND processing_token = $5
                  AND processing_until > clock_timestamp()
                  AND status = 'queued'
                  AND attempts = $2 - 1
                RETURNING 1
                """, notification_id, attempt, status, error, token)

            if not updated:
                return "busy"

            if status == "queued":
                retry_event_id = uuid4()
                retry = {**event, "event_id": str(retry_event_id), "attempt_no": attempt + 1}
                delay = min(30.0, RETRY_BASE_DELAY * 2 ** (attempt - 1))

                await conn.execute(
                    """
                    INSERT INTO outbox (event_id, notification_id, attempt_no, channel, payload, available_at)
                    VALUES ($1, $2, $3, $4, $5::jsonb, clock_timestamp() + $6::double precision * interval '1 second')
                    """,
                    retry_event_id, notification_id, attempt + 1, channel, json.dumps(retry, ensure_ascii=False), delay)
                return "retry"

            return status


async def handle(pool, message, slots):
    try:
        try:
            event, notification_id, attempt, channel = parse(message)
        except (ValueError, KeyError, TypeError):
            log.error("Dropping malformed message %s", message.message_id)
            stats["malformed"] += 1
            await message.reject(requeue=False)
            return

        async with slots:
            result = await process(pool, event, notification_id, attempt, channel)

        if result == "busy":
            stats["busy"] += 1
            await asyncio.sleep(BUSY_REQUEUE_DELAY)
            await message.nack(requeue=True)
            return
        await message.ack()
        stats[result] += 1
        if LOG_DELIVERIES:
            log.info("%s attempt=%d %s -> %s", channel, attempt, notification_id, result)

    except InvalidEvent as exc:
        log.error("Invalid event: %s", exc)
        stats["malformed"] += 1
        await message.reject(requeue=False)
    except Exception:
        log.exception("Processing failed; message returned to the queue")
        stats["requeued"] += 1
        await asyncio.sleep(1)
        with suppress(Exception):
            await message.nack(requeue=True)


async def report_stats():
    while True:
        await asyncio.sleep(10)
        if stats:
            log.info("worker=%s last 10s: %s", WORKER_ID, dict(stats))
            stats.clear()


async def main():
    channels = list(dict.fromkeys(c.strip()
        for c in os.getenv("WORKER_CHANNELS", ",".join(CHANNELS)).split(",") if c.strip()))
    unknown = set(channels) - set(CHANNELS)
    if unknown or not channels:
        raise ValueError(f"Invalid WORKER_CHANNELS: {channels}")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1,
                                     max_size=int(os.getenv("WORKER_DB_POOL", "5")), command_timeout=10)
    slots = asyncio.Semaphore(CONCURRENCY)
    reporter = asyncio.create_task(report_stats())
    in_flight = set()

    async def on_message(message):
        task = asyncio.create_task(handle(pool, message, slots))
        in_flight.add(task)
        task.add_done_callback(in_flight.discard)

    try:
        while not stop.is_set():
            try:
                connection = await aio_pika.connect_robust(os.environ["AMQP_URL"], timeout=5)
            except Exception:
                log.exception("Cannot connect to RabbitMQ; retrying")
                await asyncio.sleep(2)
                continue

            async with connection:
                channel = await connection.channel()
                await channel.set_qos(prefetch_count=PREFETCH)

                exchange = await channel.declare_exchange("notifications.v1", aio_pika.ExchangeType.DIRECT,
                                                          durable=True)
                consumers = []
                for name in channels:
                    queue = await channel.declare_queue(f"notifications.{name}", durable=True, arguments={
                        "x-queue-type": "classic",
                        "x-max-length": int(os.getenv("QUEUE_MAX_LENGTH", "100000")),
                        "x-overflow": "reject-publish"})
                    await queue.bind(exchange, routing_key=name)
                    consumers.append((queue, await queue.consume(on_message)))

                log.info("Worker %s consuming %s (prefetch=%d, concurrency=%d, max attempts=%d)",
                         WORKER_ID, channels, PREFETCH, CONCURRENCY, MAX_ATTEMPTS)
                await stop.wait()

                for queue, tag in consumers:
                    with suppress(Exception):
                        await queue.cancel(tag)
                if in_flight:
                    _, unfinished = await asyncio.wait(set(in_flight), timeout=SHUTDOWN_WAIT)
                    for task in unfinished:
                        task.cancel()
                    await asyncio.gather(*unfinished, return_exceptions=True)

    finally:
        remaining = list(in_flight)
        for task in remaining:
            task.cancel()

        await asyncio.gather(*remaining, return_exceptions=True)
        reporter.cancel()
        with suppress(asyncio.CancelledError):
            await reporter

        try:
            await asyncio.wait_for(pool.close(), timeout=5)
        except TimeoutError:
            pool.terminate()


if __name__ == "__main__":
    asyncio.run(main())
