import asyncio
import json
import logging
import os
import random
import signal
import socket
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
PREFETCH = int(os.getenv("WORKER_PREFETCH", "20"))
LEASE_SECONDS = float(os.getenv("LEASE_SECONDS", "30"))  
BUSY_REQUEUE_DELAY = 0.5 
if not 1 <= MAX_ATTEMPTS <= 4:
    raise ValueError("MAX_ATTEMPTS must be between 1 and 4 (limited by schema.sql)")


def emulation_for(channel):
    latency_ms, fail_rate = EMULATION_DEFAULTS[channel]
    key = channel.upper()
    return (float(os.getenv(f"{key}_LATENCY_MS", latency_ms)) / 1000,
            float(os.getenv(f"{key}_FAIL_RATE", fail_rate)))


EMULATION = {channel: emulation_for(channel) for channel in CHANNELS}
stats = Counter()


class DeliveryError(Exception):
    pass


async def deliver(channel):
    """Emulated delivery: configurable latency (+-50%) and failure probability per channel."""
    latency, fail_rate = EMULATION[channel]
    await asyncio.sleep(latency * random.uniform(0.5, 1.5))
    if random.random() < fail_rate:
        raise DeliveryError(f"emulated {channel} provider failure")


def parse(message):
    event = json.loads(message.body)
    channel = event["channel"]
    if channel not in CHANNELS:
        raise ValueError(f"unknown channel {channel!r}")
    return event, UUID(event["notification_id"]), int(event["attempt_no"]), channel


async def claim(conn, notification_id, attempt):
    """Take a lease on the notification, so that only one worker delivers it at a time.

    Returns "claimed", "duplicate" (already processed, nothing to do) or "busy" (another worker holds the lease).
    """
    claimed = await conn.fetchval(
        """
        UPDATE notifications
        SET processing_until = clock_timestamp() + $3::double precision * interval '1 second'
        WHERE id = $1 AND status = 'queued' AND attempts < $2
          AND (processing_until IS NULL OR processing_until < clock_timestamp())
        RETURNING 1
        """, notification_id, attempt, LEASE_SECONDS)
    if claimed:
        return "claimed"
    row = await conn.fetchrow("SELECT status, attempts FROM notifications WHERE id = $1", notification_id)
    if row is None or row["status"] != "queued" or row["attempts"] >= attempt:
        return "duplicate"
    return "busy"


async def release(pool, notification_id):
    with suppress(Exception):
        async with pool.acquire() as conn:
            await conn.execute("UPDATE notifications SET processing_until = NULL WHERE id = $1", notification_id)


async def process(pool, event, notification_id, attempt, channel):
    async with pool.acquire() as conn:
        state = await claim(conn, notification_id, attempt)
    if state != "claimed":
        return state

    try:
        error = None
        stats["delivery_attempts"] += 1
        try:
            await deliver(channel)
        except DeliveryError as exc:
            error = str(exc)
        return await finalize(pool, event, notification_id, attempt, channel, error)
    except BaseException:
        await release(pool, notification_id)
        raise


async def finalize(pool, event, notification_id, attempt, channel, error):
    async with pool.acquire() as conn:
        async with conn.transaction():
            if error is None:
                updated = await conn.fetchval(
                    """
                    UPDATE notifications
                    SET status = 'sent', attempts = $2, last_error = NULL, processing_until = NULL,
                        updated_at = now(), completed_at = now()
                    WHERE id = $1 AND status = 'queued' AND attempts < $2
                    RETURNING 1
                    """, notification_id, attempt)
                return "sent" if updated else "duplicate"

            if attempt >= MAX_ATTEMPTS:
                updated = await conn.fetchval(
                    """
                    UPDATE notifications
                    SET status = 'failed', attempts = $2, last_error = $3, processing_until = NULL,
                        updated_at = now(), completed_at = now()
                    WHERE id = $1 AND status = 'queued' AND attempts < $2
                    RETURNING 1
                    """, notification_id, attempt, error)
                return "failed" if updated else "duplicate"

            updated = await conn.fetchval(
                """
                UPDATE notifications
                SET attempts = $2, last_error = $3, processing_until = NULL, updated_at = now()
                WHERE id = $1 AND status = 'queued' AND attempts < $2
                RETURNING 1
                """, notification_id, attempt, error)
            if not updated:
                return "duplicate"

            retry_event_id = uuid4()
            retry = {**event, "event_id": str(retry_event_id), "attempt_no": attempt + 1}
            delay = min(30.0, RETRY_BASE_DELAY * 2 ** (attempt - 1))
            await conn.execute(
                """
                INSERT INTO outbox (event_id, notification_id, attempt_no, channel, payload, available_at)
                VALUES ($1, $2, $3, $4, $5::jsonb, clock_timestamp() + $6::double precision * interval '1 second')
                ON CONFLICT (notification_id, attempt_no) DO NOTHING
                """,
                retry_event_id, notification_id, attempt + 1, channel,
                json.dumps(retry, ensure_ascii=False), delay)
            return "retry"


async def handle(pool, message):
    try:
        try:
            event, notification_id, attempt, channel = parse(message)
        except (ValueError, KeyError, TypeError):
            log.error("Dropping malformed message %s", message.message_id)
            stats["malformed"] += 1
            await message.reject(requeue=False)
            return

        result = await process(pool, event, notification_id, attempt, channel)
        if result == "busy":
            stats["busy"] += 1
            await asyncio.sleep(BUSY_REQUEUE_DELAY)
            await message.nack(requeue=True)
            return
        await message.ack()
        stats[result] += 1
        log.debug("%s attempt=%d %s -> %s", channel, attempt, notification_id, result)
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
    channels = [c.strip() for c in os.getenv("WORKER_CHANNELS", ",".join(CHANNELS)).split(",") if c.strip()]
    unknown = set(channels) - set(CHANNELS)
    if unknown:
        raise ValueError(f"Unknown channels in WORKER_CHANNELS: {sorted(unknown)}")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1,
                                     max_size=int(os.getenv("WORKER_DB_POOL", "5")), command_timeout=10)
    async with pool.acquire() as conn:
        await conn.execute("ALTER TABLE notifications ADD COLUMN IF NOT EXISTS processing_until TIMESTAMPTZ")
    reporter = asyncio.create_task(report_stats())
    in_flight = set()

    async def on_message(message):
        task = asyncio.create_task(handle(pool, message))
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

                log.info("Worker %s consuming %s (prefetch=%d, max attempts=%d)",
                         WORKER_ID, channels, PREFETCH, MAX_ATTEMPTS)
                await stop.wait()

                for queue, tag in consumers:
                    with suppress(Exception):
                        await queue.cancel(tag)
                if in_flight:
                    await asyncio.wait(set(in_flight), timeout=8)
    finally:
        reporter.cancel()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
