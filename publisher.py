import asyncio
import logging
import os
import signal
import aio_pika
import asyncpg
from pamqp.commands import Basic

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("publisher")


async def publish_one(exchange, row):
    message = aio_pika.Message(
        body=row["payload"].encode(),
        content_type="application/json",
        content_encoding="utf-8",
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        message_id=str(row["event_id"]),
        correlation_id=str(row["notification_id"]),
        type="notification.requested",
        headers={"schema_version": 1},
    )

    async with asyncio.timeout(6):
        confirmation = await exchange.publish(message, routing_key=row["channel"], mandatory=True, timeout=5)
    if not isinstance(confirmation, Basic.Ack):
        raise RuntimeError("Broker did not acknowledge publication")


async def publish_batch(pool, exchange):
    async with pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                """
                SELECT *
                FROM outbox
                WHERE published_at IS NULL
                  AND available_at <= now()
                ORDER BY available_at, id
                LIMIT $1
                FOR UPDATE SKIP LOCKED
                """, int(os.getenv("PUBLISH_BATCH_SIZE", "100")))

            if not rows:
                return 0

            results = await asyncio.gather(
                *(publish_one(exchange, row) for row in rows), return_exceptions=True)
            success = []
            failed = []

            for row, result in zip(rows, results):
                if isinstance(result, BaseException):
                    delay = min(30, 2 ** min(row["publish_attempts"], 5))
                    failed.append((row["id"], str(result)[:500], float(delay)))
                else:
                    success.append((row["id"],))

            if success:
                await conn.executemany(
                    """
                    UPDATE outbox
                    SET
                        published_at = clock_timestamp(),
                        publish_attempts = publish_attempts + 1,
                        last_error = NULL
                    WHERE id = $1
                    """, success)
            if failed:
                await conn.executemany(
                    """
                    UPDATE outbox
                    SET
                        publish_attempts = publish_attempts + 1,
                        last_error = $2,
                        available_at =
                            clock_timestamp()
                            + $3::double precision
                            * interval '1 second'
                    WHERE id = $1
                    """, failed)

                log.warning("Publication retries scheduled: %d", len(failed))
            return len(rows)


async def main():
    current = asyncio.current_task()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, current.cancel)
    pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=2, command_timeout=15)

    try:
        while True:
            try:
                connection = await aio_pika.connect_robust(os.environ["AMQP_URL"], timeout=5)
                async with connection:
                    channel = await connection.channel(publisher_confirms=True, on_return_raises=True)

                    exchange = await channel.declare_exchange("notifications.v1", aio_pika.ExchangeType.DIRECT,
                                                              durable=True)
                    for name in ("email", "sms", "push"):
                        queue = await channel.declare_queue(f"notifications.{name}", durable=True, arguments={
                            "x-queue-type": "classic",
                            "x-max-length": int(os.getenv("QUEUE_MAX_LENGTH", "100000")),
                            "x-overflow": "reject-publish"})

                        await queue.bind(exchange, routing_key=name)

                    log.info("Publisher ready")
                    while True:
                        processed = await publish_batch(pool, exchange)
                        if processed == 0:
                            await asyncio.sleep(0.1)
            except Exception:
                log.exception("Publisher connection/transaction failed; retrying")
                await asyncio.sleep(2)
    finally:
        await pool.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass