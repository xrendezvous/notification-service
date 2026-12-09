import asyncio
import hashlib
import json
import logging
import os
import socket
import time
from contextlib import asynccontextmanager, suppress
from typing import Annotated, Literal
from uuid import UUID, uuid4

import asyncpg
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field


logging.basicConfig(level=logging.INFO)
log = logging.getLogger("api")
INSTANCE = socket.gethostname()
LIMIT = int(os.getenv("MAX_QUEUED", "100000"))
if LIMIT < 1:
    raise ValueError("MAX_QUEUED must be positive")


_db_timing_last = {}
@asynccontextmanager
async def timed_db_context(label, context):
    started = time.perf_counter()
    entered = None
    body_finished = None
    error = None

    try:
        async with context as resource:
            entered = time.perf_counter()
            try:
                yield resource
            finally:
                body_finished = time.perf_counter()
    except BaseException as exc:
        error = type(exc).__name__
        raise

    finally:
        finished = time.perf_counter()
        total_ms = (finished - started) * 1000
        if (total_ms >= 100 and finished - _db_timing_last.get(label, 0) >= 1):
            _db_timing_last[label] = finished

            record = {
                "instance": INSTANCE,
                "stage": label,
                "entered": entered is not None,
                "enter_ms": round(((entered if entered is not None else finished) - started) * 1000, 2),
                "body_ms": (
                    round((body_finished - entered) * 1000, 2)
                    if entered is not None and body_finished is not None
                    else None
                ),
                "exit_ms": (
                    round((finished - body_finished) * 1000, 2)
                    if body_finished is not None
                    else None
                ),
                "total_ms": round(total_ms, 2),
                "error": error,
            }
            log.warning("DB_TIMING %s", json.dumps(record))
class NotificationIn(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    user_id: str = Field(min_length=1, max_length=64, pattern=r"\S")
    channel: Literal["email", "sms", "push"]
    message: str = Field(min_length=1, max_length=4000, pattern=r"\S")


async def refresh_admission(app):
    async with app.state.pool.acquire(timeout=3) as conn:
        count = await conn.fetchval(
            """
            SELECT count(*)
            FROM (
                SELECT id
                FROM notifications
                WHERE status = 'queued'
                LIMIT $1
            ) AS pending
            """, LIMIT)
    app.state.accepting = count < LIMIT
    app.state.sampled_at = time.monotonic()


async def watch_admission(app):
    while True:
        await asyncio.sleep(1)
        try:
            await refresh_admission(app)
        except Exception:
            app.state.accepting = False
            log.exception("Admission check failed")


@asynccontextmanager
async def lifespan(app):
    app.state.pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=2,
                                               max_size=int(os.getenv("DB_POOL_SIZE", "20")), command_timeout=10)

    task = None
    try:
        await refresh_admission(app)
        task = asyncio.create_task(watch_admission(app))
        yield
    finally:
        if task:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        await app.state.pool.close()


app = FastAPI(title="Notification Service", version="0.1.0", lifespan=lifespan)


@app.middleware("http")
async def instance_header(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-API-Instance"] = INSTANCE
    return response


async def database_error(request, exc):
    log.error("Database operation failed: %s; method=%s; path=%s", type(exc).__name__, request.method,
              request.url.path, exc_info=(type(exc), exc, exc.__traceback__))
    return JSONResponse(status_code=503, content={"detail": "Database unavailable"}, headers={"Retry-After": "2"})


for error_type in (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError):
    app.add_exception_handler(error_type, database_error)


@app.get("/health")
async def health():
    async with app.state.pool.acquire(timeout=3) as conn:
        await conn.execute("SELECT 1 FROM notifications LIMIT 1")
    return {"status": "ok", "instance": INSTANCE}


def accepted(row, digest, replayed, response):
    if row["request_hash"] != digest:
        raise HTTPException(409, "Idempotency-Key already used for another payload")

    response.headers["Location"] = (f"/notifications/{row['id']}")
    return {
        "id": str(row["id"]),
        "status": row["status"],
        "replayed": replayed}


@app.post("/notifications", status_code=202)
async def create_notification(body: NotificationIn, response: Response, idempotency_key: Annotated[str, Header(
    alias="Idempotency-Key", min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$")]):

    values = body.model_dump()
    canonical = json.dumps(values, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode()).hexdigest()

    async with timed_db_context("pool", app.state.pool.acquire(timeout=3)) as conn:
        blocked = (not app.state.accepting or time.monotonic() - app.state.sampled_at > 5)
        if blocked:
            row = await conn.fetchrow(
                """
                SELECT id, status, request_hash
                FROM notifications
                WHERE idempotency_key = $1
                """, idempotency_key)
            if row:
                return accepted(row, digest, True, response)

            raise HTTPException(503, "Admission temporarily paused", headers={"Retry-After": "2"})

        async with timed_db_context("transaction", conn.transaction(isolation="read_committed")):
            row = await conn.fetchrow(
                """
                INSERT INTO notifications (id, idempotency_key, request_hash, user_id, channel, message)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, status, request_hash, created_at
                """,
                uuid4(), idempotency_key, digest, body.user_id, body.channel, body.message)

            replayed = row is None
            if replayed:
                row = await conn.fetchrow(
                    """
                    SELECT id, status, request_hash
                    FROM notifications
                    WHERE idempotency_key = $1
                    """, idempotency_key)

            else:
                event_id = uuid4()
                event = {
                    "schema_version": 1,
                    "event_type": "notification.requested",
                    "event_id": str(event_id),
                    "notification_id": str(row["id"]),
                    "created_at": row["created_at"].isoformat(),
                    "attempt_no": 1,
                    **values,
                }
                await conn.execute(
                    """
                    INSERT INTO outbox (event_id, notification_id, channel, payload)
                    VALUES ($1, $2, $3, $4::jsonb)
                    """,
                    event_id, row["id"], body.channel, json.dumps(event, ensure_ascii=False))

            result = accepted(row, digest, replayed, response)
        return result


@app.get("/notifications/{notification_id}")
async def get_notification(notification_id: UUID):
    async with app.state.pool.acquire(timeout=3) as conn:
        row = await conn.fetchrow(
            """
            SELECT id, user_id, channel, message, status, attempts, last_error, created_at, updated_at, completed_at
            FROM notifications
            WHERE id = $1
            """, notification_id)
    if not row:
        raise HTTPException(404, "Notification not found")

    return dict(row)