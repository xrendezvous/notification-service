import json
import os
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = os.getenv("BASE_URL", "http://127.0.0.1:8080")
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "4"))
E2E_COUNT = int(os.getenv("E2E_COUNT", "60"))
E2E_TIMEOUT = float(os.getenv("E2E_TIMEOUT", "90"))
SKIP_E2E = os.getenv("SKIP_E2E") == "1"
EXPECT_FAILED_CHANNEL = os.getenv("EXPECT_FAILED_CHANNEL")
CHANNELS = ("email", "sms", "push")


def request(path, body=None, key=None):
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key

    data = (None if body is None else json.dumps(body).encode())
    req = Request(BASE + path, data=data, headers=headers)

    try:
        response = urlopen(req, timeout=20)
    except HTTPError as exc:
        response = exc
    with response:
        return (response.status, json.load(response), response.headers.get("X-API-Instance"))


def wait_terminal(ids):
    deadline = time.monotonic() + E2E_TIMEOUT
    final, pending = {}, set(ids)
    while pending and time.monotonic() < deadline:
        for nid in sorted(pending):
            status, notification, _ = request("/notifications/" + nid)
            assert status == 200, (status, notification)
            if notification["status"] in ("sent", "failed"):
                final[nid] = notification
                pending.discard(nid)
        if pending:
            time.sleep(0.5)
    return final, pending


def check_final(n):
    assert n["completed_at"], n
    if n["status"] == "sent":
        assert 1 <= n["attempts"] <= MAX_ATTEMPTS and n["last_error"] is None, n
    else:
        assert n["attempts"] == MAX_ATTEMPTS and n["last_error"], n
    if n["channel"] == EXPECT_FAILED_CHANNEL:
        assert n["status"] == "failed", n


def main():
    key = "smoke-" + uuid4().hex
    body = {
        "user_id": "user-1",
        "channel": "email",
        "message": "Test notification",
    }
    with ThreadPoolExecutor(max_workers=20) as executor:
        replies = list(executor.map(lambda _: request("/notifications", body, key), range(20)))

    assert all(r[0] == 202 for r in replies), replies
    ids = {r[1]["id"] for r in replies}
    assert len(ids) == 1, replies
    assert sum(not r[1]["replayed"] for r in replies) == 1, replies

    notification_id = ids.pop()
    assert request("/notifications", {**body, "message": "Different"}, key)[0] == 409
    assert request("/notifications", body)[0] == 422
    assert request("/notifications", {**body, "channel": "fax"}, key + "-bad")[0] == 422
    assert request("/notifications/" + str(uuid4()))[0] == 404

    status, notification, _ = request("/notifications/" + notification_id)
    assert status == 200
    assert notification["message"] == body["message"]
    print("PASS: concurrent idempotency, conflict, validation, GET, 404")

    e2e = None
    if not SKIP_E2E:
        started = time.monotonic()
        keys = [f"e2e-{uuid4().hex}-{i}" for i in range(E2E_COUNT)]

        def create(i):
            payload = {"user_id": f"user-{i}", "channel": CHANNELS[i % 3], "message": f"E2E {i}"}
            code, reply, _ = request("/notifications", payload, keys[i])
            assert code == 202, (code, reply)
            return reply["id"]

        with ThreadPoolExecutor(max_workers=20) as executor:
            created = list(executor.map(create, range(E2E_COUNT)))

        wanted = set(created) | {notification_id}
        assert len(wanted) == E2E_COUNT + 1
        final, pending = wait_terminal(wanted)
        if pending:
            raise SystemExit(f"FAIL: {len(pending)} of {len(wanted)} notifications still queued after "
                             f"{E2E_TIMEOUT:.0f}s (воркер запущено? docker compose up -d --scale worker=2 worker)")
        for n in final.values():
            check_final(n)

        e2e = {
            "count": len(final),
            "elapsed_s": round(time.monotonic() - started, 2),
            "statuses": dict(Counter(n["status"] for n in final.values())),
            "attempts": dict(sorted(Counter(n["attempts"] for n in final.values()).items())),
        }
        print("PASS: end-to-end (API -> outbox -> RabbitMQ -> worker -> PostgreSQL):", e2e)

    result = {
        "idempotency_key": key,
        "notification_id": notification_id,
        "responses": replies,
        "notification": notification,
        "e2e": e2e,
    }

    folder = (Path(__file__).resolve().parents[1] / "results")
    folder.mkdir(exist_ok=True)
    (folder / "smoke.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print("API instances:", sorted({r[2] for r in replies}))
    print("Notification ID:", notification_id)


if __name__ == "__main__":
    main()