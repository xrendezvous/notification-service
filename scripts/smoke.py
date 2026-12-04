import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = os.getenv("BASE_URL", "http://127.0.0.1:8080")


def request(path, body=None, key=None):
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key

    data = (None
            if body is None else json.dumps(body).encode())
    req = Request(BASE + path, data=data, headers=headers)

    try:
        response = urlopen(req, timeout=20)
    except HTTPError as exc:
        response = exc
    with response:
        return (response.status, json.load(response), response.headers.get("X-API-Instance"))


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

    result = {
        "idempotency_key": key,
        "notification_id": notification_id,
        "responses": replies,
        "notification": notification,
    }

    folder = (Path(__file__).resolve().parents[1] / "results")
    folder.mkdir(exist_ok=True)
    (folder / "smoke.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print("PASS: concurrent idempotency, conflict, validation, GET, 404")
    print("API instances:", sorted({r[2] for r in replies}))
    print("Notification ID:", notification_id)


if __name__ == "__main__":
    main()