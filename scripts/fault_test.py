import json
import os
import subprocess
import time
import threading
from http.client import HTTPException
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
SESSION = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '-' + uuid4().hex[:6]
PROJECT = 'notifyfault-' + uuid4().hex[:8]
OUT = ROOT / 'results' / ('fault-' + SESSION)
OUT.mkdir(parents=True, exist_ok=True)
BASE = 'http://127.0.0.1:18081'
PREFIX = 'fault-' + SESSION + '-'
ENV = os.environ.copy()
ENV.update(
    HTTP_PORT='18081', MGMT_PORT='25673',
    EMAIL_LATENCY_MS='6000', EMAIL_FAIL_RATE='0',
    SMS_FAIL_RATE='0', PUSH_FAIL_RATE='0',
    LEASE_SECONDS='20', WORKER_PREFETCH='4',
    MAX_QUEUED='10000', QUEUE_MAX_LENGTH='10000',
)
DC = ['docker', 'compose', '-p', PROJECT]
report = {'session': SESSION, 'project': PROJECT, 'events': [], 'pass': False}

HTTP_LOG_LOCK = threading.Lock()
ENV.update(WORKER_CHANNELS="email,sms,push", WORKER_CONCURRENCY="4", MAX_ATTEMPTS="4", LOG_DELIVERIES="1")
def save():
    (OUT / 'fault-result.json').write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')


def event(name, **details):
    record = {'time': datetime.now(timezone.utc).isoformat(), 'event': name, **details}
    report['events'].append(record)
    save()
    print(name, details if details else '', flush=True)


def run(*args, check=True):
    proc = subprocess.run(args, cwd=ROOT, env=ENV, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True,
                          encoding='utf-8', errors='replace')
    with (OUT / 'commands.log').open('a', encoding='utf-8') as log:
        log.write(f"\n$ {' '.join(args)}\n{proc.stdout}\n")
    if check and proc.returncode:
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(args)}\n{proc.stdout[-2500:]}")
    return proc.stdout.strip()


def compose(*args, check=True):
    return run(*(DC + list(args)), check=check)


def http(path, body=None, key=None):
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key

    payload = (json.dumps(body).encode("utf-8") if body is not None else None)
    req = Request(BASE + path, headers=headers, data=payload)
    started = time.monotonic()

    try:
        try:
            response = urlopen(req, timeout=10)
        except HTTPError as exc:
            response = exc
        with response:
            status = response.status
            raw = response.read().decode("utf-8", errors="replace")

        try:
            data = json.loads(raw)
            if not isinstance(data, dict):
                data = {"unexpected_json": data}
        except ValueError:
            data = {"non_json_body": raw[:2000]}

    except (OSError, HTTPException) as exc:
        status = 0
        data = {"transport_error": repr(exc)}

    record = {
        "time": datetime.now(timezone.utc).isoformat(),
        "path": path,
        "key": key,
        "status": status,
        "elapsed_s": round(time.monotonic() - started, 3),
        "response": data,
    }
    with HTTP_LOG_LOCK:
        with (OUT / "http-attempts.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False) + "\n")

    return status, data


def submit(i):
    key = PREFIX + str(i)
    body = {"user_id": f"fault-user-{i}", "channel": "email", "message": f"Crash test {i}"}
    deadline = time.monotonic() + 40
    attempts = 0
    last = None

    while time.monotonic() < deadline:
        attempts += 1
        status, result = http("/notifications", body, key)
        last = (status, result)

        if (status == 202 and isinstance(result.get("id"), str) and type(result.get("replayed")) is bool):
            record = {
                "key": key,
                "id": result["id"],
                "attempts": attempts,
                "replayed": result["replayed"],
            }
            with HTTP_LOG_LOCK:
                with (OUT / "accepted.jsonl").open("a", encoding="utf-8") as stream:
                    stream.write(json.dumps(record) + "\n")
            return key, result["id"], body

        if status not in (0, 429, 502, 503, 504):
            raise RuntimeError(f"POST {key}: {status} {result}")
        time.sleep(min(2.0, 0.25 * attempts))

    raise RuntimeError(f"POST {key} did not recover: {last}")


def healthy(timeout=40):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            status, data = http('/health')
            if status == 200 and data['status'] == 'ok':
                return
        except (OSError, ValueError, KeyError):
            pass
        time.sleep(1)
    raise RuntimeError('Nginx/API did not become healthy')


def ids(service):
    return compose('ps', '-q', service).split()


def running(container_id):
    return run('docker', 'inspect', '-f', '{{.State.Running}}', container_id) == 'true'


def sql_json(query):
    output = compose('exec', '-T', 'postgres', 'psql', '-U', 'notify', '-d',
                     'notifications', '-qAt', '-c', ' '.join(query.split()))
    return json.loads(output.splitlines()[-1])

def db_stats():
    return sql_json(f"""
        SELECT json_build_object(
            'ids', COALESCE(json_agg(id::text), '[]'::json),
            'total', count(*),
            'queued', count(*) FILTER (WHERE status = 'queued'),
            'sent', count(*) FILTER (WHERE status = 'sent'),
            'failed', count(*) FILTER (WHERE status = 'failed'),
            'active', count(*) FILTER (WHERE processing_until > now()),
            'outbox_pending', (SELECT count(*) FROM outbox WHERE published_at IS NULL)
        ) FROM notifications WHERE idempotency_key LIKE '{PREFIX}%'
    """)


def create_batch(start, count):
    with ThreadPoolExecutor(max_workers=12) as executor:
        return list(executor.map(submit, range(start, start + count)))


def wait_active(worker_name, timeout=30):
    deadline = time.monotonic() + timeout
    worker_sql = worker_name.replace("'", "''")

    while time.monotonic() < deadline:
        owned = sql_json(f"""
            SELECT COALESCE(json_agg(id::text), '[]'::json)
            FROM notifications
            WHERE starts_with(idempotency_key, '{PREFIX}')
              AND status = 'queued'
              AND processing_worker = '{worker_sql}'
              AND processing_until > clock_timestamp()
        """)

        if owned:
            state = db_stats()
            state["victim_ids"] = owned
            return state
        time.sleep(0.5)
    raise RuntimeError(f"Worker {worker_name} did not acquire a notification")


def broker_empty():
    output = compose("exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues", "name", "messages_ready",
                     "messages_unacknowledged", "--formatter", "json")
    start = output.find("[")
    if start < 0:
        raise RuntimeError("No queue JSON: " + output[-1000:])

    rows, _ = json.JSONDecoder().raw_decode(output[start:])
    rows = [row for row in rows if row["name"] in {"notifications.email", "notifications.sms", "notifications.push"}]

    return len(rows) == 3 and all(row["messages_ready"] == 0 and row["messages_unacknowledged"] == 0 for row in rows)

def wait_drained(expected_ids, timeout=180):
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = db_stats()
        if (set(last["ids"]) == expected_ids and last["sent"] == len(expected_ids) and last["failed"] == 0
                and last["queued"] == 0 and last["active"] == 0 and last["outbox_pending"] == 0 and broker_empty()):
            return last

        time.sleep(2)
    raise RuntimeError('Messages not fully recovered; last state: ' + json.dumps(last))


def main():
    print('Results:', OUT, flush=True)
    event('starting', base=BASE, api=2, workers=2)
    try:
        compose('up', '-d', '--build', '--wait', '--wait-timeout', '180',
                '--scale', 'api=2', '--scale', 'worker=2',
                'nginx', 'publisher', 'worker')
        healthy()
        api = ids('api')
        workers = ids('worker')
        if len(api) != 2 or len(workers) != 2:
            raise RuntimeError(f'Expected 2 API and 2 workers; got {len(api)}, {len(workers)}')
        event('ready', api=api, workers=workers)

        created = create_batch(0, 10)
        event('before_api_crash', accepted=len(created))
        run('docker', 'stop', '-t', '0', api[0])  # hard stop, keeps instance down
        if running(api[0]) or not running(api[1]):
            raise RuntimeError('API instance failure was not isolated')
        healthy()
        after_api = create_batch(10, 10)
        created.extend(after_api)
        event('api_crash_pass', stopped=api[0], accepted_after_crash=len(after_api))

        created.extend(create_batch(20, 24))
        victim_name = run("docker", "inspect", "-f", "{{.Config.Hostname}}", workers[0])
        state = wait_active(victim_name)
        event("worker_active_before_crash", worker=victim_name, notification_ids=state["victim_ids"],
              active=state["active"], queued=state["queued"])

        run('docker', 'stop', '-t', '0', workers[0])
        if running(workers[0]) or not running(workers[1]):
            raise RuntimeError('Worker instance failure was not isolated')
        event('worker_killed', stopped=workers[0])

        key, nid, payload = created[0]
        code, replay = http('/notifications', payload, key)
        if code != 202 or not replay.get('replayed') or replay.get('id') != nid:
            raise RuntimeError('Idempotency replay failed after API crash')
        event('idempotency_after_crash_pass', notification_id=nid)

        expected = [item[1] for item in created]
        if len(set(expected)) != len(expected):
            raise RuntimeError('Unexpected duplicate notification ids')
        final = wait_drained(set(expected))
        report.update(pass_=True, accepted=len(created), database=final)
        report['pass'] = True
        report.pop('pass_', None)
        event('PASS', accepted=len(created), sent=final['sent'], lost=0,
              failed=final['failed'], queued=final['queued'])
    except Exception as exc:
        report['error'] = str(exc)
        event('FAIL', error=str(exc))
        raise

    finally:
        try:
            (OUT / "services.log").write_text(compose("logs", "--no-color", "--timestamps", check=False),
                                              encoding="utf-8")
            (OUT / "queues.txt").write_text(compose("exec", "-T", "rabbitmq", "rabbitmqctl", "list_queues", "name",
                                                    "messages_ready", "messages_unacknowledged", "consumers",
                                                    check=False), encoding="utf-8")
        finally:
            try:
                compose("down", "-v", "--remove-orphans", check=False)
            finally:
                save()
                print("Report:", OUT / "fault-result.json", flush=True)


if __name__ == '__main__':
    main()