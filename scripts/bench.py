import argparse
import csv
import json
import os
import statistics
import subprocess
import threading
import time
import re
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
HEALTH_URL = "http://127.0.0.1:18080/health"
METRICS = ("accepted_rps", "p50_ms", "p95_ms", "p99_ms", "error_rate", "dropped_iterations",
           "backlog_after_load", "drain_seconds", "drain_rate_per_s", "e2e_rps",
           "e2e_p50_ms", "e2e_p95_ms", "e2e_p99_ms")


def run(command, env=None, log=None, allowed=(0,)):
    result = subprocess.run(command, cwd=ROOT, env=env, text=True, encoding="utf-8", errors="replace",
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    if log:
        log.write_text(result.stdout, encoding="utf-8")
    if result.returncode not in allowed:
        raise RuntimeError(f"Command failed ({result.returncode}): "
            f"{command}\n{result.stdout[-4000:]}")
    return result


def sample_stats(ids, env, destination, stop):
    with destination.open("w", encoding="utf-8") as stream:
        while not stop.is_set():
            sample = run(
                ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids], env, allowed=tuple(range(256)))
            record = {
                "time": datetime.now(timezone.utc).isoformat(),
                "exit_code": sample.returncode,
                "output": sample.stdout,
            }
            stream.write(json.dumps(record) + "\n")
            stream.flush()
            stop.wait(1)


@contextmanager
def monitor(dc, env, destination):
    ids = run(dc + ["ps", "-q"], env).stdout.split()
    stop = threading.Event()
    thread = threading.Thread(target=sample_stats, args=(ids, env, destination, stop), daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()


def int_list(text):
    values = [int(x) for x in text.split(",") if x.strip()]
    if not values or min(values) < 0:
        raise argparse.ArgumentTypeError("expected comma-separated non-negative integers")
    return values


def psql_json(dc, env, sql):
    sql = " ".join(sql.split())
    result = run(dc + ["exec", "-T", "postgres", "psql", "-U", "notify", "-d", "notifications",
                       "-qAt", "-c", sql], env)
    return json.loads(result.stdout.strip().splitlines()[-1])


def pending(dc, env):
    return psql_json(dc, env, """
        SELECT json_build_object(
            'queued', (SELECT count(*) FROM notifications WHERE status = 'queued'),
            'outbox_pending', (SELECT count(*) FROM outbox WHERE published_at IS NULL))""")


def queue_stats(dc, env):
    result = run(dc + ["exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues", "name", "messages_ready",
                       "messages_unacknowledged", "consumers", "--formatter", "json"], env)
    output = result.stdout.strip()
    start = output.find("[")
    if start < 0:
        raise RuntimeError("RabbitMQ did not return queue JSON: " + output[-1000:])

    rows, _ = json.JSONDecoder().raw_decode(output[start:])
    rows = [row for row in rows if row["name"] in {"notifications.email", "notifications.sms", "notifications.push"}]
    if len(rows) != 3:
        raise RuntimeError(f"Expected 3 notification queues, got {rows}")

    return rows


def wait_consumers(dc, env, expected, timeout=90):
    deadline = time.monotonic() + timeout
    last = "not checked"
    while time.monotonic() < deadline:
        try:
            rows = queue_stats(dc, env)
            total = sum(q.get("consumers", 0) for q in rows)
            last = f"consumers={total}"
            if total == expected:
                return

        except (RuntimeError, ValueError) as exc:
            last = str(exc)
        time.sleep(2)
    raise RuntimeError(f"Expected {expected} RabbitMQ consumers; last observation: {last}")


def wait_drain(dc, env, timeout, destination, started):
    series = []
    while True:
        state = pending(dc, env)
        queues = queue_stats(dc, env)
        state["messages_ready"] = sum(q["messages_ready"] for q in queues)
        state["messages_unacknowledged"] = sum(q["messages_unacknowledged"] for q in queues)

        elapsed = time.monotonic() - started
        series.append({"t": round(elapsed, 2), **state})
        destination.write_text(json.dumps(series, indent=2), encoding="utf-8")

        drained = all(state[key] == 0 for key in ("queued", "outbox_pending", "messages_ready",
                                                  "messages_unacknowledged"))
        print(f"  draining: {state}", flush=True)
        if drained or elapsed >= timeout:
            return drained, state
        time.sleep(2)


def reconcile_sql(prefix, max_attempts):
    return f"""
        WITH n AS (
            SELECT status, attempts, last_error, created_at, completed_at,
                   extract(epoch FROM completed_at - created_at) * 1000 AS ms
            FROM notifications
            WHERE starts_with(idempotency_key, '{prefix}'))
        SELECT json_build_object(
            'db_rows', count(*),
            'db_sent', count(*) FILTER (WHERE status = 'sent'),
            'db_failed', count(*) FILTER (WHERE status = 'failed'),
            'db_queued', count(*) FILTER (WHERE status = 'queued'),
            'db_retried', count(*) FILTER (WHERE attempts > 1),
            'db_bad_state', count(*) FILTER (WHERE
                (status = 'sent' AND (attempts < 1 OR attempts > {max_attempts} OR last_error IS NOT NULL))
                OR (status = 'failed' AND (attempts <> {max_attempts} OR last_error IS NULL))),
            'e2e_p50_ms', round((percentile_cont(0.50) WITHIN GROUP (ORDER BY ms))::numeric, 1),
            'e2e_p95_ms', round((percentile_cont(0.95) WITHIN GROUP (ORDER BY ms))::numeric, 1),
            'e2e_p99_ms', round((percentile_cont(0.99) WITHIN GROUP (ORDER BY ms))::numeric, 1),
            'e2e_max_ms', round(max(ms)::numeric, 1),
            'e2e_span_s', round(extract(epoch FROM max(completed_at) - min(created_at))::numeric, 1))
        FROM n"""


def load_phase(args, folder, env, dc, session, label, phase, seconds, api):
    test_id = f"{session}-{label}-{phase}"
    command = dc + ["run", "--rm", "--no-deps", "-T"]
    parameters = {
        "RATE": args.rate,
        "SECONDS": seconds,
        "VUS": args.vus,
        "TEST_ID": test_id,
        "VERIFY_IDS": int(args.verify_ids and phase == "measure"),
        "RESULT_NAME": f"{session}/{label}-{phase}",
        "API_REPLICAS": api,
        "WARMUP": int(phase == "warmup")}
    for key, value in parameters.items():
        command += ["-e", f"{key}={value}"]

    print(f"{label}: {phase}, {args.rate} RPS, {seconds}s", flush=True)
    with monitor(dc, env, folder / f"{label}-{phase}-resources.jsonl"):
        result = run(command + ["k6"], env, folder / f"{label}-{phase}.log", allowed=(0, 99))
    return test_id, result


def verify_api_balance(dc, env, folder, label, expected):
    if expected == 1:
        return

    run(dc + ["ps", "api"], env, folder / f"{label}-api-instances.txt")
    for attempt in range(2):
        instances = set()

        for _ in range(80):
            with urlopen(HEALTH_URL, timeout=10) as response:
                instances.add(json.load(response)["instance"])

            if len(instances) >= expected:
                print(f"  PASS: Nginx reached {len(instances)}/{expected} API instances", flush=True)
                return

            time.sleep(0.2)

        if attempt == 0:
            print(f"  Only {len(instances)}/{expected} API instances reached. "
                "Reloading Nginx...", flush=True)
            run(dc + ["exec", "-T", "nginx", "nginx", "-s", "reload"], env, folder / f"{label}-nginx-reload.log")
            time.sleep(3)

    run(dc + ["exec", "-T", "nginx", "getent", "hosts", "api"], env, folder / f"{label}-api-dns.txt",
        allowed=tuple(range(256)))

    raise RuntimeError(f"Nginx reached only {len(instances)}/{expected} API instances. "
        f"Check {label}-api-instances.txt and {label}-api-dns.txt")



def run_config(args, folder, env, session, repeat, api, workers, max_attempts, records):
    label = f"r{repeat + 1}-api{api}-w{workers}"
    dc = ["docker", "compose", "-p", f"notifybench-{session}-{label}"]
    worker_channels = [c for c in env.get("WORKER_CHANNELS", "email,sms,push").split(",") if c.strip()]
    consumers = workers * len(worker_channels)

    print(f"{label}: starting fresh isolated test environment", flush=True)
    try:
        run(dc + ["up", "-d", "--wait", "--wait-timeout", "180",
                  "--scale", f"api={api}",
                  "--scale", f"worker={0 if args.workers_after_load else workers}",
                  "--scale", f"publisher={args.publishers}",
                  "nginx", "publisher", "worker"], env, folder / f"{label}-startup.log")
        run(dc + ["images"], env, folder / f"{label}-images.txt")

        if not (folder / "python-packages.txt").exists():
            run(dc + ["exec", "-T", "api", "pip", "freeze"], env, folder / "python-packages.txt")
        if workers and not args.workers_after_load:
            wait_consumers(dc, env, consumers)

        load_phase(args, folder, env, dc, session, label, "warmup", args.warmup, api)
        verify_api_balance(dc, env, folder, label, api)

        test_id, result = load_phase(args, folder, env, dc, session, label, "measure", args.seconds, api)
        row = json.loads((folder / f"{label}-measure.json").read_text(encoding="utf-8"))["result"]
        row.update({f"status_{code}": count for code, count in row.pop("statuses").items()})
        row.update(repeat=repeat + 1, api_replicas=api, workers=workers, publishers=args.publishers,
                   k6_exit_code=result.returncode)

        row["target_met"] = (result.returncode == 0 and row["p95_ms"] is not None
            and row["p95_ms"] <= 100 and row["error_rate"] <= 0.01 and row["dropped_iterations"] == 0
            and row["requests"] >= args.rate * args.seconds - 1)
        row["load_profile_met"] = row["target_met"]
        row["target_met"] = bool(row["load_profile_met"] and row["accepted_rps"] >= args.rate)
        row["backlog_after_load"] = pending(dc, env)["queued"]
        records.append(row)

        if workers:
            started = time.monotonic()
            initial = pending(dc, env)["queued"]
            row["backlog_at_drain_start"] = initial

            if args.workers_after_load:
                run(dc + ["up", "-d", "--wait", "--wait-timeout", "180", "--no-deps", "--scale", f"worker={workers}",
                          "worker"], env, folder / f"{label}-workers-start.log")
                wait_consumers(dc, env, consumers)

            with monitor(dc, env, folder / f"{label}-drain-resources.jsonl"):
                drained, state = wait_drain(dc, env, args.drain_timeout, folder / f"{label}-drain.json", started)

            seconds = time.monotonic() - started
            completed = max(0, initial - state["queued"])
            db = psql_json(dc, env, reconcile_sql(test_id + "-", max_attempts))

            row.update(db)
            row.update(drained=drained, drain_seconds=round(seconds, 2), drain_completed=completed,
                       drain_rate_per_s=(round(completed / seconds, 2) if seconds else None),
                       outbox_pending_after_drain=state["outbox_pending"],
                       count_shortfall=max(0, row["accepted"] - db["db_rows"]),
                       e2e_rps=(round((db["db_sent"] + db["db_failed"]) / db["e2e_span_s"], 1)
                                if drained and db["e2e_span_s"] else None))

            row["e2e_counts_ok"] = bool(drained and row["count_shortfall"] == 0 and db["db_queued"] == 0
                                        and db["db_bad_state"] == 0 and db["db_sent"] + db["db_failed"] == db["db_rows"])
            row["e2e_ok"] = None

        if args.verify_ids:
            confirmed = re.findall(r"ACK ([A-Za-z0-9._:-]+) ([0-9a-f-]{36})", result.stdout)
            actual = psql_json(dc, env, f"""
                SELECT COALESCE(json_agg(json_build_object('key', idempotency_key, 'id', id::text)), '[]'::json)
                FROM notifications
                WHERE starts_with(idempotency_key, '{test_id}-')
            """)

            actual_pairs = {(item["key"], item["id"]) for item in actual}
            missing = [pair for pair in confirmed
                       if pair not in actual_pairs]

            row["journal_complete"] = (len(confirmed) == row["accepted"])
            row["confirmed_missing"] = len(missing)
            row["ids_ok"] = bool(confirmed and row["journal_complete"] and not missing
                                 and len(set(confirmed)) == len(confirmed) and len({nid for _, nid in confirmed}) == len(confirmed))

            (folder / f"{label}-ids.json").write_text(json.dumps({"confirmed": confirmed, "database": actual,
                                                                  "missing": missing,}, indent=2), encoding="utf-8")
            if workers:
                row["e2e_ok"] = (row["e2e_counts_ok"] and row["ids_ok"])

        sql = ("SELECT status, count(*) "
            "FROM notifications GROUP BY status; "
            "SELECT count(*) FILTER "
            "(WHERE published_at IS NULL) AS pending, count(*) FILTER "
            "(WHERE published_at IS NOT NULL) AS published "
            "FROM outbox;")
        run(dc + ["exec", "-T", "postgres", "psql", "-U", "notify", "-d", "notifications", "-c", sql],
            env, folder / f"{label}-database.txt")
        run(dc + ["exec", "-T", "rabbitmq", "rabbitmqctl", "list_queues", "name", "messages_ready",
                "messages_unacknowledged", "consumers"], env, folder / f"{label}-queues.txt")

    finally:
        save_runs(folder, records)
        try:
            run(dc + ["logs", "--no-color", "--tail", "200"], env, folder / f"{label}-services.log",
                allowed=tuple(range(256)))
        finally:
            run(dc + ["down", "-v", "--remove-orphans"], env, folder / f"{label}-cleanup.log", allowed=tuple(range(256)))


def save_runs(folder, records):
    if not records:
        return
    fields = list(dict.fromkeys(key for row in records for key in row))
    with (folder / "runs.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--rate", type=int, default=500)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--warmup", type=int, default=20)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--vus", type=int, default=200)
    parser.add_argument("--api", type=int_list, default=[1, 2, 3], help="кількість API, напр. 1,2,3")
    parser.add_argument("--workers", type=int_list, default=[5],
                        help="кількість воркерів, напр. 1,5; 0 = лише прийом API без воркерів")
    parser.add_argument("--publishers", type=int, default=1)
    parser.add_argument("--workers-after-load", action="store_true",
                        help="запускати воркери після навантаження (чисте дренування черги)")
    parser.add_argument("--drain-timeout", type=int, default=600)
    parser.add_argument("--max-queued", type=int, help="ліміт queued для API (за замовчуванням з запасом)")
    parser.add_argument("--queue-max-length", type=int, help="x-max-length черг RabbitMQ")
    parser.add_argument("--verify-ids", action="store_true", help="Log accepted IDs and compare them with PostgreSQL")

    args = parser.parse_args()
    for name in ("rate", "seconds", "warmup", "repeats", "vus", "publishers", "drain_timeout"):
        if getattr(args, name) < 1:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    if 0 in args.api:
        parser.error("--api values must be positive")

    session = (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S").lower() + "-" + uuid4().hex[:6])
    folder = ROOT / "results" / session
    folder.mkdir(parents=True)

    env = os.environ.copy()
    env.update(HTTP_PORT="18080", MGMT_PORT="25672")
    capacity = args.max_queued or max(100000, args.rate * (args.seconds + args.warmup) * 2)
    env.update(MAX_QUEUED=str(capacity), QUEUE_MAX_LENGTH=str(args.queue_max_length or capacity))
    max_attempts = int(env.get("MAX_ATTEMPTS", "4"))

    (folder / "parameters.json").write_text(json.dumps(
        {**vars(args), "max_queued": capacity, "queue_max_length": int(env["QUEUE_MAX_LENGTH"]),
         "max_attempts": max_attempts}, indent=2), encoding="utf-8")

    metadata_commands = {
        "docker-version": ["docker", "version"],
        "compose-version": ["docker", "compose", "version"],
        "docker-resources": ["docker", "info", "--format", "CPUs={{.NCPU}} RAM_bytes={{.MemTotal}}"],
    }
    for name, command in metadata_commands.items():
        run(command, log=folder / f"{name}.txt")
    run(["docker", "compose", "config"], env, log=folder / "compose-config.yml")  # усі підставлені змінні

    print("Building application image...", flush=True)
    run(["docker", "compose", "build", "api"], log=folder / "build.log")

    configs = [(a, w) for a in args.api for w in args.workers]
    records = []
    try:
        for repeat in range(args.repeats):
            shift = repeat % len(configs)
            for api, workers in configs[shift:] + configs[:shift]:
                run_config(args, folder, env, session, repeat, api, workers, max_attempts, records)
                save_runs(folder, records)
    finally:
        save_runs(folder, records)

    summary = []
    for api, workers in configs:
        group = [r for r in records if r["api_replicas"] == api and r["workers"] == workers]
        if not group:
            continue
        item = {
            "api_replicas": api,
            "workers": workers,
            "runs": len(group),
            "all_runs_met_target": all(r["target_met"] for r in group)}
        if workers:
            item["all_e2e_counts_ok"] = all(r.get("e2e_counts_ok") for r in group)
            item["all_e2e_ok"] = (all(r.get("e2e_ok") for r in group) if args.verify_ids else None)

        for metric in METRICS:
            values = [r[metric] for r in group if r.get(metric) is not None]
            item["median_" + metric] = (statistics.median(values) if values else None)

        summary.append(item)

    (folder / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    print("Results:", folder)


if __name__ == "__main__":
    main()