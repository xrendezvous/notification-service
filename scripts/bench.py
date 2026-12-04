import argparse
import csv
import json
import os
import statistics
import subprocess
import threading
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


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


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--rate", type=int, default=500)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--warmup", type=int, default=20)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--vus", type=int, default=200)

    args = parser.parse_args()
    if min(vars(args).values()) < 1:
        parser.error("All arguments must be positive")

    session = (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S").lower() + "-" + uuid4().hex[:6])

    folder = ROOT / "results" / session
    folder.mkdir(parents=True)
    (folder / "parameters.json").write_text(json.dumps(vars(args), indent=2), encoding="utf-8")

    metadata_commands = {
        "docker-version": ["docker", "version"],
        "compose-version": ["docker", "compose", "version"],
        "docker-resources": ["docker", "info", "--format", "CPUs={{.NCPU}} RAM_bytes={{.MemTotal}}"],
    }

    for name, command in metadata_commands.items():
        run(command, log=folder / f"{name}.txt")

    print("Building application image...", flush=True)
    run(["docker", "compose", "build", "api"], log=folder / "build.log")
    env = os.environ.copy()
    env.update(HTTP_PORT="18080", MGMT_PORT="25672")

    # No consumers yet: reserve capacity for the finite run.
    capacity = max(100000, args.rate * (args.seconds + args.warmup) * 2)
    env.update(MAX_QUEUED=str(capacity), QUEUE_MAX_LENGTH=str(capacity))

    records = []
    orders = [(1, 2, 3), (3, 2, 1), (2, 1, 3)]

    for repeat in range(args.repeats):
        for replicas in orders[repeat % len(orders)]:
            label = (f"r{repeat + 1}-api{replicas}")
            project = (f"notifybench-{session}-{label}")
            dc = ["docker", "compose", "-p", project]

            print(f"{label}: starting fresh isolated test environment", flush=True)
            try:
                run(dc + ["up", "-d", "--wait", "--wait-timeout", "180", "--scale",
                        f"api={replicas}", "nginx", "publisher"], env, folder / f"{label}-startup.log")
                run(dc + ["images"], env, folder / f"{label}-images.txt")

                if not records:
                    run(dc + ["exec", "-T", "api", "pip", "freeze"], env, folder / "python-packages.txt")

                phases = [("warmup", args.warmup), ("measure", args.seconds)]
                for phase, seconds in phases:
                    print(f"{label}: {phase}, {args.rate} RPS, {seconds}s", flush=True)
                    test_id = (f"{session}-{label}-{phase}")
                    result_name = (f"{session}/{label}-{phase}")

                    command = dc + ["run", "--rm", "--no-deps", "-T"]
                    parameters = {
                        "RATE": args.rate,
                        "SECONDS": seconds,
                        "VUS": args.vus,
                        "TEST_ID": test_id,
                        "RESULT_NAME": result_name,
                        "API_REPLICAS": replicas,
                        "WARMUP": int(phase == "warmup")}

                    for key, value in parameters.items():
                        command += ["-e", f"{key}={value}"]

                    ids = run(dc + ["ps", "-q"], env).stdout.split()
                    stop = threading.Event()
                    monitor = threading.Thread(target=sample_stats,
                        args=(ids, env, folder / (f"{label}-{phase}-resources.jsonl"), stop), daemon=True)
                    monitor.start()

                    try:
                        result = run(command + ["k6"], env, folder / (f"{label}-{phase}.log"), allowed=(0, 99))
                    finally:
                        stop.set()
                        monitor.join()

                    if phase == "warmup":
                        instances = set()
                        for _ in range(30):
                            with urlopen("http://127.0.0.1:18080/health", timeout=10) as response:
                                instances.add(json.load(response)["instance"])
                        if len(instances) != replicas:
                            raise RuntimeError("Nginx reached "
                                f"{len(instances)} API instances, expected {replicas}")

                    else:
                        result_file = folder / (f"{label}-{phase}.json")
                        row = json.loads(result_file.read_text())["result"]
                        row.update(repeat=repeat + 1, k6_exit_code=result.returncode)

                        row["target_met"] = (result.returncode == 0 and row["p95_ms"] is not None
                            and row["p95_ms"] <= 100 and row["error_rate"] <= 0.01 and row["dropped_iterations"] == 0
                            and row["requests"] >= args.rate * args.seconds - 1)
                        records.append(row)

                sql = ("SELECT status, count(*) "
                    "FROM notifications GROUP BY status; "
                    "SELECT count(*) FILTER "
                    "(WHERE published_at IS NULL) AS pending, count(*) FILTER "
                    "(WHERE published_at IS NOT NULL) AS published "
                    "FROM outbox;")

                run(dc + ["exec", "-T", "postgres", "psql", "-U", "notify", "-d", "notifications", "-c", sql],
                    env, folder / f"{label}-database.txt")

                run(dc + ["exec", "-T", "rabbitmq", "rabbitmqctl", "list_queues", "name", "messages_ready",
                        "messages_unacknowledged"], env, folder / f"{label}-queues.txt")

            finally:
                # Remove only this uniquely named test project.
                run(dc + ["logs", "--no-color", "--tail", "200"], env, folder / f"{label}-services.log",
                    allowed=tuple(range(256)))

                run(dc + ["down", "-v", "--remove-orphans"], env, folder / f"{label}-cleanup.log")

                if records:
                    with (folder / "runs.csv").open("w", newline="", encoding="utf-8") as stream:
                        writer = csv.DictWriter(stream, fieldnames=list(records[0]))
                        writer.writeheader()
                        writer.writerows(records)

    summary = []
    for replicas in (1, 2, 3):
        group = [r for r in records if r["api_replicas"] == replicas]
        item = {
            "api_replicas": replicas,
            "runs": len(group),
            "all_runs_met_target": all(r["target_met"] for r in group)}

        for metric in ("accepted_rps", "p50_ms", "p95_ms", "p99_ms", "error_rate", "dropped_iterations"):
            values = [r[metric] for r in group if r[metric] is not None]
            item["median_" + metric] = (statistics.median(values) if values else None)

        summary.append(item)

    (folder / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    print("Results:", folder)


if __name__ == "__main__":
    main()
