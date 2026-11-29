"""Sample local Compose resource use, consumer lag and durable Parquet records."""
import argparse
import datetime
import json
import subprocess
import time


def command(*args):
    return subprocess.check_output(args, text=True, timeout=15)


def snapshot():
    ids = command("docker", "compose", "ps", "-q").split()
    if not ids:
        raise RuntimeError("no running Compose services")
    stats = command("docker", "stats", "--no-stream", "--format", "{{json .}}", *ids)
    resources = {}
    for line in stats.splitlines():
        row = json.loads(line)
        resources[row["Name"]] = {"cpu_percent": float(row["CPUPerc"].rstrip("%")), "memory": row["MemUsage"]}
    groups = command("docker", "compose", "exec", "-T", "kafka",
                     "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka:9092",
                     "--group", "traceflow-trace-processor", "--group", "traceflow-parquet-writer", "--describe")
    lag = {}
    for line in groups.splitlines():
        fields = line.split()
        if len(fields) >= 6 and fields[1] == "traceflow.telemetry.v1" and fields[5].isdigit():
            lag[fields[0]] = lag.get(fields[0], 0) + int(fields[5])
    totals = command("docker", "compose", "exec", "-T", "postgres", "sh", "-ec",
                     '''psql -XAt -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT count(*), coalesce(sum(record_count),0) FROM parquet_files"''')
    files, records = map(int, totals.strip().split("|"))
    return {"utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "resources": resources, "group_lag_records": lag, "registered_files": files,
            "registered_records": records}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=6)
    parser.add_argument("--interval", type=int, default=5)
    args = parser.parse_args()
    if not 2 <= args.samples <= 1000 or not 1 <= args.interval <= 300:
        parser.error("samples must be 2–1000 and interval must be 1–300 seconds")
    rows = []
    for i in range(args.samples):
        if i:
            time.sleep(args.interval)
        rows.append(snapshot())
    duration = (datetime.datetime.fromisoformat(rows[-1]["utc"]) - datetime.datetime.fromisoformat(rows[0]["utc"])).total_seconds()
    print(json.dumps({"samples": rows, "elapsed_s": duration,
                      "parquet_records_per_s": (rows[-1]["registered_records"] - rows[0]["registered_records"]) / duration}, indent=2))
