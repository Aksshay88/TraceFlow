#!/usr/bin/env python3
"""Measure local demo requests, trace visibility, log queries, and investigations."""
import argparse
import concurrent.futures
import datetime
import json
import math
import os
import platform
import time
import urllib.error
import urllib.request


def request(url, payload=None, expected=200):
    body = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(url, body, {"Content-Type": "application/json"})
    try:
        response = urllib.request.urlopen(req, timeout=8)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        if response.status != expected:
            raise RuntimeError(f"{url}: expected {expected}, got {response.status}")
        return json.load(response)


def sample(args):
    start = time.monotonic()
    receipt = request(args.gateway + "/orders", {"scenario": args.scenario, "quantity": 1},
                      202 if args.scenario == "success" else 504)
    completed = time.monotonic()
    path = args.api + "/api/v1/traces/" + receipt["trace_id"]
    deadline = completed + 15
    while time.monotonic() < deadline:
        query_start = time.monotonic()
        try:
            detail = request(path)
            trace_query = time.monotonic() - query_start
            graph = detail["graph"]
            ready = not graph["warnings"] and (
                len(graph["links"]) >= 2 if args.scenario == "success"
                else {"demo-gateway", "demo-order", "demo-payment"} <= set(graph["services"])
                and graph["status"] == "ERROR"
            )
            if ready:
                visible = time.monotonic()
                records = request(path + "/logs")["items"]
                log_query = time.monotonic() - visible
                if records:
                    break
        except RuntimeError as error:
            if not str(error).endswith("got 404"):
                raise
        time.sleep(0.1)
    else:
        raise RuntimeError("trace or archived logs did not become available in 15 seconds")

    incident_start = time.monotonic()
    incident = request(args.api + "/api/v1/incidents", {"trace_id": receipt["trace_id"]}, 201)
    if incident["status"] != "complete":
        raise RuntimeError("investigation did not complete")
    return {
        "order_http_ms": 1000 * (completed - start),
        "trace_visibility_ms": 1000 * (visible - start),
        "trace_query_ms": 1000 * trace_query,
        "log_query_ms": 1000 * log_query,
        "incident_ms": 1000 * (time.monotonic() - incident_start),
        "spans": detail["trace"]["span_count"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    workload = parser.add_mutually_exclusive_group()
    workload.add_argument("--count", type=int)
    workload.add_argument("--seconds", type=int, help="keep each worker busy for this duration, then drain pending requests")
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--scenario", choices=["success", "payment-timeout"], default="payment-timeout")
    parser.add_argument("--gateway", default="http://127.0.0.1:8090")
    parser.add_argument("--api", default="http://127.0.0.1:8080")
    args = parser.parse_args()
    if not 1 <= args.workers <= 16:
        parser.error("workers must be 1–16")
    if args.seconds is None:
        args.count = 10 if args.count is None else args.count
        if not args.workers <= args.count <= 1000:
            parser.error("count must be between workers and 1000")
    elif not 1 <= args.seconds <= 3600:
        parser.error("seconds must be 1–3600")
    start = time.monotonic()

    def run_until_deadline(_):
        samples = []
        while time.monotonic() - start < args.seconds:
            samples.append(sample(args))
        return samples

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        if args.seconds is None:
            runs = list(pool.map(lambda _: sample(args), range(args.count)))
        else:
            runs = [row for batch in pool.map(run_until_deadline, range(args.workers)) for row in batch]
    elapsed = time.monotonic() - start
    metrics = {}
    for key in runs[0]:
        if key == "spans":
            continue
        values = sorted(row[key] for row in runs)
        metrics[key] = {f"p{p}": round(values[math.ceil(p * len(values) / 100) - 1], 2) for p in (50, 95, 99)}
    print(json.dumps({
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform": platform.platform(), "logical_cpus": os.cpu_count(),
        "scenario": args.scenario, "requests": len(runs), "target_seconds": args.seconds,
        "completed_requests_per_s": round(len(runs) / elapsed, 3), "workers": args.workers,
        "elapsed_s": round(elapsed, 3), "completed_traces": len(runs),
        "observed_spans": sum(run["spans"] for run in runs), "latency_ms": metrics,
    }, indent=2))


if __name__ == "__main__":
    main()
