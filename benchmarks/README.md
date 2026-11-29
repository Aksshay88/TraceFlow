# Demo benchmark

Start the Compose stack and run from the repository root.

```sh
python3 benchmarks/scripts/demo.py --scenario payment-timeout --count 10 --workers 1
python3 benchmarks/scripts/demo.py --scenario success --count 10 --workers 2
```

Set `--gateway` and `--api` for custom host ports. The runner waits for the expected trace graph and archived logs before timing an incident request. Results contain nearest-rank p50/p95/p99 latency, workload settings, and observed span counts. It creates demo orders and incident reports in the target stack.

Use `sh benchmarks/scripts/matrix.sh OUTPUT_DIRECTORY` for a duration-based comparison. By default each scenario runs for 60 seconds with one worker and then four workers. The runner drains the in-flight orders before computing throughput. Set `BENCH_SECONDS`, `DEMO_URL`, and `QUERY_URL` to customize the duration and target stack. Each completed sample writes a real order and investigation.

Alongside the load, run `python3 benchmarks/scripts/resources.py` from the root to sample per-container CPU and memory, consumer group lag, and the change in registered Parquet records over the sample period.
