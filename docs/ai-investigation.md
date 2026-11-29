# Incident investigation

Choose a trace in the dashboard and select **Investigate trace**. The API loads its stored spans and archived logs, assigns evidence IDs, and records a bounded bundle with the report. Logs can arrive after the spans, so wait until the trace’s logs appear if the investigation needs them.

The fallback creates observations from recorded failed spans. It separates observed failures from hypotheses and can finish without a root-cause conclusion. The API validates observation and hypothesis references against the stored evidence and checks that timeline entries match the evidence bundle. The dashboard links citations to evidence and source telemetry.

The API completes the investigation within the HTTP request and writes the completed report and evidence together. It uses the existing request deadline and concurrency limit.

To enable optional Ollama generation, set `OLLAMA_BASE_URL` to a URL reachable from the query API and set `OLLAMA_MODEL` to an installed model. With Compose on Docker Desktop, the example URL is `http://host.docker.internal:11434`. The adapter sends generated evidence IDs and fixed candidate explanations. It excludes raw telemetry text and attributes. The model can propose hypotheses with citations, subject to validation. The API keeps the fallback when the adapter times out or returns an invalid response. The adapter is verified against a local HTTP fixture.

Telemetry and model text appear as text in the dashboard. The local API has no user authentication. Keep its listener on loopback in this setup and filter sensitive telemetry at the source.

## Local Ollama verification

To run the supplied container configuration:

```sh
docker compose -f docker-compose.yml -f compose.ollama.yml up -d ollama
docker compose -f docker-compose.yml -f compose.ollama.yml exec ollama ollama pull smollm2:135m
docker compose -f docker-compose.yml -f compose.ollama.yml up -d query-api
```

The adapter offers the model recognized deadline and dependency-unavailable explanations with their source evidence IDs. A constrained JSON selection can choose one ID or return inconclusive. The API constructs the hypothesis from that candidate and verifies its reference before saving. Unsupported model output uses the deterministic fallback. Other failure types still receive the observed-evidence report. The verified model was `smollm2:135m` (270 MB). On the local payment-timeout demo it selected a recorded deadline with a valid citation.
