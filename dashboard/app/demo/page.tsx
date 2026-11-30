import { ContinueLink, RecordingDate, ms, rate, recording } from "./record";

export const metadata = { title: "Checkout release regression · TraceFlow demo" };

export default function Demo() {
  const { service, endpoint, baseline, candidate } = recording;
  const releases = [baseline, candidate];
  const maxLatency = Math.max(...releases.map(r => r.p95_ms));
  const delta = rate(candidate) - rate(baseline);
  return <>
    <RecordingDate/>
    <h1>Checkout release regression</h1>
    <p className="demo-intro">Two gateway instances handled checkout requests. The candidate received an injected payment timeout. Follow the failed request from its release metrics to the investigation evidence.</p>
    <section className="demo-latency" aria-labelledby="latency-heading">
      <div className="demo-section-heading">
        <h2 id="latency-heading">p95 latency</h2>
        <span>{service} · <code>{endpoint}</code></span>
      </div>
      <div className="demo-bars">{releases.map((r, index) => <div className="demo-bar-row" key={r.version}>
        <div><span>{index === 0 ? "Baseline" : "Candidate"}</span><strong>{r.version}</strong></div>
        <div className="demo-bar-track" aria-hidden="true"><i style={{width: maxLatency ? (r.p95_ms / maxLatency * 100) + "%" : "0%"}}/></div>
        <b>{ms(r.p95_ms)}</b>
      </div>)}</div>
    </section>
    <section aria-labelledby="outcomes-heading">
      <h2 id="outcomes-heading">Request outcomes</h2>
      <div className="table-scroll"><table><thead><tr><th>Version</th><th>Requests</th><th>Failed</th><th>Error rate</th></tr></thead>
        <tbody>{releases.map(r => <tr key={r.version}><th scope="row">{r.version}</th><td>{r.requests}</td><td>{r.errors}</td><td>{rate(r).toFixed(2)}%</td></tr>)}</tbody>
      </table></div>
      <p className="demo-note">The error rate changed by {delta >= 0 ? "+" : ""}{delta.toFixed(2)} percentage points in this small sample. Both instances ran the same demo build.</p>
      <ContinueLink href="/demo/trace">Open failed trace</ContinueLink>
    </section>
  </>;
}
