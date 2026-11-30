import { Waterfall } from "../waterfall";
import { Status } from "../../../components/status";
import { ContinueLink, RecordingDate, ms, recording } from "../record";

export const metadata = { title: "Failed trace · TraceFlow demo" };

export default function RecordedTrace() {
  const { trace } = recording;
  return <>
    <RecordingDate/>
    <h1>Failed trace</h1>
    <p className="demo-intro">{trace.root_operation} · <Status value={trace.status}/> · {ms(trace.duration_ms)}</p>
    <p className="meta">Trace ID <code>{trace.trace_id}</code></p>
    <Waterfall trace={trace}/>
    <section aria-labelledby="logs-heading">
      <div className="demo-section-heading"><h2 id="logs-heading">Correlated logs</h2><span>{trace.logs.length} entries</span></div>
      <ul className="evidence-list">{trace.logs.map(log => <li key={log.event_id} id={"log-"+log.event_id} tabIndex={-1}>
        <strong>{log.service}</strong> · <small>+{ms(log.offset_ms)}</small><p>{log.body}</p>
        {log.span_id && trace.spans.some(s=>s.span_id===log.span_id) && <a href={"#span-"+log.span_id}>Show span</a>}
      </li>)}</ul>
    </section>
    <p><ContinueLink href="/demo/investigation">Open saved investigation</ContinueLink></p>
  </>;
}
