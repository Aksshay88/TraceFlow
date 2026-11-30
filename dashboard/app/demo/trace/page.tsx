import { Status } from "../../../components/status";
import { ContinueLink, RecordingDate, ms, recording } from "../record";

export const metadata = { title: "Failed trace · TraceFlow demo" };

export default function RecordedTrace() {
  const { trace } = recording;
  const latest = Math.max(1, ...trace.spans.map(span => span.offset_ms + span.duration_ms));
  return <>
    <RecordingDate/>
    <h1>Failed trace</h1>
    <p className="demo-intro">{trace.root_operation} · <Status value={trace.status}/> · {ms(trace.duration_ms)}</p>
    <p className="meta">Trace ID <code>{trace.trace_id}</code></p>
    <section aria-labelledby="waterfall-heading">
      <div className="demo-section-heading"><h2 id="waterfall-heading">Span waterfall</h2><span>{trace.spans.length} recorded spans</span></div>
      <div className="table-scroll"><table><thead><tr><th>Operation</th><th>Offset and duration</th><th>Status</th></tr></thead>
        <tbody>{trace.spans.map(span => <tr key={span.span_id} id={"span-"+span.span_id} tabIndex={-1}>
          <td><strong>{span.operation}</strong><small>{span.service}</small>
            {span.parent_span_id && trace.spans.some(s=>s.span_id===span.parent_span_id) &&
              <small><a href={"#span-"+span.parent_span_id}>Parent span</a></small>}
          </td>
          <td><div className="track" aria-hidden="true"><span className={span.status==="ERROR" ? "failed-span" : ""}
            style={{left: (span.offset_ms/latest*100)+"%", width: (span.duration_ms/latest*100)+"%", minWidth:"2px"}}/></div>
            <small>+{ms(span.offset_ms)} · {ms(span.duration_ms)}</small></td>
          <td><Status value={span.status}/></td>
        </tr>)}</tbody>
      </table></div>
    </section>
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
