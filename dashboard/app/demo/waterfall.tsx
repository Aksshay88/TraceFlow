import { Status } from "../../components/status";
import { ms, type RecordedTrace } from "./record";

export function Waterfall({trace}: {trace: RecordedTrace}) {
  const latest = Math.max(1, ...trace.spans.map(span => span.offset_ms + span.duration_ms));
  return <section aria-labelledby="waterfall-heading">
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
    </section>;
}
