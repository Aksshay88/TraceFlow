import Link from "next/link";
import { z } from "zod";
import { api } from "../../lib/api";

const dependencies = z.array(z.object({
  source:z.string(), target:z.string(), relation:z.enum(["parent","link"]),
  count:z.number().int().positive(), errors:z.number().int().nonnegative(),
  trace_id:z.string(), span_id:z.string()
}));

export default async function Dependencies({searchParams}: {searchParams:Promise<{hours?:string}>}) {
  const {hours = "24"} = await searchParams;
  if (!["1","24","168"].includes(hours)) {
    return <><h1>Service dependencies</h1><p role="alert">Choose a valid time window.</p><Link href="/dependencies">Reset window</Link></>;
  }
  const end = new Date();
  const start = new Date(end.getTime()-Number(hours)*3600000);
  const query = new URLSearchParams({start_time:start.toISOString(), end_time:end.toISOString()});
  const result = await api("/api/v1/dependencies?"+query,dependencies).catch((error:Error)=>error);
  return <>
    <h1>Service dependencies</h1>
    <p>Explore observed relationships between instrumented services.</p>
    <div className="release-window" aria-label="Observation window">
      {[["1","1 hour"],["24","24 hours"],["168","7 days"]].map(([value,label]) =>
        <Link key={value} href={"/dependencies?hours="+value} aria-current={hours===value ? "true" : undefined}>{label}</Link>)}
    </div>
    {result instanceof Error ? <p role="alert">Could not load dependencies: {result.message}</p> : result.length === 0 ?
      <section><p>No cross-service relationships in this window. Generate a demo request or widen the time window.</p></section> :
      <section><h2>Observed service relationships</h2>
        <p className="meta">Each row represents a relationship recorded by telemetry. Error counts use the child span for parent relationships and the linking span for links.</p>
        <div className="table-scroll"><table><thead><tr><th>From</th><th>Relationship</th><th>To</th><th>Spans</th><th>Errors</th><th>Evidence</th></tr></thead><tbody>
          {result.map(edge => <tr key={JSON.stringify([edge.source,edge.target,edge.relation])}>
            <th scope="row">{edge.source}</th><td><span className="dependency-relation"><span aria-hidden="true">→</span> {edge.relation === "parent" ? "Parent to child" : "Span link"}</span></td><td>{edge.target}</td>
            <td>{edge.count}</td><td>{edge.errors}</td>
            <td><Link href={"/traces/"+edge.trace_id+"#"+edge.span_id}>Open trace</Link>{" · "}
              <Link href={"/traces/"+edge.trace_id+"?span="+edge.span_id+"#correlated-logs"}>Span logs</Link></td>
          </tr>)}
        </tbody></table></div>
        <details><summary>How relationships are derived</summary>
          <p>Parent relationships connect spans from different services within the same trace. Span links point from the linking span to its referenced span and can cross traces. Links do not necessarily indicate the direction of a request.</p>
          <p>Only relationships with both spans available in storage are shown. Parent relationships and links are counted separately, including when they describe the same activity. Sampling and incomplete telemetry can omit relationships.</p>
        </details>
      </section>}
  </>;
}
