import Link from "next/link";
import { notFound, redirect } from "next/navigation";
import { api, investigation, page, graph, log, traceID } from "../../../lib/api";

import { Status } from "../../../components/status";

export default async function TraceDetails({params,searchParams}: {
  params:Promise<{id:string}>;
  searchParams:Promise<{error?: string; cursor?: string; span?: string}>;
}) {
  const {id}=await params;
  const {error,cursor,span}=await searchParams;
  const logQuery = new URLSearchParams();
  if (cursor) logQuery.set("cursor",cursor);
  if (span) logQuery.set("span_id",span);
  if (!traceID.test(id)) notFound();
  async function investigate() {
    "use server";
    const result = await api("/api/v1/incidents", investigation, {
      method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({trace_id:id})
    }).catch(() => null);
    if (!result) redirect("/traces/"+id+"?error=investigation");
    redirect("/incidents/"+result.id);
  }
  const [detail,logs] = await Promise.all([
    api("/api/v1/traces/"+id,graph).catch((e:Error)=>e),
    api("/api/v1/traces/"+id+"/logs?"+logQuery,page(log)).catch((e:Error)=>e)
  ]);
  if (detail instanceof Error) return <p role="alert">{detail.message}</p>;
  const spans=detail.graph.spans;
  const start=Math.min(...spans.map(span=>span.start_time_unix_nano));
  const range=Math.max(1,Math.max(...spans.map(span=>span.end_time_unix_nano))-start);
  return <>
    <h1>{detail.trace.root_operation ?? "Trace"}</h1>
    <p className="meta"><Status value={detail.trace.status}/> · {detail.trace.duration_ms.toFixed(1)} ms · {spans.length} spans · <code>{id}</code></p>
    <form action={investigate}><button type="submit">Investigate trace</button><Link href={"/compare?"+(detail.trace.status === "ERROR" ? "candidate" : "baseline")+"="+id}>Compare this trace</Link></form>
    {error && <p role="alert">Investigation could not be created. Check query API logs and try again.</p>}
    <section><h2>Span waterfall</h2>
      {spans.length===0 ? <p>No spans available.</p> : <div className="table-scroll"><table><thead><tr><th>Operation</th><th>Parent</th><th>Offset and duration</th><th>Status</th></tr></thead><tbody>
        {spans.map(span=>{
          const offset=span.start_time_unix_nano-start;
          const duration=Math.max(0,span.end_time_unix_nano-span.start_time_unix_nano);
          return <tr key={span.span_id} id={span.span_id}><td>{span.operation}<br/><small>{span.service_name}</small></td>
            <td>{span.parent_span_id ? <a href={"#"+span.parent_span_id}>{span.parent_span_id}</a> : "—"}</td>
            <td><div className="track" aria-hidden="true"><span className={span.status === "ERROR" ? "failed-span" : undefined} style={{left:(offset/range*100)+"%",width:Math.max(.4,duration/range*100)+"%"}} /></div>{(offset/1e6).toFixed(2)} ms + {(duration/1e6).toFixed(2)} ms</td>
            <td><Status value={span.status}/></td></tr>;
        })}
      </tbody></table></div>}
    </section>
    {detail.graph.warnings.length>0 && <section><h2>Correlation warnings</h2><ul>{detail.graph.warnings.map((w,i)=><li key={i}>{w.code} · <a href={"#"+w.span_id}>{w.span_id}</a> · {w.referenced_span_id}</li>)}</ul></section>}
    {detail.graph.links.length>0 && <section><h2>Async links</h2><ul>{detail.graph.links.map((link,i)=><li key={i}><a href={"#"+link.source_span_id}>{link.source_span_id}</a>{" links to "}<Link href={"/traces/"+link.target.trace_id+"#"+link.target.span_id}>{link.target.span_id}</Link></li>)}</ul></section>}
    <section id="correlated-logs"><h2>Correlated logs</h2>{span && <p>Span <code>{span}</code> · <Link href={"/traces/"+id+"#correlated-logs"}>All trace logs</Link></p>}{logs instanceof Error ? <p role="alert">{logs.message}</p> : logs.items.length===0 ? <p>No archived logs in this window.</p> :
      <ul>{logs.items.map(entry=><li id={entry.event_id} key={entry.event_id}><strong>{entry.service_name}</strong><pre>{typeof entry.envelope.body==="string" ? entry.envelope.body : JSON.stringify(entry.envelope.body,null,2)}</pre></li>)}</ul>}
      {!(logs instanceof Error) && logs.next_cursor && <Link href={"/traces/"+id+"?"+new URLSearchParams({cursor:logs.next_cursor,...(span ? {span} : {})})+"#correlated-logs"}>Next log page</Link>}
    </section>
  </>;
}
