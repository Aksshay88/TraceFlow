import Link from "next/link";
import { notFound, redirect } from "next/navigation";
import { z } from "zod";
import { api, investigation, page, trace } from "../../../lib/api";

const graph = z.object({
  trace, graph: z.object({
    spans: z.array(z.object({
      span_id: z.string(), parent_span_id: z.string().optional(), operation: z.string(),
      service_name: z.string(), status: z.string(), start_time_unix_nano: z.number(), end_time_unix_nano: z.number()
    })),
    warnings: z.array(z.object({code:z.string(), span_id:z.string(), referenced_span_id:z.string()})),
    links: z.array(z.object({
      source_span_id:z.string(), target_in_graph:z.boolean(), target:z.object({trace_id:z.string(),span_id:z.string()})
    }))
  })
});
const log = z.object({event_id:z.string(),service_name:z.string(),time_ns:z.number(),envelope:z.object({body:z.unknown()})});
const traceID = /^[0-9a-f]{32}$/;

export default async function TraceDetails({params,searchParams}: {
  params:Promise<{id:string}>;
  searchParams:Promise<{error?: string; cursor?: string}>;
}) {
  const {id}=await params;
  const {error,cursor}=await searchParams;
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
    api("/api/v1/traces/"+id+"/logs"+(cursor ? "?cursor="+encodeURIComponent(cursor) : ""),page(log)).catch((e:Error)=>e)
  ]);
  if (detail instanceof Error) return <p role="alert">{detail.message}</p>;
  const spans=detail.graph.spans;
  const start=Math.min(...spans.map(span=>span.start_time_unix_nano));
  const range=Math.max(1,Math.max(...spans.map(span=>span.end_time_unix_nano))-start);
  return <>
    <h1>{detail.trace.root_operation ?? "Trace"}</h1>
    <p><code>{id}</code> · {detail.trace.status} · {detail.trace.duration_ms.toFixed(1)} ms</p>
    <form action={investigate}><button type="submit">Investigate trace</button></form>
    {error && <p role="alert">Investigation could not be created. Check query API logs and try again.</p>}
    <section><h2>Span waterfall</h2>
      {spans.length===0 ? <p>No spans available.</p> : <div className="table-scroll"><table><thead><tr><th>Operation</th><th>Parent</th><th>Offset and duration</th><th>Status</th></tr></thead><tbody>
        {spans.map(span=>{
          const offset=span.start_time_unix_nano-start;
          const duration=Math.max(0,span.end_time_unix_nano-span.start_time_unix_nano);
          return <tr key={span.span_id} id={span.span_id}><td>{span.operation}<br/><small>{span.service_name}</small></td>
            <td>{span.parent_span_id ? <a href={"#"+span.parent_span_id}>{span.parent_span_id}</a> : "—"}</td>
            <td><div className="track" aria-hidden="true"><span style={{left:(offset/range*100)+"%",width:Math.max(.4,duration/range*100)+"%"}} /></div>{(offset/1e6).toFixed(2)} ms + {(duration/1e6).toFixed(2)} ms</td>
            <td className={span.status==="ERROR" ? "error" : ""}>{span.status}</td></tr>;
        })}
      </tbody></table></div>}
    </section>
    {detail.graph.warnings.length>0 && <section><h2>Correlation warnings</h2><ul>{detail.graph.warnings.map((w,i)=><li key={i}>{w.code} · <a href={"#"+w.span_id}>{w.span_id}</a> · {w.referenced_span_id}</li>)}</ul></section>}
    {detail.graph.links.length>0 && <section><h2>Async links</h2><ul>{detail.graph.links.map((link,i)=><li key={i}><a href={"#"+link.source_span_id}>{link.source_span_id}</a>{" links to "}<Link href={"/traces/"+link.target.trace_id+"#"+link.target.span_id}>{link.target.span_id}</Link></li>)}</ul></section>}
    <section><h2>Correlated logs</h2>{logs instanceof Error ? <p role="alert">{logs.message}</p> : logs.items.length===0 ? <p>No archived logs in this window.</p> :
      <ul>{logs.items.map(entry=><li id={entry.event_id} key={entry.event_id}><strong>{entry.service_name}</strong><pre>{typeof entry.envelope.body==="string" ? entry.envelope.body : JSON.stringify(entry.envelope.body,null,2)}</pre></li>)}</ul>}
      {!(logs instanceof Error) && logs.next_cursor && <Link href={"/traces/"+id+"?cursor="+encodeURIComponent(logs.next_cursor)}>Next log page</Link>}
    </section>
  </>;
}
