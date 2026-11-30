import Link from "next/link";
import { z } from "zod";
import { api, page } from "../../lib/api";

const summary = z.object({
  request_count: z.number().int().nonnegative(),
  error_count: z.number().int().nonnegative(),
  error_rate: z.number().nonnegative(),
  latency: z.object({p50_ms:z.number(), p95_ms:z.number(), p99_ms:z.number()}),
  recent_failures: z.array(z.object({
    trace_id:z.string(), start_time_ns:z.number(), duration_ms:z.number()
  }))
});

export default async function Services({searchParams}: {searchParams: Promise<{service?: string; cursor?: string}>}) {
  const {service, cursor} = await searchParams;
  const now = new Date();
  const bounds = new URLSearchParams({
    start_time:new Date(now.getTime() - 60 * 60 * 1000).toISOString(),
    end_time:now.toISOString()
  });
  const listParams = new URLSearchParams({limit:"10"});
  if (cursor) listParams.set("cursor",cursor);
  const results = await api("/api/v1/services?"+listParams, page(z.string())).catch((err:Error) => err);
  const names = results instanceof Error ? [] : results.items;
  const requested = service && !names.includes(service) ? [...names,service] : names;
  const summaries = await Promise.all(requested.map(async name => ({
    name,
    value:await api("/api/v1/services/"+encodeURIComponent(name)+"/summary?"+bounds,summary).catch((err:Error) => err)
  })));
  const byService = new Map(summaries.map(({name,value}) => [name,value]));
  const selected = service ? byService.get(service) : null;
  return <>
    <h1>Services</h1>
    <p className="meta">Last hour · Counts include traces with spans from each service.</p>
    {results instanceof Error ? <p role="alert">Could not load services. {results.message}</p> :
      results.items.length === 0 ? <p>No services have reported spans.</p> :
      <div className="table-scroll"><table><thead><tr><th>Service</th><th>Traces</th><th>Failed traces</th><th>Error rate</th><th>p95 service duration</th></tr></thead><tbody>
        {results.items.map(name => {
          const data = byService.get(name);
          const link = new URLSearchParams({service:name});
          if (cursor) link.set("cursor",cursor);
          return <tr key={name}>
            <th scope="row"><Link aria-current={name===service ? "true" : undefined} href={"/services?"+link+"#service-details"}>{name}</Link></th>
            {!data || data instanceof Error ? <td colSpan={4}>Metrics unavailable</td> :
              data.request_count === 0 ? <><td>0</td><td>0</td><td>—</td><td>—</td></> :
                <><td>{data.request_count}</td><td>{data.error_count}</td><td>{(data.error_rate*100).toFixed(1)}%</td><td>{data.latency.p95_ms.toFixed(1)} ms</td></>}
          </tr>;
        })}
      </tbody></table></div>}
    {!(results instanceof Error) && results.next_cursor && <p><Link href={"/services?cursor="+encodeURIComponent(results.next_cursor)}>Next page</Link></p>}
    {selected instanceof Error ? <p role="alert">Could not load metrics for {service}. {selected.message}</p> : selected && <section id="service-details">
      <h2>{service}</h2>
      <p className="meta">Last hour · A trace is failed when any span from this service has error status. Duration is the elapsed time between this service's first and last spans in the trace.</p>
      {selected.request_count === 0 ? <p>No traces from this service in the last hour.</p> : <>
        <dl className="service-metrics">
          <div><dt>Traces</dt><dd>{selected.request_count}</dd></div>
          <div><dt>Failed traces</dt><dd>{selected.error_count} ({(selected.error_rate*100).toFixed(1)}%)</dd></div>
          {(["p50", "p95", "p99"] as const).map(percentile =>
            <div key={percentile}><dt>{percentile} duration</dt><dd>{selected.latency[`${percentile}_ms`].toFixed(1)} ms</dd></div>
          )}
        </dl>
        <h3>Recent failed traces</h3>
        {selected.recent_failures.length ? <ul className="records">{selected.recent_failures.map(failure =>
          <li key={failure.trace_id}><Link href={"/traces/"+failure.trace_id}><span><code>{failure.trace_id}</code><small>{new Date(failure.start_time_ns / 1e6).toISOString()}</small></span><span>{failure.duration_ms.toFixed(1)} ms</span></Link></li>
        )}</ul> : <p>No failed traces in the last hour.</p>}
      </>}
    </section>}
  </>;
}
