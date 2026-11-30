import Link from "next/link";
import { z } from "zod";
import { api, page } from "../../lib/api";

import { Icon } from "../../components/icon";

const summary = z.object({
  request_count: z.number(), error_count: z.number(), error_rate: z.number(),
  latency: z.object({p50_ms:z.number(),p95_ms:z.number(),p99_ms:z.number()})
});

export default async function Services({searchParams}: {searchParams: Promise<{service?: string; cursor?: string}>}) {
  const {service, cursor} = await searchParams;
  const results = await api("/api/v1/services" + (cursor ? "?cursor="+encodeURIComponent(cursor) : ""), page(z.string())).catch((err:Error)=>err);
  const selected = service ? await api("/api/v1/services/"+encodeURIComponent(service)+"/summary", summary).catch((err:Error)=>err) : null;
  return <><h1>Services</h1>
    {results instanceof Error ? <p role="alert">{results.message}</p> : results.items.length === 0 ? <p>No services have reported spans.</p> : <ul className="records directory">{results.items.map(name => <li key={name}><Link aria-current={name===service ? "true" : undefined} href={"/services?service="+encodeURIComponent(name)}><span>{name}</span><Icon name="arrow"/></Link></li>)}</ul>}
    {!(results instanceof Error) && results.next_cursor && <Link href={"/services?cursor="+encodeURIComponent(results.next_cursor)}>Next page</Link>}
    {selected instanceof Error ? <p role="alert">{selected.message}</p> : selected && <section><h2>{service}</h2><p className="meta">Last hour</p>
      <dl className="service-metrics">
        <div><dt>Requests</dt><dd>{selected.request_count}</dd></div>
        <div><dt>Errors</dt><dd>{selected.error_count} ({(selected.error_rate*100).toFixed(1)}%)</dd></div>
        {(["p50", "p95", "p99"] as const).map(percentile =>
          <div key={percentile}><dt>{percentile} latency</dt><dd>{selected.latency[`${percentile}_ms`].toFixed(1)} ms</dd></div>
        )}
      </dl></section>}
  </>;
}
