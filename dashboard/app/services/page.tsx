import Link from "next/link";
import { z } from "zod";
import { api, page } from "../../lib/api";

const summary = z.object({
  request_count: z.number(), error_count: z.number(), error_rate: z.number(),
  latency: z.object({p50_ms:z.number(),p95_ms:z.number(),p99_ms:z.number()})
});

export default async function Services({searchParams}: {searchParams: Promise<{service?: string; cursor?: string}>}) {
  const {service, cursor} = await searchParams;
  const results = await api("/api/v1/services" + (cursor ? "?cursor="+encodeURIComponent(cursor) : ""), page(z.string())).catch((err:Error)=>err);
  const selected = service ? await api("/api/v1/services/"+encodeURIComponent(service)+"/summary", summary).catch((err:Error)=>err) : null;
  return <><h1>Services</h1>
    {results instanceof Error ? <p role="alert">{results.message}</p> : results.items.length === 0 ? <p>No services have reported spans.</p> : <ul>{results.items.map(name => <li key={name}><Link href={"/services?service="+encodeURIComponent(name)}>{name}</Link></li>)}</ul>}
    {!(results instanceof Error) && results.next_cursor && <Link href={"/services?cursor="+encodeURIComponent(results.next_cursor)}>Next page</Link>}
    {selected instanceof Error ? <p role="alert">{selected.message}</p> : selected && <section><h2>{service}</h2><p>Last hour</p><dl><dt>Requests</dt><dd>{selected.request_count}</dd><dt>Errors</dt><dd>{selected.error_count} ({(selected.error_rate*100).toFixed(1)}%)</dd><dt>p50 / p95 / p99 latency</dt><dd>{[selected.latency.p50_ms,selected.latency.p95_ms,selected.latency.p99_ms].map(value=>value.toFixed(1)).join(" / ")} ms</dd></dl></section>}
  </>;
}
