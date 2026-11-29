import Link from "next/link";
import { z } from "zod";
import { api, trace, page } from "../../lib/api";

const count = z.number().int().nonnegative();
const metrics = z.object({trace_count:count, service_count:count, incident_count:count, recent_traces:count, recent_errors:count});
const recent = z.object({id:z.string().uuid(), summary:z.string()});

export default async function Overview() {
  const [totals,failed,incidents] = await Promise.all([
    api("/api/v1/overview",metrics),
    api("/api/v1/traces?status=ERROR&limit=5",page(trace)),
    api("/api/v1/incidents/recent?limit=5",page(recent))
  ]).catch(() => [null,null,null] as const);
  if (!totals || !failed || !incidents) return <p role="alert">Could not load the overview.</p>;
  return <><h1>Overview</h1><dl>
    <dt>Traces</dt><dd>{totals.trace_count}</dd><dt>Reporting services</dt><dd>{totals.service_count}</dd>
    <dt>Error rate in the last hour</dt><dd>{totals.recent_traces ? (100*totals.recent_errors/totals.recent_traces).toFixed(1)+"%" : "No traces"}</dd>
    <dt>Saved incidents</dt><dd>{totals.incident_count}</dd></dl>
    <h2>Recent failed traces</h2>{failed.items.length ? <ul>{failed.items.map(t=><li key={t.trace_id}><Link href={"/traces/"+t.trace_id}>{t.root_service ?? t.trace_id} · {t.root_operation}</Link></li>)}</ul> : <p>No failed traces.</p>}
    <h2>Recent incidents</h2>{incidents.items.length ? <ul>{incidents.items.map(i=><li key={i.id}><Link href={"/incidents/"+i.id}>{i.summary}</Link></li>)}</ul> : <p>No saved incidents.</p>}
  </>;
}
