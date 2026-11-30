import Link from "next/link";
import { api, page, trace } from "../lib/api";

import { Status } from "../components/status";
import { Icon } from "../components/icon";

export default async function Traces({searchParams}: {searchParams: Promise<Record<string,string|string[]|undefined>>}) {
  const params = await searchParams;
  const filters = new URLSearchParams();
  for (const key of ["service","status","min_duration_ms","cursor"]) {
    const value = params[key];
    if (typeof value === "string" && value) filters.set(key,value);
  }
  const result = await api("/api/v1/traces?"+filters, page(trace)).catch((err: Error) => err);
  const next = new URLSearchParams(filters);
  if (!(result instanceof Error) && result.next_cursor) next.set("cursor",result.next_cursor);
  return <>
    <div className="panel-head"><h1>Traces</h1><Link href="/compare">Compare traces <Icon name="arrow"/></Link></div>
    <form action="/" className="filters">
      <label>Service <input name="service" placeholder="Service name" defaultValue={filters.get("service") ?? ""} /></label>
      <label>Status <select name="status" defaultValue={filters.get("status") ?? ""}><option value="">All</option><option>ERROR</option><option>OK</option><option>UNSET</option></select></label>
      <label>Minimum duration (ms) <input type="number" min="0" step="any" name="min_duration_ms" placeholder="Any duration" defaultValue={filters.get("min_duration_ms") ?? ""} /></label>
      <button><Icon name="search"/>Search</button>
      {(filters.has("service") || filters.has("status") || filters.has("min_duration_ms")) && <Link href="/">Clear filters</Link>}
    </form>
    {result instanceof Error ? <p role="alert">{result.message}</p> : result.items.length === 0 ? <p>No matching traces.</p> :
      <div className="table-scroll"><table><thead><tr><th>Trace</th><th>Service</th><th>Status</th><th>Duration</th><th>Errors</th></tr></thead><tbody>
        {result.items.map(t => <tr key={t.trace_id}><td><Link href={"/traces/"+t.trace_id}>{t.root_operation ?? "Open trace"}</Link><small><code>{t.trace_id}</code></small></td><td>{t.root_service ?? "Unknown"}</td><td><Status value={t.status}/></td><td>{t.duration_ms.toFixed(1)} ms</td><td>{t.error_count}</td></tr>)}
      </tbody></table></div>}
    {!(result instanceof Error) && result.next_cursor && <p><Link href={"/?"+next}>Next page</Link></p>}
  </>;
}
