import Link from "next/link";
import { z } from "zod";

import { api, page } from "../../lib/api";
import styles from "./failures.module.css";

const incident = z.object({id: z.string().uuid(), trace_id: z.string(), summary: z.string()});
const cluster = z.object({
  service: z.string(),
  operation: z.string(),
  error_source: z.string(),
  error_value: z.string(),
  trace_count: z.number().int().positive(),
  first_seen_ns: z.number().nonnegative(),
  last_seen_ns: z.number().nonnegative(),
  trace_id: z.string().regex(/^[0-9a-f]{32}$/),
  span_id: z.string().regex(/^[0-9a-f]{16}$/)
});
const windows = [
  {hours: "1", label: "1 hour"},
  {hours: "24", label: "24 hours"},
  {hours: "168", label: "7 days"}
];

function SeenAt({ns}: {ns: number}) {
  const iso = new Date(Math.floor(ns / 1_000_000)).toISOString();
  return <time dateTime={iso} className={styles.timestamp}>
    {iso.slice(0, 10)}<br/>{iso.slice(11, 23)}
  </time>;
}

async function FailureGroups({hours}: {hours: string}) {
  if (!windows.some(option => option.hours === hours)) {
    return <><p role="alert">Choose a window of 1 hour, 24 hours, or 7 days.</p><Link href="/incidents">Reset window</Link></>;
  }

  const end = new Date();
  const query = new URLSearchParams({
    start_time: new Date(end.getTime() - Number(hours) * 3_600_000).toISOString(),
    end_time: end.toISOString()
  });
  const groups = await api("/api/v1/incidents/clusters?" + query, z.array(cluster)).catch((err: Error) => err);
  return <>
    <div className="release-window" role="group" aria-label="Failure observation window">
      {windows.map(option => <Link key={option.hours} href={"/incidents?hours=" + option.hours}
        aria-current={option.hours === hours ? "true" : undefined}>{option.label}</Link>)}
    </div>
    <p className="meta">The top 100 groups rank failures by distinct traces. Each trace counts once for the same service, operation, and recorded error. Times show when matching spans finished within the selected window.</p>
    {groups instanceof Error ? <p role="alert">Could not load failure groups. {groups.message}</p> :
      groups.length === 0 ? <p>No failed spans in this window.</p> :
      <div className="table-scroll"><table aria-label="Failure groups">
        <thead><tr>
          <th scope="col">Recorded error</th><th scope="col">Service / operation</th><th scope="col">Distinct traces</th>
          <th scope="col">First seen (UTC)</th><th scope="col">Last seen (UTC)</th><th scope="col">Latest example</th>
        </tr></thead>
        <tbody>{groups.map(group => {
          const tracePath = "/traces/" + group.trace_id;
          return <tr key={JSON.stringify([group.service, group.operation, group.error_source, group.error_value])}>
            <th scope="row" className={styles.failure}>{group.error_source === "unspecified" ?
              "Unspecified error" : <>{group.error_value}<small>{group.error_source}</small></>}</th>
            <td className={styles.operation}>{group.service}<small>{group.operation}</small></td>
            <td>{group.trace_count.toLocaleString("en-US")}</td>
            <td><SeenAt ns={group.first_seen_ns}/></td><td><SeenAt ns={group.last_seen_ns}/></td>
            <td><div className="sample-links"><Link prefetch={false} href={tracePath + "#" + group.span_id}>Open trace</Link>
              <Link prefetch={false} href={tracePath + "?span=" + group.span_id + "#correlated-logs"}>Span logs</Link></div></td>
          </tr>;
        })}</tbody>
      </table></div>}
  </>;
}

async function SavedInvestigations() {
  const list = await api("/api/v1/incidents/recent", page(incident)).catch((err: Error) => err);
  if (list instanceof Error) return <p role="alert">Could not load saved investigations. {list.message}</p>;
  if (list.items.length === 0) return <p>No investigations yet. Open a trace and select Investigate trace.</p>;
  return <ul className="records directory">
    {list.items.map(item => <li key={item.id}><Link href={"/incidents/" + item.id}>
      <span>{item.summary}<small>Trace <code>{item.trace_id}</code></small></span>
    </Link></li>)}
  </ul>;
}

export default async function Incidents({searchParams}: {searchParams: Promise<{hours?: string}>}) {
  const {hours = "24"} = await searchParams;
  return <>
    <div className="panel-head"><h1>Recent incidents</h1><a href="#saved-investigations">Saved investigations</a></div>
    <section aria-labelledby="failure-groups"><h2 id="failure-groups">Failure groups</h2><FailureGroups hours={hours}/></section>
    <section aria-labelledby="saved-investigations"><h2 id="saved-investigations">Saved investigations</h2><SavedInvestigations/></section>
  </>;
}
