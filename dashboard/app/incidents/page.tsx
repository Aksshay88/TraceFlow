import Link from "next/link";
import { z } from "zod";
import { api, page } from "../../lib/api";

const incident = z.object({id: z.string().uuid(), trace_id: z.string(), summary: z.string()});

export default async function Incidents() {
  const list = await api("/api/v1/incidents/recent", page(incident)).catch((err:Error) => err);
  return <><h1>Recent incidents</h1>
    {list instanceof Error ? <p role="alert">{list.message}</p> :
      list.items.length === 0 ? <p>No investigations yet. Open a trace and select Investigate trace.</p> :
      <ul>{list.items.map(item => <li key={item.id}><Link href={"/incidents/"+item.id}>{item.summary}</Link><p><code>{item.trace_id}</code></p></li>)}</ul>}
  </>;
}
