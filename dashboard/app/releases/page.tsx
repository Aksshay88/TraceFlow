import Link from "next/link";
import { z } from "zod";
import { api } from "../../lib/api";
import { ReleasePicker } from "./picker";

const versions = z.array(z.object({service:z.string(),version:z.string()}));
const samples = z.array(z.object({
  endpoint:z.string(), version:z.string(), requests:z.number().positive(), errors:z.number().nonnegative(),
  p95_ms:z.number().nonnegative(), trace_id:z.string(), span_id:z.string()
}));
type Sample = z.infer<typeof samples>[number];
type Endpoint = {name:string; baseline?:Sample; candidate?:Sample};

function rate(s:Sample) { return 100*s.errors/s.requests; }
function signed(n:number, unit:string) { return (n>0?"+":"")+n.toFixed(2)+" "+unit; }

function SampleCell({sample}: {sample?:Sample}) {
  if (!sample) return <td>No samples</td>;
  const path = "/traces/"+sample.trace_id;
  return <td><strong>{sample.p95_ms.toFixed(2)} ms</strong>
    <small>{sample.errors} / {sample.requests} errors ({rate(sample).toFixed(2)}%)</small>
    <div className="sample-links"><Link href={path+"#"+sample.span_id}>Trace</Link>
      <Link href={path+"?span="+sample.span_id+"#correlated-logs"}>Span logs</Link></div></td>;
}

function EndpointTable({data,baseline,candidate}: {data:Sample[]; baseline:string; candidate:string}) {
  const grouped = new Map<string,Endpoint>();
  for (const sample of data) {
    const row = grouped.get(sample.endpoint) ?? {name:sample.endpoint};
    if (sample.version === baseline) row.baseline=sample;
    else if (sample.version === candidate) row.candidate=sample;
    grouped.set(row.name,row);
  }
  const rows = [...grouped.values()].map(row => {
    const a = row.baseline, b = row.candidate;
    const latency = a && b ? b.p95_ms-a.p95_ms : null;
    const errors = a && b ? rate(b)-rate(a) : null;
    return {...row,latency,errors};
  }).sort((a,b) => Number(b.errors!==null)-Number(a.errors!==null) ||
    (b.errors??0)-(a.errors??0) || (b.latency??0)-(a.latency??0) || a.name.localeCompare(b.name));
  if (!rows.length) return <p>No endpoint samples for these versions in this window.</p>;
  return <section><h2>Endpoint changes</h2>
    <p>Among endpoints observed in both releases, {rows.filter(r=>r.latency!==null && r.latency>0).length} had higher p95 latency and {rows.filter(r=>r.errors!==null && r.errors>0).length} had a higher error rate.</p>
    <div className="table-scroll"><table><thead><tr><th>Endpoint</th><th>Baseline · {baseline}</th><th>Candidate · {candidate}</th><th>Change</th></tr></thead><tbody>
      {rows.map(r=><tr key={r.name}><th scope="row">{r.name}</th><SampleCell sample={r.baseline}/><SampleCell sample={r.candidate}/>
        <td>{r.latency!==null && r.errors!==null && r.baseline && r.candidate ? <>
          <strong className={r.latency>0?"regression":undefined}>{signed(r.latency,"ms")} p95</strong>
          <small className={r.errors>0?"regression":undefined}>{signed(r.errors,"pp")} error rate</small>
          {r.baseline.trace_id!==r.candidate.trace_id && <Link href={"/compare?"+new URLSearchParams({baseline:r.baseline.trace_id,candidate:r.candidate.trace_id,operation:"c-"+r.candidate.span_id})}>Compare traces</Link>}
        </> : (r.baseline ? "Baseline only" : "Candidate only")}</td></tr>)}
    </tbody></table></div>
    <details><summary>How to read these results</summary><p>Each server span counts as one request. Errors are spans with OpenTelemetry status ERROR. The latency change is candidate p95 minus baseline p95. Error-rate changes use percentage points. Small sample sizes can produce large swings.</p>
      <p>Each baseline example is the slowest successful-status or unset-status request available, falling back to the slowest error. Candidate examples prefer the slowest error, then the slowest request. The example duration can differ from the percentile.</p></details>
  </section>;
}

type Filters = {service?:string;baseline?:string;candidate?:string;hours?:string;end?:string};

export default async function Releases({searchParams}: {searchParams:Promise<Filters>}) {
  const {service="",baseline="",candidate="",hours="24",end} = await searchParams;
  const to = end ? new Date(end) : new Date();
  if (!["1","24","168"].includes(hours) || !Number.isFinite(to.getTime()) || to.getTime()<Number(hours)*3600000) return <><h1>Release comparison</h1><p role="alert">Invalid observation window.</p><Link href="/releases">Reset window</Link></>;
  const bounds = new URLSearchParams({start_time:new Date(to.getTime()-Number(hours)*3600000).toISOString(),end_time:to.toISOString()});
  const options = await api("/api/v1/releases?"+bounds,versions).catch((e:Error)=>e);
  const selected = {service,baseline,candidate};
  const windowLink = (h:string) => "/releases?"+new URLSearchParams({...selected,hours:h,...(end?{end}:{})});
  const compare = Boolean(service && baseline && candidate);
  const query = new URLSearchParams(bounds);
  for (const [key,value] of Object.entries(selected)) query.set(key,value);
  const data = compare ? await api("/api/v1/releases/compare?"+query,samples).catch((e:Error)=>e) : null;
  return <><h1>Release comparison</h1>
    <p>Compare endpoint latency and errors for two versions of one service.</p>
    <div className="release-window" aria-label="Observation window">{[["1","1 hour"],["24","24 hours"],["168","7 days"]].map(([h,label])=><Link key={h} href={windowLink(h)} aria-current={hours===h?"true":undefined}>{label}</Link>)}</div>
    {options instanceof Error ? <p role="alert">{options.message}</p> : options.length ?
      <ReleasePicker key={JSON.stringify([selected,hours])} initial={selected} hours={hours} end={end} versions={options}/> :
      <p>No version-tagged server spans in this window. Export the OpenTelemetry resource attribute <code>service.version</code> or run <code>make demo-releases</code> on the local stack.</p>}
    {data instanceof Error ? <p role="alert">{data.message}</p> : data && <>
      <p className="meta">{bounds.get("start_time")} – {bounds.get("end_time")} · <Link href={"/releases?"+new URLSearchParams({...selected,hours,end:to.toISOString()})}>Link to this time window</Link></p>
      <EndpointTable data={data} baseline={baseline} candidate={candidate}/>
    </>}
  </>;
}
