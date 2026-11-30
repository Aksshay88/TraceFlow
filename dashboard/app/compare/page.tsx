import Link from "next/link";
import { z } from "zod";
import { api, graph, log, page, trace, traceID } from "../../lib/api";
import { change, compareSpans, duration, type Span } from "../../lib/compare";
import { Status } from "../../components/status";

type Selection = {baseline?:string; candidate?:string; operation?:string; before?:string; after?:string};
type Summary = z.infer<typeof trace>;
const url = (selection: Record<string,string>) => "/compare?" + new URLSearchParams(selection);

async function recent(status:string) {
  return (await api("/api/v1/traces?limit=24&status="+status, page(trace))).items;
}

function TraceInput({label, name, value, options}: {label:string; name:string; value?:string; options:Summary[]}) {
  return <label>{label}<input name={name} list={name+"-options"} required defaultValue={value} placeholder="Select or paste trace ID"
    autoComplete="off" spellCheck={false} pattern="[0-9a-f]{32}"/>
    <datalist id={name+"-options"}>{options.map(t => <option key={t.trace_id} value={t.trace_id}>
      {t.root_service} · {t.root_operation} · {t.status} · {t.duration_ms.toFixed(1)} ms
    </option>)}</datalist>
  </label>;
}

function SpanCell({span, id}: {span?:Span; id:string}) {
  if (!span) return <>—</>;
  return <><Status value={span.status}/><small><Link href={"/traces/"+id+"#"+span.span_id}>{duration(span).toFixed(2)} ms</Link></small></>;
}

async function Logs({label,id,span,cursor,next}: {label:string; id:string; span?:Span; cursor?:string; next:(cursor:string)=>string}) {
  if (!span) return <div><h3>{label}</h3><p>No matching operation in this run.</p></div>;
  const query = new URLSearchParams({span_id:span.span_id,limit:"10"});
  if (cursor) query.set("cursor",cursor);
  const result = await api("/api/v1/traces/"+id+"/logs?"+query,page(log)).catch(() => null);
  return <div><h3>{label}</h3><Link href={"/traces/"+id+"#"+span.span_id}>Open span <code>{span.span_id}</code></Link>
    {!result ? <p role="alert">Could not load this log page.</p> : <>
      {result.items.length ? <ul className="evidence-list">{result.items.map(entry =>
        <li key={entry.event_id}><small>{new Date(entry.time_ns / 1e6).toISOString()}</small>
          <pre>{typeof entry.envelope.body === "string" ? entry.envelope.body : JSON.stringify(entry.envelope.body)}</pre></li>
      )}</ul> : <p>No archived logs for this span on this page.</p>}
      {result.next_cursor && <Link href={next(result.next_cursor)+"#operation-logs"}>More {label.toLowerCase()} logs</Link>}
    </>}
  </div>;
}

async function Comparison({baseline,candidate,operation,before,after}:Selection & {baseline:string;candidate:string}) {
  if (!traceID.test(baseline) || !traceID.test(candidate) || baseline === candidate) return <p role="alert">Choose two distinct 32-character lowercase hexadecimal trace IDs.</p>;
  const [left,right] = await Promise.all([baseline,candidate].map(id => api("/api/v1/traces/"+id, graph).catch(() => null)));
  if (!left || !right) return <p role="alert">Could not load the {!left ? "baseline" : "comparison"} trace. Check its ID or retry after ingestion.</p>;
  const {rows,first} = compareSpans(left.graph.spans,right.graph.spans);
  const key = (row:typeof rows[number]) => row.candidate ? "c-"+row.candidate.span_id : "b-"+row.baseline!.span_id;
  const selected = operation ? rows.find(row => key(row) === operation) : first ?? rows[0];
  const selection = {baseline,candidate};
  const logLink = (row:typeof rows[number]) => url({...selection,operation:key(row)})+"#operation-logs";
  const params = {...selection,operation:selected ? key(selected) : ""};
  return <>
    {(left.graph.warnings.length > 0 || right.graph.warnings.length > 0) && <p role="alert">Correlation warnings are present. Missing parents or links can affect alignment.</p>}
    <div className="overview-lists">{[{label:"Baseline",t:left.trace},{label:"Comparison",t:right.trace}].map(({label,t}) => {
      return <section key={label}><h2>{label}</h2><Status value={t.status}/> · {t.span_count} spans · {t.duration_ms.toFixed(2)} ms
        <p><Link href={"/traces/"+t.trace_id}>{t.root_service ?? "Unknown service"} · {t.root_operation ?? "Open trace"}</Link></p></section>;
    })}</div>
    <section className="diff-summary"><h2>First observed change</h2>{first?.candidate ? <>
      <strong>{first.candidate.service_name} · {first.candidate.operation}</strong>
      <p>{change(first)}{first.baseline && <> · {first.baseline.status} to {first.candidate.status} · {duration(first.baseline).toFixed(2)} to {duration(first.candidate).toFixed(2)} ms</>}</p>
      <Link href={logLink(first)}>Inspect first change logs</Link>
    </> : <p>{rows.some(row => !row.candidate) ? "Operations are missing from the comparison. Their absence has no observed timestamp." : "No operation changes met the comparison criteria."}</p>}</section>
    <section><h2>Operation differences</h2>
      <details><summary>How matching and ordering work</summary><p>Spans match by service, operation, and kind under matching parents. Repeated siblings pair by start order. A new span counts at its start. Status and duration changes count at completion, using comparison timestamps. Clock skew can affect ordering. Duration changes are flagged at 10 ms or more and 25% or more of baseline duration.</p></details>
      <div className="table-scroll"><table><thead><tr><th>Operation</th><th>Baseline</th><th>Comparison</th><th>Difference</th><th>Logs</th></tr></thead><tbody>
        {rows.map(row => {const span = (row.candidate ?? row.baseline)!;
          return <tr key={key(row)}><td>{span.operation}<small>{span.service_name} · {span.kind}</small></td>
            <td><SpanCell span={row.baseline} id={baseline}/></td><td><SpanCell span={row.candidate} id={candidate}/></td>
            <td>{change(row)}</td><td><Link href={logLink(row)} aria-label={"Inspect logs for "+span.service_name+" "+span.operation}>Inspect</Link></td></tr>;
        })}</tbody></table></div>
    </section>
    <section id="operation-logs"><h2>Operation logs</h2>{selected ? <>
      <p>{(selected.candidate ?? selected.baseline)!.service_name} · {(selected.candidate ?? selected.baseline)!.operation}</p>
      <div className="log-pair"><Logs label="Baseline" id={baseline} span={selected.baseline} cursor={before}
        next={cursor => url({...params,before:cursor,...(after ? {after} : {})})}/>
        <Logs label="Comparison" id={candidate} span={selected.candidate} cursor={after}
        next={cursor => url({...params,after:cursor,...(before ? {before} : {})})}/></div>
    </> : <p>Select an operation in the table.</p>}</section>
  </>;
}

export default async function ComparePage({searchParams}: {searchParams:Promise<Selection>}) {
  const params = await searchParams;
  const statuses = ["OK","UNSET","ERROR"];
  const [ok,unset,errors] = await Promise.all(statuses.map(status => recent(status).catch(() => [])));
  const baselines = [...ok,...unset];
  const example = errors.map(failed => ({failed, baseline:baselines.find(t => t.root_service && t.root_service === failed.root_service && t.root_operation === failed.root_operation)})).find(pair => pair.baseline);
  return <>
    <h1>Compare traces</h1>
    <p>Choose a baseline and a comparison run of the same workload. A successful run may have status UNSET.</p>
    <form className="filters compare-form" action="/compare">
      <TraceInput label="Baseline trace" name="baseline" value={params.baseline} options={baselines}/>
      <TraceInput label="Comparison trace" name="candidate" value={params.candidate} options={errors}/>
      <button>Compare runs</button>
    </form>
    {params.baseline && params.candidate ? <Comparison {...params} baseline={params.baseline} candidate={params.candidate}/> :
      !params.baseline && !params.candidate && example?.baseline &&
      <Link href={url({baseline:example.baseline.trace_id,candidate:example.failed.trace_id})}>Compare recent {example.failed.root_service} runs · {example.failed.root_operation}</Link>}
  </>;
}
