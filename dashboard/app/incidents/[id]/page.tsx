import Link from "next/link";
import { notFound } from "next/navigation";
import { api, investigation } from "../../../lib/api";

export default async function Incident({params}: {params:Promise<{id:string}>}) {
  const {id}=await params;
  if (!/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(id)) notFound();
  const result=await api("/api/v1/incidents/"+id,investigation).catch((error:Error)=>error);
  if (result instanceof Error) return <p role="alert">{result.message}</p>;
  const source="/traces/"+result.trace_id;
  const report=result.report;
  return <>
    <h1>{report.title}</h1><p>{report.summary}</p><Link href={source}>Open source trace</Link>
    <section><h2>Observations</h2>{report.observations.length===0 ? <p>No observations.</p> : <ul>{report.observations.map((finding,i)=><li key={i}>{finding.description} {finding.evidence_ids.map(e=><a className="citation" href={"#"+e} key={e}>[{e}] </a>)}</li>)}</ul>}</section>
    <section><h2>Hypotheses</h2>{report.hypotheses.length===0 ? <p>No supported hypothesis.</p> : <ul>{report.hypotheses.map((finding,i)=><li key={i}>{finding.description} ({finding.confidence}) {finding.evidence_ids.map(e=><a className="citation" href={"#"+e} key={e}>[{e}] </a>)}</li>)}</ul>}</section>
    {report.limitations.length>0 && <section><h2>Limitations</h2><ul>{report.limitations.map(text=><li key={text}>{text}</li>)}</ul></section>}
    <section><h2>Evidence</h2><ul className="evidence-list">{result.evidence.evidence.map(e=><li key={e.evidence_id} id={e.evidence_id}><strong>{e.evidence_id}</strong> · {e.type} · {e.service}<p>{e.observation}</p><Link href={source+"#"+(e.span_id ?? e.event_id ?? "")}>Source telemetry</Link></li>)}</ul></section>
  </>;
}
