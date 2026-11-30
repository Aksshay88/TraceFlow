import Link from "next/link";
import { RecordingDate, recording } from "../record";

export const metadata = { title: "Saved investigation · TraceFlow demo" };

function Citations({ ids }: { ids: string[] }) {
  return <span>{ids.map(id => <a className="citation" href={"#"+id} key={id}>[{id}]</a>)}</span>;
}

export default function RecordedInvestigation() {
  const { investigation, trace } = recording;
  return <>
    <RecordingDate/>
    <h1>Saved investigation</h1>
    <p className="demo-intro">{investigation.title}</p><p>{investigation.summary}</p>
    <Link href="/demo/trace">Open failed trace</Link>
    <section><h2>Observations</h2>
      <ul className="demo-findings">{investigation.observations.map((item,i) => <li key={i}>{item.description} <Citations ids={item.evidence_ids}/></li>)}</ul>
    </section>
    <section><h2>Hypotheses</h2>{investigation.hypotheses.length ? <ul>{investigation.hypotheses.map((item,i) =>
      <li key={i}>{item.description} ({item.confidence} confidence) <Citations ids={item.evidence_ids}/></li>)}</ul> : <p>No supported hypothesis in this report.</p>}
      {investigation.limitations.map(text=><p className="demo-note" key={text}>{text}</p>)}
    </section>
    <section><h2>Evidence</h2><ul className="evidence-list">{investigation.evidence.map(item =>
      <li id={item.evidence_id} key={item.evidence_id} tabIndex={-1}>
        <strong>{item.service}</strong> · <small>{item.type} · <code>{item.evidence_id}</code></small>
        <p>{item.observation}</p>
        <div className="sample-links">
          {trace.spans.some(span=>span.span_id===item.span_id) && <Link href={"/demo/trace#span-"+item.span_id}>Open source span</Link>}
          {trace.logs.some(log=>log.event_id===item.event_id) && <Link href={"/demo/trace#log-"+item.event_id}>Open source log</Link>}
        </div>
      </li>)}</ul></section>
  </>;
}
