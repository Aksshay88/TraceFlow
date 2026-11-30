import Link from "next/link";
import { notFound } from "next/navigation";
import { Status } from "../../../../components/status";
import capture from "../../groups.json";
import { ms, RecordingDate } from "../../record";
import { Waterfall } from "../../waterfall";

export const metadata = {title:"Recorded trace · TraceFlow demo"};
export const dynamicParams = false;

export function generateStaticParams() {
  return capture.traces.map(trace => ({traceId:trace.trace_id}));
}

export default async function ExampleTrace({params}: {params:Promise<{traceId:string}>}) {
  const {traceId} = await params;
  const trace = capture.traces.find(item => item.trace_id === traceId);
  if (!trace) notFound();
  const examples = capture.groups.filter(group => group.trace_id === traceId);
  return <>
    <RecordingDate recordedAt={capture.recorded_at}/>
    <h1>Recorded trace</h1>
    <p className="demo-intro">{trace.root_operation} · <Status value={trace.status}/> · {ms(trace.duration_ms)}</p>
    <p className="meta">Trace ID <code>{trace.trace_id}</code></p>
    <Link href="/demo/failures">Back to failure groups</Link>
    <Waterfall trace={trace}/>
    <section aria-labelledby="group-logs-heading">
      <h2 id="group-logs-heading">Span logs</h2>
      {examples.map(group => {
        const logs = trace.logs.filter(log => log.span_id === group.span_id);
        return <div key={group.span_id} id={"logs-"+group.span_id} tabIndex={-1} className="example-logs">
          <h3>{group.service} · {group.operation}</h3>
          <p className="meta">{group.error_value} · <a href={"#span-"+group.span_id}>Span <code>{group.span_id}</code></a></p>
          {logs.length ? <ul className="evidence-list">{logs.map(log => <li key={log.event_id}>
            <small>+{ms(log.offset_ms)}</small><p>{log.body}</p>
          </li>)}</ul> : <p>No logs were recorded for this span.</p>}
        </div>;
      })}
    </section>
  </>;
}
