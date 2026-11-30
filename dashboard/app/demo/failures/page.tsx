import Link from "next/link";
import capture from "../groups.json";
import { RecordingDate } from "../record";

export const metadata = {title: "Recorded failure groups · TraceFlow demo"};

function SeenAt({timestamp}: {timestamp:string}) {
  const iso = new Date(timestamp).toISOString();
  return <time dateTime={timestamp}>{iso.slice(0,10)}<br/>{iso.slice(11,23)}</time>;
}

export default function RecordedFailures() {
  return <>
    <RecordingDate recordedAt={capture.recorded_at}/>
    <h1>Recorded failure groups</h1>
    <p className="demo-intro">In a separate run, {capture.trace_count} checkout requests reached the payment service. See how many distinct traces recorded each error on the charge operation.</p>
    <section>
      <h2>Payment service errors</h2>
      <div className="table-scroll"><table aria-label="Recorded failure groups">
        <thead><tr><th scope="col">Recorded error</th><th scope="col">Service / operation</th>
          <th scope="col">Distinct traces</th><th scope="col">First seen (UTC)</th><th scope="col">Last seen (UTC)</th>
          <th scope="col">Latest example</th></tr></thead>
        <tbody>{capture.groups.map(group => {
          const tracePath = "/demo/failures/"+group.trace_id;
          return <tr key={JSON.stringify([group.service,group.operation,group.error_source,group.error_value])}>
            <th scope="row"><strong>{group.error_value || "Unspecified error"}</strong><small>{group.error_source}</small></th>
            <td>{group.service}<small>{group.operation}</small></td>
            <td>{group.trace_count}</td><td><SeenAt timestamp={group.first_seen}/></td><td><SeenAt timestamp={group.last_seen}/></td>
            <td><div className="sample-links"><Link href={tracePath+"#span-"+group.span_id}>Open trace</Link>
              <Link href={tracePath+"#logs-"+group.span_id}>Span logs</Link></div></td>
          </tr>;
        })}</tbody>
      </table></div>
      <p className="demo-note">Each trace counts once per service, operation, and recorded error. First and last seen are the completion times of the matching spans.</p>
    </section>
  </>;
}
