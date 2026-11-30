import Link from "next/link";
import { z } from "zod";
import { Icon, type IconName } from "../../components/icon";
import { api, trace, page } from "../../lib/api";

const count = z.number().int().nonnegative();
const metrics = z.object({trace_count:count, service_count:count, incident_count:count, recent_traces:count, recent_errors:count});
const recent = z.object({id:z.string().uuid(), summary:z.string()});
const countFormat = new Intl.NumberFormat("en-US");

function Metric({label, value, icon}: {label: string; value: string; icon: IconName}) {
  return <div className="metric"><dt><Icon name={icon}/>{label}</dt><dd>{value}</dd></div>;
}

export default async function Overview() {
  const [totals,latest,failed,incidents] = await Promise.all([
    api("/api/v1/overview",metrics).catch(() => null),
    api("/api/v1/traces?limit=24",page(trace)).catch(() => null),
    api("/api/v1/traces?status=ERROR&limit=5",page(trace)).catch(() => null),
    api("/api/v1/incidents/recent?limit=5",page(recent)).catch(() => null)
  ]);
  const samples = latest?.items.slice().reverse() ?? [];
  const longest = Math.max(0, ...samples.map(t => t.duration_ms));
  return <>
    <h1>Overview</h1>
    {totals ? <dl className="metrics">
      <Metric label="Total traces" icon="traces" value={countFormat.format(totals.trace_count)}/>
      <Metric label="Reporting services" icon="services" value={countFormat.format(totals.service_count)}/>
      <Metric label="Error rate · last hour" icon="activity" value={totals.recent_traces ? (100*totals.recent_errors/totals.recent_traces).toFixed(1)+"%" : "No traces"}/>
      <Metric label="Saved incidents" icon="incidents" value={countFormat.format(totals.incident_count)}/>
    </dl> : <p role="alert">Could not load overview metrics.</p>}
    <section className="chart-panel"><div className="panel-head"><h2>Trace duration</h2><Link href="/">Explore traces <Icon name="arrow"/></Link></div>
      {!latest ? <p role="alert">Could not load trace durations.</p> : samples.length === 0 ? <p>No traces recorded yet.</p> : <>
        <div className="chart-caption"><span>Latest {samples.length} traces · oldest to newest</span><span className="legend"><i/> Error</span></div>
        <div className="plot"><div className="axis"><span>{longest.toFixed(1)} ms</span><span>0 ms</span></div>
          <div className="bars">{samples.map(t => <Link prefetch={false} href={"/traces/"+t.trace_id} key={t.trace_id}
            aria-label={`${t.root_operation ?? "Trace"} · ${t.duration_ms.toFixed(1)} ms · ${t.status} · ${t.trace_id}`}
            title={`${t.root_operation ?? t.trace_id} · ${t.duration_ms.toFixed(1)} ms · ${t.status}`}>
            <span className={t.status === "ERROR" ? "error-bar" : ""} style={{height:(longest ? 100*t.duration_ms/longest : 0)+"%"}}/>
          </Link>)}</div>
        </div>
      </>}
    </section>
    <div className="overview-lists">
      <section><div className="panel-head"><h2>Recent failed traces</h2><Link href="/?status=ERROR" aria-label="View all failed traces"><Icon name="arrow"/></Link></div>
        {!failed ? <p role="alert">Could not load failed traces.</p> : failed.items.length ? <ul className="records">{failed.items.map(t =>
          <li key={t.trace_id}><Link href={"/traces/"+t.trace_id}><span><strong>{t.root_operation ?? t.trace_id}</strong><small>{t.root_service ?? "Unknown service"}</small></span><code>{t.duration_ms.toFixed(1)} ms</code></Link></li>
        )}</ul> : <p>No failed traces.</p>}
      </section>
      <section><div className="panel-head"><h2>Recent incidents</h2><Link href="/incidents" aria-label="View all recent incidents"><Icon name="arrow"/></Link></div>
        {!incidents ? <p role="alert">Could not load recent incidents.</p> : incidents.items.length ? <ul className="records">{incidents.items.map(i =>
          <li key={i.id}><Link href={"/incidents/"+i.id}><span>{i.summary}<small>Incident <code>{i.id.slice(0,8)}</code></small></span><Icon name="arrow"/></Link></li>
        )}</ul> : <p>No saved incidents.</p>}
      </section>
    </div>
  </>;
}
