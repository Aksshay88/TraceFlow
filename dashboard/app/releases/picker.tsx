"use client";

import { useState } from "react";

type Version = {service:string; version:string};

export function ReleasePicker({versions, initial, hours, end}: {
  versions:Version[]; initial:{service:string; baseline:string; candidate:string}; hours:string; end?:string;
}) {
  const [service,setService] = useState(initial.service);
  const [baseline,setBaseline] = useState(initial.baseline);
  const [candidate,setCandidate] = useState(initial.candidate);
  const services = [...new Set(versions.map(v => v.service))];
  const choices = versions.filter(v => v.service === service).map(v => v.version);
  return <form action="/releases" className="filters">
    <input type="hidden" name="hours" value={hours}/>{end && <input type="hidden" name="end" value={end}/>}
    <label>Service<select name="service" value={service} onChange={e => {
      setService(e.target.value); setBaseline(""); setCandidate("");
    }} required><option value="">Select service</option>{services.map(s => <option key={s}>{s}</option>)}</select></label>
    <label>Baseline version<select required name="baseline" value={baseline} onChange={e => setBaseline(e.target.value)}>
      <option value="">Select baseline</option>{choices.map(v => <option key={v} disabled={v===candidate}>{v}</option>)}</select></label>
    <label>Candidate version<select required name="candidate" value={candidate} onChange={e => setCandidate(e.target.value)}>
      <option value="">Select candidate</option>{choices.map(v => <option key={v} disabled={v===baseline}>{v}</option>)}</select></label>
    <button disabled={!baseline || !candidate || baseline===candidate}>Compare releases</button>
  </form>;
}
