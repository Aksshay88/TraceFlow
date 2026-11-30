import Link from "next/link";
import { Icon } from "../../components/icon";
import data from "./recording.json";

type Release = { version: string; requests: number; errors: number; p95_ms: number };
type Finding = { description: string; evidence_ids: string[] };
type Recording = {
  recorded_at: string;
  endpoint: string;
  service: string;
  baseline: Release;
  candidate: Release;
  trace: {
    trace_id: string;
    root_operation: string;
    status: string;
    duration_ms: number;
    spans: { span_id: string; parent_span_id: string | null; service: string; operation: string;
      status: string; offset_ms: number; duration_ms: number }[];
    logs: { event_id: string; span_id: string | null; service: string; body: string; offset_ms: number }[];
  };
  investigation: {
    title: string; summary: string; observations: Finding[];
    hypotheses: (Finding & { confidence: string })[];
    limitations: string[];
    evidence: { evidence_id: string; type: string; service: string; observation: string;
      span_id: string | null; event_id: string | null }[];
  };
};

export type RecordedTrace = Recording["trace"];
export const recording: Recording = data;
export const ms = (value: number) => `${value.toFixed(2)} ms`;
export const rate = (release: Release) => 100 * release.errors / release.requests;

export function RecordingDate({ recordedAt = recording.recorded_at }: { recordedAt?: string }) {
  const date = new Intl.DateTimeFormat("en-GB", {
    day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit", timeZone: "UTC"
  }).format(new Date(recordedAt));
  return <p className="recording-date"><span>Read-only demo</span><time dateTime={recordedAt}>{date} UTC</time></p>;
}

export function ContinueLink({ href, children }: { href: string; children: string }) {
  return <Link className="demo-action" href={href}>{children}<Icon name="arrow"/></Link>;
}
