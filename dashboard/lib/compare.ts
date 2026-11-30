import type { z } from "zod";
import type { graph } from "./api";

export type Span = z.infer<typeof graph>["graph"]["spans"][number];
export type Row = {baseline?: Span; candidate?: Span};
export const duration = (span: Span) => (span.end_time_unix_nano - span.start_time_unix_nano) / 1e6;

export function change(row: Row) {
  if (!row.baseline) return "Added";
  if (!row.candidate) return "Missing";
  if (row.baseline.status !== row.candidate.status) return "Status changed";
  const before = duration(row.baseline);
  const delta = duration(row.candidate) - before;
  if (Math.abs(delta) >= Math.max(10, before * 0.25)) return delta > 0 ? "Slower" : "Faster";
  return "Unchanged";
}

function chronological(a: Span, b: Span) {
  return a.start_time_unix_nano - b.start_time_unix_nano || a.span_id.localeCompare(b.span_id);
}

function children(spans: Span[]) {
  const groups = new Map<string, Span[]>();
  for (const span of [...spans].sort(chronological)) {
    const parent = span.parent_span_id ?? "";
    const siblings = groups.get(parent);
    if (siblings) siblings.push(span);
    else groups.set(parent, [span]);
  }
  return groups;
}

function identity(span: Span) {
  return JSON.stringify([span.service_name, span.operation, span.kind]);
}

// IDs are local to a run. Match only under already matched parents, in sibling start order.
export function compareSpans(baseline: Span[], candidate: Span[]) {
  const left = children(baseline), right = children(candidate);
  const parents = [["", ""]];
  const pairs = new Map<string, Span>();
  for (let i = 0; i < parents.length; i++) {
    const [a, b] = parents[i];
    const byOperation = new Map<string, Span[]>();
    for (const span of left.get(a) ?? []) {
      const key = identity(span);
      const bucket = byOperation.get(key);
      if (bucket) bucket.push(span);
      else byOperation.set(key, [span]);
    }
    for (const span of right.get(b) ?? []) {
      const match = byOperation.get(identity(span))?.shift();
      if (match) {
        pairs.set(span.span_id, match);
        parents.push([match.span_id, span.span_id]);
      }
    }
  }
  const matched = new Set([...pairs.values()].map(span => span.span_id));
  const rows: Row[] = [...candidate].sort(chronological).map(span => ({baseline:pairs.get(span.span_id), candidate:span}));
  rows.push(...baseline.filter(span => !matched.has(span.span_id)).sort(chronological).map(span => ({baseline:span})));
  // Additions are observable at start. Status and final duration are known at completion.
  let first: Row | undefined;
  let timestamp = Infinity;
  for (const row of rows) {
    if (!row.candidate || change(row) === "Unchanged") continue;
    const observed = row.baseline ? row.candidate.end_time_unix_nano : row.candidate.start_time_unix_nano;
    if (observed < timestamp) {
      first = row;
      timestamp = observed;
    }
  }
  return {rows, first};
}
