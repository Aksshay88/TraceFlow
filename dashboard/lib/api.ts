import { z } from "zod";

const origin = process.env.TRACEFLOW_API_URL ?? "http://127.0.0.1:8080";
export const trace = z.object({
  trace_id: z.string(), status: z.string(), root_service: z.string().nullable(),
  root_operation: z.string().nullable(), duration_ms: z.number(), span_count: z.number(),
  error_count: z.number()
});
export const page = <T extends z.ZodType>(item: T) => z.object({
  items: z.array(item), next_cursor: z.string().optional()
});
export async function api<T>(path: string, schema: z.ZodType<T>, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers);
  const token = process.env.TRACEFLOW_API_TOKEN;
  if (token) {
    const destination = new URL(origin + path);
    if (destination.protocol !== "https:" || destination.origin !== new URL(origin).origin) {
      throw new Error("Protected API access requires the configured HTTPS origin");
    }
    headers.set("Authorization", "Bearer " + token);
  }
  const response = await fetch(origin + path, {
    ...init, headers, redirect: token ? "error" : init?.redirect,
    cache: "no-store", signal: AbortSignal.timeout(8000)
  });
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    const parsed = z.object({error: z.object({message: z.string()})}).safeParse(body);
    throw new Error(parsed.success ? parsed.data.error.message : `API returned HTTP ${response.status}`);
  }
  return schema.parse(await response.json());
}

export const investigation = z.object({
  id: z.string().uuid(), trace_id: z.string(), status: z.literal("complete"),
  evidence: z.object({ evidence: z.array(z.object({
    evidence_id: z.string(), type: z.string(), observation: z.string(),
    service: z.string(), span_id: z.string().optional(), event_id: z.string().optional()
  })) }),
  report: z.object({
    title: z.string(), summary: z.string(), limitations: z.array(z.string()),
    observations: z.array(z.object({description: z.string(), evidence_ids: z.array(z.string())})),
    hypotheses: z.array(z.object({description: z.string(), confidence: z.string(), evidence_ids: z.array(z.string())})),
    timeline: z.array(z.object({evidence_id: z.string(), time_unix_nano: z.number(), type: z.string()}))
  })
});

export const graph = z.object({
  trace, graph: z.object({
    spans: z.array(z.object({
      span_id: z.string(), parent_span_id: z.string().optional(), operation: z.string(),
      kind: z.string(), service_name: z.string(), status: z.string(), start_time_unix_nano: z.number(), end_time_unix_nano: z.number()
    })),
    warnings: z.array(z.object({code:z.string(), span_id:z.string(), referenced_span_id:z.string()})),
    links: z.array(z.object({
      source_span_id:z.string(), target_in_graph:z.boolean(), target:z.object({trace_id:z.string(),span_id:z.string()})
    }))
  })
});
export const log = z.object({event_id:z.string(),service_name:z.string(),time_ns:z.number(),envelope:z.object({body:z.unknown()})});
export const traceID = /^[0-9a-f]{32}$/;
