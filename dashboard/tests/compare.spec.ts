import { expect, test } from "@playwright/test";
import { compareSpans, change, type Span } from "../lib/compare";

function span(id:string, operation:string, start:number, end:number, parent?:string, status="UNSET"):Span {
  return {span_id:id, parent_span_id:parent, service_name:"app", kind:"INTERNAL", operation,
    start_time_unix_nano:start*1e6, end_time_unix_nano:end*1e6, status};
}

test("pairs repeated siblings under matching parents and ranks by observed completion", () => {
  const a = [span("1","root",0,60),span("2","read",2,20,"1"),span("3","read",21,40,"1")];
  const b = [span("z","read",121,141,"x","ERROR"),span("x","root",100,160,undefined,"ERROR"),span("y","read",102,120,"x")];
  const {rows,first} = compareSpans(a,b);
  expect(first?.baseline?.span_id).toBe("3");
  expect(first?.candidate?.span_id).toBe("z");
  expect(rows.map(change)).toEqual(["Status changed","Unchanged","Status changed"]);
});

test("preserves unmatched calls and applies both duration thresholds", () => {
  const a = [span("1","root",0,100),span("2","query",1,10,"1")];
  const b = [span("a","root",1000,1115),span("b","query",1001,1021,"a"),span("c","query",1022,1024,"missing")];
  const {rows,first} = compareSpans(a,b);
  expect(rows.map(change)).toEqual(["Unchanged","Slower","Added"]);
  expect(first?.candidate?.span_id).toBe("b");
  const absent = compareSpans(a,[b[0]]);
  expect(absent.rows.map(change)).toEqual(["Unchanged","Missing"]);
  expect(absent.first).toBeUndefined();
});

const dashboard = process.env.TRACEFLOW_DASHBOARD_URL ?? "http://127.0.0.1:3000";
const gateway = process.env.TRACEFLOW_INTEGRATION_DEMO ?? "http://127.0.0.1:8090";
const api = process.env.TRACEFLOW_INTEGRATION_QUERY_API ?? "http://127.0.0.1:8080";

test("compares two exported orders and opens exact payment span logs", async ({page,request}) => {
  const ids:string[] = [];
  for (const [scenario,status] of [["success",202],["payment-unavailable",502]] as const) {
    const receipt = await request.post(gateway+"/orders",{data:{scenario,quantity:1}});
    expect(receipt.status()).toBe(status);
    const {trace_id:id} = await receipt.json();
    ids.push(id);
    await expect.poll(async () => {
      const result = await request.get(api+"/api/v1/traces/"+id+"/logs");
      return result.ok() && (await result.json()).items.some((row:{service_name:string}) => row.service_name === "demo-payment");
    }, {timeout:15000}).toBe(true);
  }
  await page.goto(dashboard+"/traces/"+ids[1]);
  await page.getByRole("link",{name:"Compare this trace"}).click();
  await expect(page.getByLabel("Comparison trace")).toHaveValue(ids[1]);
  await page.getByLabel("Baseline trace").fill(ids[0]);
  await page.getByRole("button",{name:"Compare runs"}).click();
  await expect(page.getByRole("heading",{name:"First observed change"})).toBeVisible();
  await page.getByRole("link",{name:"Inspect first change logs"}).click();
  await expect(page).toHaveURL(/#operation-logs$/);
  await page.getByRole("link",{name:/Inspect logs for demo-payment .*Payment\/Charge/}).click();
  const logs = page.locator("#operation-logs");
  const baselineLogs = logs.locator(".log-pair > div").filter({has:page.getByRole("heading",{name:"Baseline",exact:true})});
  const comparisonLogs = logs.locator(".log-pair > div").filter({has:page.getByRole("heading",{name:"Comparison",exact:true})});
  await expect(baselineLogs).toContainText("payment approved");
  await expect(comparisonLogs).toContainText("payment service unavailable");
  await expect(logs).not.toContainText("order accepted");
  console.info("Verified comparison", dashboard+"/compare?baseline="+ids[0]+"&candidate="+ids[1]);
});

test("rejects comparing a trace with itself", async ({page}) => {
  const id = "1".repeat(32);
  await page.goto(dashboard+"/compare?baseline="+id+"&candidate="+id);
  await expect(page.getByRole("main").getByRole("alert")).toContainText("distinct");
});
