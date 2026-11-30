import { expect, test } from "@playwright/test";

const dashboard = process.env.TRACEFLOW_DASHBOARD_URL ?? "http://127.0.0.1:3000";
const gateway = process.env.TRACEFLOW_INTEGRATION_DEMO ?? "http://127.0.0.1:8090";
const api = process.env.TRACEFLOW_INTEGRATION_QUERY_API ?? "http://127.0.0.1:8080";

test("service health links a failed request to its trace", async ({page,request}) => {
  const response = await request.post(gateway+"/orders", {data:{scenario:"payment-timeout",quantity:1}});
  expect(response.status()).toBe(504);
  const {trace_id:id} = await response.json();
  await expect.poll(async () => {
    const result = await request.get(api+"/api/v1/services/demo-gateway/summary");
    return result.ok() && (await result.json()).recent_failures.some((failure:{trace_id:string}) => failure.trace_id === id);
  }, {timeout:15000}).toBe(true);
  await page.goto(dashboard+"/services?service=demo-gateway");
  const details = page.locator("#service-details");
  await expect(details.getByRole("heading",{name:"demo-gateway"})).toBeVisible();
  await expect(details).toContainText("Failed traces");
  await expect(details).toContainText("p95 duration");
  await details.getByRole("link",{name:new RegExp(id)}).click();
  await expect(page).toHaveURL(dashboard+"/traces/"+id);
  await expect(page.getByRole("heading",{name:"Span waterfall"})).toBeVisible();
});
