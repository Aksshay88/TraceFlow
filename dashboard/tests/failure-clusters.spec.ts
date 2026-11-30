import { expect, test } from "@playwright/test";

const dashboard = process.env.TRACEFLOW_DASHBOARD_URL ?? "http://127.0.0.1:3000";
const gateway = process.env.TRACEFLOW_INTEGRATION_DEMO ?? "http://127.0.0.1:8090";
const api = process.env.TRACEFLOW_INTEGRATION_QUERY_API ?? "http://127.0.0.1:8080";

test("an observed failure group opens its example trace and precisely scoped logs", async ({page, request}) => {
  const response = await request.post(gateway+"/orders", {data:{scenario:"database-failure",quantity:1}});
  expect(response.status()).toBe(503);
  const {trace_id: id} = await response.json();
  const message = "database connection or write failed";
  let spanID = "";
  await expect.poll(async () => {
    const result = await request.get(api+"/api/v1/traces/"+id+"/logs");
    if (!result.ok()) return false;
    const logs: {envelope:{body:string;span_id?:string}}[] = (await result.json()).items;
    spanID = logs.find(log => log.envelope.body === message)?.envelope.span_id ?? "";
    return /^[0-9a-f]{16}$/.test(spanID);
  }, {timeout:15000}).toBe(true);

  await expect.poll(async () => {
    const result = await request.get(api+"/api/v1/incidents/clusters");
    if (!result.ok()) return false;
    const groups: {trace_id:string; span_id:string}[] = await result.json();
    return groups.some(group => group.trace_id === id && group.span_id === spanID);
  }, {timeout:15000}).toBe(true);
  await page.goto(dashboard+"/incidents?hours=1");
  const row = page.getByRole("row").filter({hasText: "insert demo order"}).filter({hasText: message});
  await expect(row.locator("time")).toHaveCount(2);
  for (const time of await row.locator("time").all()) {
    await expect(time).toHaveAttribute("datetime", /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/);
  }
  const waterfall = "/traces/"+id+"#"+spanID;
  const spanLogs = "/traces/"+id+"?span="+spanID+"#correlated-logs";
  await expect(row.getByRole("link", {name:"Open trace",exact:true})).toHaveAttribute("href", waterfall);
  await row.getByRole("link", {name:"Open trace",exact:true}).click();
  await expect(page).toHaveURL(dashboard+waterfall);
  await expect(page.locator('[id="'+spanID+'"]')).toContainText("insert demo order");

  await page.goBack();
  await row.getByRole("link",{name:"Span logs",exact:true}).click();
  await expect(page).toHaveURL(dashboard+spanLogs);
  const logs = page.locator("#correlated-logs");
  await expect(logs).toContainText(message);
  await expect(logs).not.toContainText("order storage failed");
});
