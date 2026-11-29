import { expect, test } from "@playwright/test";

const dashboard = process.env.TRACEFLOW_DASHBOARD_URL ?? "http://127.0.0.1:3000";
const gateway = process.env.TRACEFLOW_INTEGRATION_DEMO ?? "http://127.0.0.1:8090";
const api = process.env.TRACEFLOW_INTEGRATION_QUERY_API ?? "http://127.0.0.1:8080";

test("a payment timeout produces a report with a keyboard-accessible citation", async ({page, request}) => {
  const receipt = await request.post(gateway+"/orders", {data:{scenario:"payment-timeout", quantity:1}});
  expect(receipt.status()).toBe(504);
  const {trace_id:id} = await receipt.json();
  expect(id).toMatch(/^[0-9a-f]{32}$/);
  await expect.poll(async () => {
    const logs = await request.get(api+"/api/v1/traces/"+id+"/logs");
    return logs.ok() && (await logs.json()).items.length > 0;
  }).toBe(true);
  await page.goto(dashboard+"/?status=ERROR");
  await page.locator('a[href="/traces/'+id+'"]').click();
  await expect(page.getByRole("heading",{name:"Span waterfall"})).toBeVisible();
  await expect(page.getByRole("heading",{name:"Correlated logs"})).toBeVisible();
  await page.getByRole("button",{name:"Investigate trace"}).click();
  await expect(page).toHaveURL(/\/incidents\/[0-9a-f-]{36}$/);
  await expect(page.getByRole("heading",{name:"Evidence",exact:true})).toBeVisible();
  await expect(page.getByRole("heading",{level:1})).toContainText("failed spans");
  const citation = page.getByRole("link",{name:/\[ev-/}).first();
  const anchor = await citation.getAttribute("href");
  expect(anchor).toMatch(/^#ev-/);
  await citation.focus();
  await page.keyboard.press("Enter");
  await expect(page.locator(anchor!)).toBeVisible();
  await expect(page).toHaveURL(new RegExp(anchor!+"$"));
  const incidentPath = new URL(page.url()).pathname;
  await page.getByRole("navigation").getByRole("link", {name:"Incidents"}).click();
  await expect(page.locator('a[href="'+incidentPath+'"]')).toBeVisible();
  await page.getByRole("navigation").getByRole("link", {name:"Overview"}).click();
  await expect(page.getByRole("heading", {name:"Recent incidents"})).toBeVisible();
  await expect(page.locator('a[href="'+incidentPath+'"]')).toBeVisible();
});
