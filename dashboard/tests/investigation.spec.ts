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

test("mobile overview opens a measured trace and preserves trace navigation", async ({page, request}) => {
  const receipt = await request.post(gateway+"/orders", {data:{scenario:"success", quantity:1}});
  expect(receipt.ok()).toBeTruthy();
  const {trace_id:id} = await receipt.json();
  await expect.poll(async () => (await request.get(api+"/api/v1/traces/"+id)).ok()).toBe(true);

  await page.setViewportSize({width: 390, height: 844});
  await page.goto(dashboard+"/overview");
  const nav = page.getByRole("navigation", {name:"Main"});
  await expect(nav.getByRole("link", {name:"Overview"})).toHaveAttribute("aria-current", "page");
  const sample = page.getByRole("link", {name:new RegExp(id+"$")});
  await expect(sample).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await sample.click();
  await expect(page).toHaveURL(dashboard+"/traces/"+id);
  await expect(nav.getByRole("link", {name:"Traces"})).toHaveAttribute("aria-current", "location");
  await expect(page.getByRole("heading", {name:"Span waterfall"})).toBeVisible();
});

test("trace search filters by minimum duration and clears the filter", async ({page}) => {
  await page.goto(dashboard+"/");
  await page.getByLabel("Minimum duration (ms)").fill("1000000000");
  await page.getByRole("button",{name:"Search"}).click();
  await expect(page).toHaveURL(/min_duration_ms=1000000000/);
  await expect(page.getByText("No matching traces.")).toBeVisible();
  await page.getByRole("link",{name:"Clear filters"}).click();
  await expect(page.getByLabel("Minimum duration (ms)")).toHaveValue("");
});
