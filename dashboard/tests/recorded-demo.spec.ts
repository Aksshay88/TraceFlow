import { expect, test } from "@playwright/test";
import failureRecording from "../app/demo/groups.json";

const dashboard = process.env.TRACEFLOW_DASHBOARD_URL ?? "http://127.0.0.1:3000";

test("a signed-out visitor follows a recorded regression to its failed span and saved evidence", async ({page}) => {
  const response = await page.goto(dashboard+"/demo");
  expect(response?.status()).toBe(200);
  await expect(page.getByRole("heading", {level:1, name:"Checkout release regression"})).toBeVisible();
  const candidate = page.getByRole("row", {name:/recorded-v2/});
  await expect(candidate.getByRole("cell")).toHaveText(["3", "1", "33.33%"]);
  await page.getByRole("link", {name:"Open failed trace"}).click();
  await expect(page).toHaveURL(dashboard+"/demo/trace");
  await expect(page.getByRole("heading", {name:"Span waterfall"})).toBeVisible();
  await expect(page.getByRole("heading", {name:"Correlated logs"})).toBeVisible();
  await expect(page.getByText("payment deadline exceeded", {exact:true}).first()).toBeVisible();

  await page.getByRole("link", {name:"Open saved investigation"}).click();
  await expect(page).toHaveURL(dashboard+"/demo/investigation");
  await expect(page.getByRole("heading", {level:1, name:"Saved investigation"})).toBeVisible();
  const citation = page.locator('main a[href^="#ev-"]').first();
  const evidence = await citation.getAttribute("href");
  expect(evidence).toMatch(/^#ev-[a-z0-9]+$/);
  await citation.focus();
  await page.keyboard.press("Enter");
  await expect(page.locator(evidence!)).toBeInViewport();

  const source = page.locator(evidence!).getByRole("link", {name:"Open source span"});
  const sourceHref = await source.getAttribute("href");
  expect(sourceHref).toMatch(/^\/demo\/trace#span-[a-f0-9]{16}$/);
  await source.click();
  await expect(page).toHaveURL(dashboard+sourceHref);
  await expect(page.locator(new URL(page.url()).hash)).toBeInViewport();
});

test("a signed-out visitor can inspect every recorded failure group and its span logs", async ({page}) => {
  const blockedRequests: string[] = [];
  await page.route("**/*", async route => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.origin !== new URL(dashboard).origin || url.pathname.startsWith("/api/") ||
        !["GET", "HEAD"].includes(request.method())) {
      blockedRequests.push(request.method()+" "+url.pathname);
      await route.abort();
    } else {
      await route.continue();
    }
  });

  const listURL = dashboard+"/demo/failures";
  expect((await page.goto(listURL))?.status()).toBe(200);
  const table = page.getByRole("table", {name:"Recorded failure groups"});
  await expect(table.locator("tbody tr")).toHaveCount(failureRecording.groups.length);
  // Two injected deadline failures and one unavailable response were captured in this run.
  expect(Object.fromEntries(failureRecording.groups.map(g => [g.error_value, g.trace_count]))).toEqual({
    CANCELLED: 2, UNAVAILABLE: 1
  });
  const countColumn = (await table.getByRole("columnheader").allTextContents()).indexOf("Distinct traces");
  expect(countColumn).toBeGreaterThanOrEqual(0);

  for (const group of failureRecording.groups) {
    const example = failureRecording.traces.find(t => t.trace_id === group.trace_id);
    if (!example) throw new Error("Missing recorded example for " + group.error_value);
    const tracePath = "/demo/failures/" + group.trace_id;
    const spanHash = "#span-" + group.span_id;
    const logsHash = "#logs-" + group.span_id;
    const row = table.getByRole("row").filter({has:page.locator('a[href="'+tracePath+spanHash+'"]')});
    await expect(row).toContainText(group.service);
    await expect(row).toContainText(group.operation);
    await expect(row).toContainText(group.error_value);
    await expect(row.locator("th,td").nth(countColumn)).toHaveText(String(group.trace_count));
    await expect(row.locator("time")).toHaveCount(2);
    await expect(row.locator("time").nth(0)).toHaveAttribute("datetime",group.first_seen);
    await expect(row.locator("time").nth(1)).toHaveAttribute("datetime",group.last_seen);
    await row.getByRole("link", {name:"Open trace", exact:true}).click();
    await expect(page).toHaveURL(dashboard+tracePath+spanHash);
    await expect(page.locator(spanHash)).toContainText(group.operation);
    await expect(page.locator(spanHash)).toContainText(group.service);

    await page.goBack();
    await row.getByRole("link", {name:"Span logs", exact:true}).click();
    await expect(page).toHaveURL(dashboard+tracePath+logsHash);
    const logs = page.locator(logsHash);
    await expect(logs).toBeInViewport();
    const expected = example.logs.filter(log => log.span_id === group.span_id).map(log => log.body);
    expect(expected.length).toBeGreaterThan(0);
    for (const body of expected) await expect(logs).toContainText(body);
    for (const log of example.logs.filter(log => !expected.includes(log.body))) {
      await expect(logs).not.toContainText(log.body);
    }
    await page.goBack();
  }
  expect(blockedRequests).toEqual([]);
});
