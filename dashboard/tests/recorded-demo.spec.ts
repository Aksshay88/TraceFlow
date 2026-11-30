import { expect, test } from "@playwright/test";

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
