import { expect, test } from "@playwright/test";

const dashboard = process.env.TRACEFLOW_DASHBOARD_URL ?? "http://127.0.0.1:3000";

test("compare tagged gateway releases and open endpoint evidence", async ({page}) => {
  await page.goto(dashboard+"/overview");
  await page.getByRole("navigation").getByRole("link",{name:"Releases"}).click();
  await page.getByRole("combobox",{name:"Service",exact:true}).selectOption("demo-gateway");
  await page.getByRole("combobox",{name:"Baseline version"}).selectOption("demo-v1");
  await page.getByRole("combobox",{name:"Candidate version"}).selectOption("demo-v2");
  await page.getByRole("button",{name:"Compare releases"}).click();
  const row = page.getByRole("row").filter({has:page.getByRole("rowheader",{name:"POST /orders"})});
  await expect(row).toContainText("+33.33 pp");
  const links = row.getByRole("link",{name:"Span logs"});
  const candidate = await links.nth(1).getAttribute("href");
  expect(candidate).toMatch(/^\/traces\/[0-9a-f]{32}\?span=[0-9a-f]{16}#correlated-logs$/);
  await links.nth(1).click();
  await expect(page.locator("#correlated-logs")).toContainText("order request failed");
  await expect(page.locator("#correlated-logs")).not.toContainText("payment deadline exceeded");
  await page.goBack();
  await links.first().click();
  await expect(page.locator("#correlated-logs")).toContainText("order service responded");
  await page.goBack();
  await row.getByRole("link",{name:"Compare traces"}).click();
  await expect(page.getByRole("heading",{name:"Operation differences"})).toBeVisible();
});
