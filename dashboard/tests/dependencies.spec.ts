import { expect, test } from "@playwright/test";

const dashboard = process.env.TRACEFLOW_DASHBOARD_URL ?? "http://127.0.0.1:3000";
const gateway = process.env.TRACEFLOW_INTEGRATION_DEMO ?? "http://127.0.0.1:8090";
const api = process.env.TRACEFLOW_INTEGRATION_QUERY_API ?? "http://127.0.0.1:8080";

test("shows observed services and opens an example span", async ({page, request}) => {
  const receipt = await request.post(gateway+"/orders", {data:{scenario:"success",quantity:1}});
  expect(receipt.status()).toBe(202);
  await expect.poll(async () => {
    const response = await request.get(api+"/api/v1/dependencies");
    if (!response.ok()) return false;
    const edges = await response.json();
    return edges.some((edge:{source:string;target:string;relation:string}) =>
      edge.source === "demo-gateway" && edge.target === "demo-order" && edge.relation === "parent");
  }, {timeout:20000}).toBe(true);
  await page.goto(dashboard+"/dependencies");
  const row = page.getByRole("row").filter({has:page.getByRole("rowheader",{name:"demo-gateway",exact:true})})
    .filter({hasText:"demo-order"}).first();
  await expect(row).toContainText("Parent to child");
  await row.getByRole("link",{name:"Open trace"}).click();
  await expect(page.getByRole("heading",{name:"Span waterfall"})).toBeVisible();
});
