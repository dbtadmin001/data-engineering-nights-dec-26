import { expect, test } from "@playwright/test";

const meta = { generated_at: "2026-07-30T12:00:00Z", data_through: new Date().toISOString(), cache_status: "MISS" };
const aircraft = { event_id: "evt-100", aircraft_id: "a1b2c3", callsign: "TEST10", event_time: new Date().toISOString(), altitude_feet: 3500, latitude: 0.3, longitude: 32.5, weather_enrichment_required: true, weather_enrichment_status: "SUCCESS" };

test.beforeEach(async ({ page }) => {
  await page.route("**/api/**", async (route) => {
    const url = route.request().url();
    let data: unknown = [];
    if (url.includes("/overview")) data = { event_count: 20, low_altitude_event_count: 8, enrichment_success_percentage: 95, airport_match_percentage: 87, p95_pipeline_latency_ms: 450, data_through: meta.data_through };
    else if (url.includes("/events/recent") || url.includes("/events/map")) data = [aircraft];
    else if (url.includes("/coverage/regions")) data = [{ region: "SUB_SAHARAN_AFRICA", aircraft_count: 2, observation_status: "LIMITED_OBSERVATIONS" }];
    else if (url.includes("/events/evt-100/trace")) data = [{ event_id: "evt-100", evidence_type: "ENRICHED", evidence_time: meta.data_through, status: "SUCCESS" }];
    else if (url.includes("/alerts")) data = [];
    await route.fulfill({ json: { data, meta, pagination: { limit: 100, offset: 0, returned: Array.isArray(data) ? data.length : 1 } } });
  });
});

test("loads overview, filters aircraft, and opens event detail", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByText("20", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Live operations" }).click();
  await page.getByRole("textbox", { name: "Aircraft" }).fill("a1b2c3");
  await page.getByRole("button", { name: /a1b2c3/ }).click();
  await expect(page.getByText("TEST10")).toBeVisible();
});

test("shows a clear degraded state when API is unavailable", async ({ page }) => {
  await page.unroute("**/api/**");
  await page.route("**/api/**", (route) => route.abort());
  await page.goto("/");
  await expect(page.getByText("API degraded").first()).toBeVisible();
});
