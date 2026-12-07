import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";

const meta = { generated_at: "2026-07-30T12:00:00Z", data_through: "2026-07-30T12:00:00Z", cache_status: "MISS" };
const event = { event_id: "evt-1", aircraft_id: "abc123", callsign: "OPS01", event_time: new Date().toISOString(), altitude_feet: 4200, latitude: 1, longitude: 32, nearest_airport_code: "HUEN", nearest_airport_distance_km: 12, wind_speed: 6, weather_enrichment_status: "SUCCESS", weather_enrichment_required: true, rule_reason: "ALTITUDE_BELOW_THRESHOLD" };

beforeEach(() => {
  location.hash = "";
  vi.stubGlobal("fetch", vi.fn(async (input: string) => {
    const path = String(input);
    let data: unknown = [];
    if (path.includes("/overview")) data = { event_count: 9, low_altitude_event_count: 4, enrichment_success_percentage: 98, airport_match_percentage: 90, p95_pipeline_latency_ms: 1200, data_through: new Date().toISOString() };
    if (path.includes("/events/recent") || path.includes("/events/map")) data = [event];
    if (path.includes("/coverage/regions")) data = [{ region: "SUB_SAHARAN_AFRICA", aircraft_count: 2, observation_status: "LIMITED_OBSERVATIONS" }];
    if (path.includes("/alerts")) data = [{ ...event, alert_class: "LOW_ALTITUDE_HIGH_WIND", alert_reason: "Demonstration reason" }];
    if (path.includes("/metrics/service")) data = { requests_total: 5, trino_timeouts: 0 };
    return { ok: true, status: 200, json: async () => ({ data, meta, pagination: { limit: 100, offset: 0, returned: Array.isArray(data) ? data.length : 1 } }) };
  }));
});

describe("dashboard states", () => {
  it("reconciles overview metrics and separates service from infrastructure telemetry", async () => {
    render(<App />);
    expect(await screen.findByText("9")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Pipeline health" }));
    expect(await screen.findByText("API requests")).toBeInTheDocument();
    expect(screen.getByText("Infrastructure telemetry")).toBeInTheDocument();
    expect(screen.getByText(/remain available in Grafana/)).toBeInTheDocument();
  });

  it("filters and selects a live aircraft", async () => {
    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Live operations" }));
    const marker = await screen.findByRole("button", { name: /abc123/ });
    fireEvent.click(marker);
    expect(screen.getByText("OPS01")).toBeInTheDocument();
    fireEvent.change(screen.getByLabelText("Aircraft"), { target: { value: "abc123" } });
    await waitFor(() => expect(location.search).toContain("aircraft=abc123"));
  });

  it("renders explainable alerts and API degradation", async () => {
    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Alerts" }));
    expect(await screen.findByText("LOW_ALTITUDE_HIGH_WIND")).toBeInTheDocument();
    expect(screen.getByText(/not certified aviation-safety/)).toBeInTheDocument();
  });
});
