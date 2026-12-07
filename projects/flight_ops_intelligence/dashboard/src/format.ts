export const number = (value?: number | null, digits = 0) =>
  value == null ? "Unknown" : new Intl.NumberFormat("en-US", { maximumFractionDigits: digits }).format(value);
export const percent = (value?: number | null) => value == null ? "Unknown" : `${number(value, 1)}%`;
export const duration = (value?: number | null) => value == null ? "Unknown" : value >= 1000 ? `${number(value / 1000, 1)} s` : `${number(value)} ms`;
export const timestamp = (value?: string | null, local = false) => {
  if (!value) return "Unknown";
  const date = new Date(value);
  const useLocal = local || document.documentElement.dataset.time === "local";
  return Number.isNaN(date.getTime()) ? "Invalid timestamp" : useLocal ? date.toLocaleString() : date.toISOString().replace(".000Z", "Z");
};
export const isStale = (value?: string | null, thresholdMinutes = 10) =>
  !value || Date.now() - new Date(value).getTime() > thresholdMinutes * 60_000;
export const eventStatus = (event: { weather_enrichment_status?: string | null; weather_enrichment_required?: boolean; event_time?: string }) => {
  if (event.weather_enrichment_status && !["SUCCESS", "NOT_REQUIRED"].includes(event.weather_enrichment_status)) return "failure";
  if (event.weather_enrichment_required) return "required";
  return "normal";
};
