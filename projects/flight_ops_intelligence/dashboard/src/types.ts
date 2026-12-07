export type Meta = { generated_at: string; data_through?: string | null; cache_status: string };
export type Collection<T> = { data: T[]; meta: Meta; pagination?: { limit: number; offset: number; returned: number } };
export type ObjectResult<T> = { data: T; meta: Meta };

export type FlightEvent = {
  event_id: string; aircraft_id: string; callsign?: string | null; event_time: string;
  source?: string | null;
  altitude_feet?: number | null; latitude?: number | null; longitude?: number | null;
  nearest_airport_code?: string | null; nearest_airport_name?: string | null;
  nearest_airport_distance_km?: number | null; wind_speed?: number | null;
  weather_enrichment_status?: string | null; weather_enrichment_required?: boolean;
  rule_reason?: string | null; airport_match_status?: string | null;
  pipeline_latency_ms?: number | null;
};
export type RegionalCoverage = {
  region: string; aircraft_count: number; data_through?: string | null;
  observation_status: "OBSERVED" | "SPARSE" | "LIMITED_OBSERVATIONS";
};
export type Alert = FlightEvent & { alert_class: string; alert_reason?: string; rule_reason?: string };
export type Overview = {
  event_count?: number; low_altitude_event_count?: number; enrichment_success_percentage?: number | null;
  airport_match_percentage?: number | null; p95_pipeline_latency_ms?: number | null; data_through?: string | null;
};
export type Trace = {
  event_id: string; evidence_type: string; evidence_time?: string; status?: string;
  error_code?: string | null; error_message?: string | null; rule_id?: string | null;
  rule_version?: string | null; rule_reason?: string | null; pipeline_version?: string | null;
  schema_version?: number | null;
};
