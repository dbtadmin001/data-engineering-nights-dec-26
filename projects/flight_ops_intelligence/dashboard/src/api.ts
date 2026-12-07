import type { Collection, ObjectResult } from "./types";

const BASE_URL = (import.meta.env.VITE_FLIGHT_API_URL || "").replace(/\/$/, "");
// Match the FastAPI/Trino query budget. Iceberg planning can legitimately take
// more than ten seconds as the table grows; aborting earlier only leaves an
// orphaned Trino query while the browser starts another refresh.
const TIMEOUT_MS = Number(import.meta.env.VITE_API_TIMEOUT_MS || 30000);

export class ApiError extends Error {
  constructor(public status: number, message: string) { super(message); }
}

export function queryString(values: Record<string, string | number | undefined>) {
  const params = new URLSearchParams();
  Object.entries(values).forEach(([key, value]) => {
    if (value !== undefined && value !== "") params.set(key, String(value));
  });
  return params.toString();
}

export async function request<T>(path: string, signal?: AbortSignal, retries = 1): Promise<T> {
  const timeout = AbortSignal.timeout(TIMEOUT_MS);
  const combined = signal ? AbortSignal.any([signal, timeout]) : timeout;
  const started = performance.now();
  try {
    const response = await fetch(`${BASE_URL}${path}`, { signal: combined, headers: { Accept: "application/json" } });
    if (!response.ok) {
      if (retries && [502, 503, 504].includes(response.status)) return request<T>(path, signal, retries - 1);
      const body = await response.json().catch(() => ({}));
      throw new ApiError(response.status, body.message || `API request failed (${response.status})`);
    }
    return await response.json() as T;
  } catch (error) {
    if (retries && error instanceof TypeError) return request<T>(path, signal, retries - 1);
    throw error;
  } finally {
    console.info("api_timing", { endpoint: path.split("?")[0], duration_ms: Math.round(performance.now() - started) });
  }
}

export const api = {
  object: <T>(path: string, signal?: AbortSignal) => request<ObjectResult<T>>(path, signal),
  collection: <T>(path: string, signal?: AbortSignal) => request<Collection<T>>(path, signal),
};
