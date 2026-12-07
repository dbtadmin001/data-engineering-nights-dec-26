import { useCallback, useEffect, useRef, useState } from "react";

export function useApi<T>(loader: (signal: AbortSignal) => Promise<T>, intervalMs = 0, paused = false, refreshKey = "") {
  const [data, setData] = useState<T>();
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const [lastUpdatedAt, setLastUpdatedAt] = useState<number>();
  const loaderRef = useRef(loader);
  const inFlightRef = useRef<AbortController | undefined>(undefined);
  loaderRef.current = loader;
  const refresh = useCallback(() => {
    // A slow analytical query must finish or hit its timeout before another
    // interval refresh starts. Overlapping requests amplify load and can make
    // an otherwise healthy single-node Trino service appear unavailable.
    if (inFlightRef.current) return () => undefined;
    const controller = new AbortController();
    inFlightRef.current = controller;
    setLoading((current) => data === undefined ? true : current);
    loaderRef.current(controller.signal).then((value) => {
      setData(value); setError(""); setLoading(false); setLastUpdatedAt(Date.now());
    }).catch((reason) => {
      if (reason.name !== "AbortError") { setError(reason.message || "API unavailable"); setLoading(false); }
    }).finally(() => {
      if (inFlightRef.current === controller) inFlightRef.current = undefined;
    });
    return () => {
      controller.abort();
      if (inFlightRef.current === controller) inFlightRef.current = undefined;
    };
  }, [data]);
  useEffect(() => {
    const cancel = refresh();
    if (!intervalMs || paused) return cancel;
    const timer = window.setInterval(refresh, Math.max(intervalMs, 5000));
    return () => { cancel(); window.clearInterval(timer); };
  // refresh is intentionally excluded to avoid resetting the interval after each response.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [intervalMs, paused, refreshKey]);
  return { data, error, loading, refresh, lastUpdatedAt };
}
