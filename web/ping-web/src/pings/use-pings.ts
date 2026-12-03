import { useCallback, useEffect, useState } from 'react';
import { listPings, type Ping, type PingStatus } from './pings.api';

export interface UsePingsResult {
  /** null until the first response for the current filter arrives. */
  pings: Ping[] | null;
  error: string | null;
  /** Fetches now, without waiting for the next cycle (e.g. right after creating a ping). */
  refresh: () => void;
}

interface Loaded {
  status: PingStatus | undefined;
  pings: Ping[];
}

/**
 * Lists pings via GET /pings and repeats the request every `intervalMs`.
 * The front end doesn't talk to Kafka: it observes the effect of PongValidated in the ping database.
 *
 * - chained setTimeout, not setInterval: the next request only goes out after the previous one answered.
 * - AbortController: changing the filter or unmounting cancels the in-flight request, so a
 *   stale response never overwrites a fresh one.
 * - Errors don't stop polling: if ping is down, the list comes back on its own once it is up.
 */
export function usePings(status: PingStatus | undefined, intervalMs: number): UsePingsResult {
  const [loaded, setLoaded] = useState<Loaded | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [reloadToken, setReloadToken] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;

    const tick = async (): Promise<void> => {
      try {
        const pings = await listPings(status, controller.signal);
        if (controller.signal.aborted) return;
        setLoaded({ status, pings });
        setError(null);
      } catch (err) {
        if (controller.signal.aborted) return;
        setError(err instanceof Error ? err.message : String(err));
      }
      timer = setTimeout(() => void tick(), intervalMs);
    };

    void tick();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [status, intervalMs, reloadToken]);

  const refresh = useCallback(() => setReloadToken((n) => n + 1), []);

  // A list from another filter is not valid for this one: show "loading" until the right response arrives.
  const pings = loaded && loaded.status === status ? loaded.pings : null;
  return { pings, error, refresh };
}