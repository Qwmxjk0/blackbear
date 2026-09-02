import { useEffect, useRef, useState } from "react";

type EvidenceReply<T> = { data: T; generatedAt: string; freshUntil?: string | null };
type CachedEvidence<T> = EvidenceReply<T> & { key: string; received: number; wallReceived: number; serverAt: number; validFor: number };
const REFRESH_MS = 15_000;
const REQUEST_TIMEOUT_MS = 10_000;

// Local expiry is independent of the network. A hung refresh cannot extend evidence.
export function useEvidencePoll<T>(key: string, load: (signal: AbortSignal) => Promise<EvidenceReply<T>>) {
  const loader = useRef(load);
  loader.current = load;
  const [cached, setCached] = useState<CachedEvidence<T> | null>(null);
  const [failure, setFailure] = useState<{ key: string; error: unknown } | null>(null);
  const [tick, setTick] = useState(0);
  const refresh = useRef<() => void>(() => {});
  useEffect(() => {
    let stopped = false;
    let active: AbortController | null = null;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const poll = async () => {
      if (stopped || active) return;
      clearTimeout(timer);
      const controller = new AbortController();
      active = controller;
      const started = performance.now();
      const deadline = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
      try {
        const reply = await loader.current(controller.signal);
        if (stopped || controller.signal.aborted) return;
        const received = performance.now();
        // Subtract the entire request duration, conservatively accounting for transit.
        const wallReceived = Date.now();
        setCached((previous) => {
          const previousNow = previous?.key === key ? previous.serverAt + Math.max(received - previous.received, wallReceived - previous.wallReceived, 0) : -Infinity;
          const serverAt = Math.max(Date.parse(reply.generatedAt) + (received - started), previousNow);
          const lifetime = Date.parse(reply.freshUntil ?? "") - serverAt;
          return { ...reply, key, received, wallReceived, serverAt, validFor: Number.isFinite(lifetime) ? Math.max(0, Math.min(lifetime, REFRESH_MS * 2)) : 0 };
        });
        setFailure(null);
      } catch (error) {
        if (!stopped) setFailure({ key, error });
      } finally {
        clearTimeout(deadline);
        active = null;
        if (!stopped) timer = setTimeout(() => void poll(), REFRESH_MS);
      }
    };
    const revalidate = () => { void poll(); };
    refresh.current = revalidate;
    void poll();
    const clock = setInterval(() => setTick((value) => value + 1), 1_000);
    window.addEventListener("focus", revalidate);
    window.addEventListener("online", revalidate);
    return () => {
      stopped = true;
      active?.abort();
      clearTimeout(timer);
      clearInterval(clock);
      window.removeEventListener("focus", revalidate);
      window.removeEventListener("online", revalidate);
    };
  }, [key]);
  void tick;
  const matching = cached?.key === key ? cached : null;
  const elapsed = matching ? Math.max(performance.now() - matching.received, Date.now() - matching.wallReceived, 0) : 0;
  const current = !!matching && failure?.key !== key && elapsed < matching.validFor;
  return { data: matching?.data ?? null, current, error: failure?.key === key ? failure.error : null,
    // Server-based clock avoids extending validity when the browser's wall clock is behind.
    serverNow: matching ? matching.serverAt + elapsed : Infinity,
    refresh: () => refresh.current() };
}
