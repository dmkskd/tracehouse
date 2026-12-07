import { useEffect, useRef, useState } from 'react';

export interface KeyedRequest<T> {
  /** Latest result; the previous one stays while a new key loads. */
  data: T | null;
  /** True while the result for the current key has not arrived. */
  isLoading: boolean;
  /** Error for the current key only. */
  error: Error | null;
}

/**
 * Loads once per key: a new key starts a request, a stale reply is ignored,
 * and the previous result stays on screen until the new one arrives (no
 * flicker on refresh or zoom). A null key means "nothing to load".
 * `load` is read when the request starts, so it may close over fresh values
 * that are deliberately not part of the key.
 */
export function useKeyedRequest<T>(key: string | null, load: () => Promise<T>, label: string): KeyedRequest<T> {
  const [settled, setSettled] = useState<{ key: string; data: T | null; error: Error | null } | null>(null);
  const loadRef = useRef(load);
  useEffect(() => { loadRef.current = load; });

  useEffect(() => {
    if (key == null) return;
    let cancelled = false;
    loadRef.current()
      .then(data => { if (!cancelled) setSettled({ key, data, error: null }); })
      .catch((err: unknown) => {
        if (cancelled) return;
        const error = err instanceof Error ? err : new Error(String(err));
        console.error(`[${label}] request failed`, error);
        setSettled({ key, data: null, error });
      });
    return () => { cancelled = true; };
  }, [key, label]);

  if (key == null) return { data: null, isLoading: false, error: null };
  return {
    data: settled?.data ?? null,
    isLoading: settled?.key !== key,
    error: settled?.key === key ? settled.error : null,
  };
}
