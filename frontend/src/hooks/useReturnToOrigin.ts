/**
 * For pages opened by a link that carries `state.from` (Analytics, Overview):
 * the origin, read once on mount because the page's own URL updates drop
 * navigation state, and a function that navigates back to it.
 */

import { useCallback, useState } from 'react';
import { useAppLocation, useNavigate } from './useAppLocation';

export interface LinkOrigin {
  path: string;
  label: string;
}

export function useReturnToOrigin() {
  const location = useAppLocation();
  const navigate = useNavigate();
  const [from] = useState(() => (location.state as { from?: LinkOrigin } | null)?.from);
  const returnToOrigin = useCallback(() => {
    if (from) navigate(from.path);
  }, [from, navigate]);
  return { from, returnToOrigin };
}

/**
 * Visit number of a page that hosts other views (Part flow inside Merges): it goes up when a link from the location
 * just left arrives, that is `state.from.path` equals the previous location. The page's own URL updates keep an older
 * `from` and keep the number. Used as a React key, each such link opens a fresh view that reads its link inputs again.
 */
export function useLinkArrival(): number {
  const location = useAppLocation();
  const here = `${location.pathname}${location.search}`;
  const from = (location.state as { from?: LinkOrigin } | null)?.from?.path;
  const [seen, setSeen] = useState({ here, visit: 0 });
  // Adjusting state while rendering: React renders again before children see the new location.
  if (seen.here !== here) setSeen({ here, visit: from === seen.here ? seen.visit + 1 : seen.visit });
  return seen.visit;
}
