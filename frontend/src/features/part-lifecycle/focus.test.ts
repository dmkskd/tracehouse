import { describe, expect, it } from 'vitest';
import { chooseFocus, measureInstances } from './focus';
const scope = (host: string) => ({ host, database: 'app', table: 'events', uuid: host, engine: 'MergeTree' });
describe('automatic lifecycle focus', () => {
  it('prioritizes observed failures over a larger healthy partition', () => {
    const focus = chooseFocus([
      { scope: scope('a'), failures: 0, parts: 2000, busiest: { parts: 2000 } },
      { scope: scope('b'), failures: 3, parts: 5, busiest: { parts: 5 } },
    ]);
    expect(focus?.scope.host).toBe('b');
    expect(focus?.reason).toContain('3 recorded failed');
  });
  it('uses partition counts as a neutral fallback, not a warning', () => {
    expect(chooseFocus([{ scope: scope('a'), failures: 0, parts: 100, busiest: { parts: 100 } }])?.reason).toContain('not a limit warning');
  });
  it('keeps unavailable comparison data distinct from no failures', () => {
    const measurements = measureInstances([scope('a')], null, [], []);
    expect(measurements[0].failures).toBeNull();
    expect(measurements[0].parts).toBeNull();
    expect(chooseFocus(measurements)?.reason).toContain('unavailable');
    expect(chooseFocus([{ scope: scope('b'), failures: null, parts: 3, busiest: { parts: 3 } }])?.reason).not.toContain('No recorded failures');
  });
  it('uses a stable tie-break and handles an empty table scope', () => {
    const measurements = ['b', 'a'].map(host => ({ scope: scope(host), failures: 0, parts: 5, busiest: { parts: 5 } }));
    expect(chooseFocus(measurements)?.scope.host).toBe('a');
    expect(chooseFocus([])).toBeNull();
  });
});
