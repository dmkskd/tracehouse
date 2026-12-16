import { describe, expect, it } from 'vitest';
import { mergeDetailUrl, mergesUrl } from '../links';

describe('Merges link', () => {
  it('filters table, hosts and window', () => {
    const p = new URL(mergesUrl([
      { host: 'replica-a', database: 'db', table: 'events_local' },
      { host: 'replica-b', database: 'db', table: 'events_local' },
    ], 1000, 61000), 'http://x').searchParams;
    expect(p.getAll('database')).toEqual(['db']);
    expect(p.getAll('table')).toEqual(['events_local']);
    expect(p.getAll('host')).toEqual(['replica-a', 'replica-b']);
    expect([p.get('th_from'), p.get('th_to')]).toEqual(['1000', '61000']);
  });
  it('opens one merge by part and host', () => {
    const p = new URL(mergeDetailUrl('db', 'events_local', '202602_0_142_3', 'replica-a'), 'http://x').searchParams;
    expect(Object.fromEntries(p)).toEqual({ md_db: 'db', md_tbl: 'events_local', md_part: '202602_0_142_3', md_host: 'replica-a' });
  });
});
