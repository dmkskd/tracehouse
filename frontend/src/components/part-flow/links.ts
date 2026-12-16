import type { PartFlowScope } from '@tracehouse/core';

/** Merges page for the table and hosts in scope, in a time window. */
export function mergesUrl(instances: Pick<PartFlowScope, 'host' | 'database' | 'table'>[], startMs: number, endMs: number): string {
  const params = new URLSearchParams();
  const each = (key: string, values: string[]) => [...new Set(values)].forEach(value => params.append(key, value));
  each('database', instances.map(instance => instance.database));
  each('table', instances.map(instance => instance.table));
  each('host', instances.map(instance => instance.host));
  params.set('th_from', String(startMs));
  params.set('th_to', String(endMs));
  return `/merges?${params}`;
}

/** Merges page with the merge that created `part` on `host` open. */
export function mergeDetailUrl(database: string, table: string, part: string, host: string): string {
  return `/merges?${new URLSearchParams({ md_db: database, md_tbl: table, md_part: part, md_host: host })}`;
}
