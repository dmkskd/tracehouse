import { num, type Row, type Scope } from './model';
import { instanceKey } from './topology';

export interface InstanceMeasurement { scope: Scope; parts: number | null; busiest: Row | null; failures: number | null }
export interface SceneScope { key: string; label: string; instances: InstanceMeasurement[] }
const matches = (row: Row, scope: Scope) => row.host === scope.host && row.database === scope.database && row.table === scope.table;
export function measureInstances(scopes: Scope[], coverage: Row[] | null, parts: Row[] | null, activity: Row[] | null): InstanceMeasurement[] {
  return scopes.map(scope => {
    const covered = coverage?.some(row => matches(row, scope) && row.instance_uuid === scope.uuid);
    const partitionRows = covered && parts ? parts.filter(row => matches(row, scope)) : null;
    const work = activity && covered ? activity.find(row => matches(row, scope)) : undefined;
    return { scope,
      parts: partitionRows ? partitionRows.reduce((sum, row) => sum + num(row.parts), 0) : null,
      busiest: partitionRows?.reduce<Row | null>((worst, row) => !worst || num(row.parts) > num(worst.parts) ? row : worst, null) ?? null,
      failures: activity && covered ? num(work?.failed) + num(work?.mutation_failed) : null,
    };
  });
}
export function chooseFocus(measurements: InstanceMeasurement[]) {
  const ranked = [...measurements].sort((a, b) =>
    (b.failures ?? -1) - (a.failures ?? -1) ||
    (b.busiest ? num(b.busiest.parts) : -1) - (a.busiest ? num(a.busiest.parts) : -1) ||
    instanceKey(a.scope).localeCompare(instanceKey(b.scope)));
  const first = ranked[0];
  if (!first) return null;
  const reason = first.failures && first.failures > 0
    ? `${first.failures} recorded failed merge/mutation attempts — highest observed count in this interval.`
    : first.busiest
      ? `${first.failures === null ? 'Failure comparison unavailable.' : 'No recorded failures on this instance.'} Its busiest partition has ${num(first.busiest.parts).toLocaleString()} active parts — highest observed partition count, not a limit warning.`
      : 'Comparison measurements are unavailable. Showing a discovered instance; no pressure diagnosis is inferred.';
  return { scope: first.scope, reason };
}
