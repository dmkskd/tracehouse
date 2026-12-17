/** Display formatting for Part flow. */
export const countLabel = (value: number) => value.toLocaleString(undefined, { maximumFractionDigits: 0 });
export function bytesLabel(value: number): string {
  if (!value) return '0 B';
  const power = Math.min(4, Math.max(0, Math.floor(Math.log(value) / Math.log(1024))));
  return `${(value / 1024 ** power).toLocaleString(undefined, { maximumFractionDigits: 1 })} ${['B', 'KiB', 'MiB', 'GiB', 'TiB'][power]}`;
}
/** Parts per minute: one decimal under 10. */
export const rateLabel = (value: number | null) => value === null ? '—' : value === 0 ? '0' : value < 10 ? value.toFixed(1) : countLabel(Math.round(value));
/** A signed rate per hour: one decimal under 10. */
export const perHourLabel = (value: number) => `${value > 0 ? '+' : value < 0 ? '−' : ''}${rateLabel(Math.abs(value))}/h`;
/** A signed count: +9, −16, 0. */
export const signedCount = (value: number) => `${value > 0 ? '+' : value < 0 ? '−' : ''}${countLabel(Math.abs(Math.round(value)))}`;
/** Hours ahead: minutes under an hour, hours under two days, then days. */
export const aheadLabel = (hours: number) => hours < 1 ? `${Math.max(1, Math.round(hours * 60))} min` : hours < 48 ? `${Math.round(hours)} h` : `${countLabel(Math.round(hours / 24))} d`;
/** Local wall-clock time, hours and minutes. */
export const clock = (ms: number) => new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
/** A column's time: one minute, or the first and last minute of a bucket. */
export const columnTimeLabel = (column: { startMs: number; endMs: number }) => column.startMs === column.endMs ? clock(column.startMs) : `${clock(column.startMs)}–${clock(column.endMs)}`;
