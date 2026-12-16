/** Display formatting for Part flow. */
export const countLabel = (value: number) => value.toLocaleString(undefined, { maximumFractionDigits: 0 });
export function bytesLabel(value: number): string {
  if (!value) return '0 B';
  const power = Math.min(4, Math.max(0, Math.floor(Math.log(value) / Math.log(1024))));
  return `${(value / 1024 ** power).toLocaleString(undefined, { maximumFractionDigits: 1 })} ${['B', 'KiB', 'MiB', 'GiB', 'TiB'][power]}`;
}
/** Parts per minute: one decimal under 10. */
export const rateLabel = (value: number | null) => value === null ? '—' : value === 0 ? '0' : value < 10 ? value.toFixed(1) : countLabel(Math.round(value));
