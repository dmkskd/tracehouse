import { useState } from 'react';
import { GROUPS, durationLabel, type Operation } from './model';
import * as styles from './styles';

/** Supporting log evidence, deliberately outside the default reading path. */
export function OperationRecords({ operations }: { operations: Operation[] | null }) {
  const [filter, setFilter] = useState('all');
  const [page, setPage] = useState(0);
  const rows = (operations ?? []).filter(operation => filter === 'all' || (filter === 'failed' ? operation.outcome === 'failed' : operation.kind === filter));
  const pages = Math.max(1, Math.ceil(rows.length / 5));
  const currentPage = Math.min(page, pages - 1);
  const start = currentPage * 5;
  return <details style={{ marginTop: 18 }}>
    <summary>Operation records{operations ? ` (${operations.length})` : ' · unavailable'}</summary>
    {!operations ? <p>Part log unavailable.</p> : <>
      <div className={styles.toolbar}>
        <label>Show <select aria-label="Operation filter" value={filter} onChange={event => { setFilter(event.target.value); setPage(0); }}><option value="all">All events</option><option value="failed">Failed attempts</option><option value="merge">Merges</option><option value="download">Downloaded parts</option><option value="mutation">Mutations</option></select></label>
        <small>{rows.length ? `${start + 1}–${Math.min(start + 5, rows.length)} of ${rows.length} events` : 'No matching events'}</small>
        <button aria-label="Previous operation records" disabled={currentPage === 0} onClick={() => setPage(currentPage - 1)}>←</button>
        <button aria-label="Next operation records" disabled={currentPage + 1 >= pages} onClick={() => setPage(currentPage + 1)}>→</button>
      </div>
      <div style={{ overflowX: 'auto' }}><table><thead><tr><th>Time</th><th>Operation</th><th>Outcome</th><th>Partition / result part</th><th>Source size → result size</th><th>Duration</th><th>Inputs / error</th></tr></thead><tbody>
        {rows.slice(start, start + 5).map((operation, index) => <tr key={`${operation.name}-${operation.time}-${index}`}>
          <td>{new Date(operation.time).toLocaleString()}</td><td>{operation.kind === 'download' ? 'Downloaded part' : operation.kind === 'mutation' ? 'Mutation' : 'Merge'}</td>
          <td style={{ color: operation.outcome === 'failed' ? '#cf485a' : undefined }}>{operation.outcome}{operation.code ? ` (${operation.code})` : ''}</td>
          <td>{operation.partition}<br />{operation.name}</td>
          <td>{operation.kind === 'download' ? 'Received part' : operation.workGroup === null ? 'Source size unavailable' : GROUPS[operation.workGroup]} → {operation.resultGroup === null ? 'No committed result' : GROUPS[operation.resultGroup]}</td>
          <td>{durationLabel(operation.duration)}</td>
          <td>{operation.sources.length || operation.error ? <details><summary>{operation.sources.length} source parts{operation.error ? ' · error' : ''}</summary><pre>{operation.sources.join('\n')}{operation.error ? `\n${operation.error}` : ''}</pre></details> : operation.kind === 'download' ? 'No local merge inputs' : 'No retained input names'}</td>
        </tr>)}
      </tbody></table></div>
      <p className={styles.muted} style={{ fontSize: 11 }}>Source: system.part_log. Records are limited by log retention and the selected server and interval.</p>
    </>}
  </details>;
}
