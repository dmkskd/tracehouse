import { useId } from 'react';
import type { LifecycleData } from './usePartLifecycle';
import { GROUPS, bytesLabel, countLabel, mergeResultsByGroup, num, resultCounts, summarize, transitions } from './model';
import * as styles from './styles';
import { chooseFocus, type SceneScope } from './focus';
import { instanceKey } from './topology';
import type { Scope } from './model';

interface Props { data: LifecycleData; historical: boolean; magnitude: 'parts' | 'bytes' | 'rows'; selected: number; onSelect: (group: number) => void; readParts: number | null; motion: boolean; onSelectReads: () => void; scopes?: SceneScope[]; focusedScope?: Scope | null; onSelectScope?: (scope: Scope) => void }
const xFor = (group: number) => 86 + group * 170;
const blue = '#7da6e8';
const green = '#26988b';
const purple = '#9164d8';
const red = '#cf485a';

function Blocks({ x, y, count }: { x: number; y: number; count: number }) {
  const cells = Array.from({ length: count }, (_, index) => ({ column: index % 3, depth: Math.floor(index / 3) % 2, layer: Math.floor(index / 6) }));
  cells.sort((a, b) => a.layer - b.layer || (a.column + a.depth) - (b.column + b.depth));
  return <g>{cells.map(({ column, depth, layer }, index) => {
    const px = x - 8 + (column - depth) * 17, py = y - 20 + (column + depth) * 8.5 - layer * 19;
    return <g key={index}>
      <path d={`M${px},${py - 8} l16,8 -16,8 -16,-8 Z`} fill="#d9e6fd" stroke={blue} strokeWidth=".7" />
      <path d={`M${px - 16},${py} l16,8 0,18 -16,-8 Z`} fill="#a6c4f4" stroke={blue} strokeWidth=".7" />
      <path d={`M${px},${py + 8} l16,-8 0,18 -16,8 Z`} fill={blue} stroke={blue} strokeWidth=".7" />
    </g>;
  })}</g>;
}

export function LifecycleCanvas({ data, historical, magnitude, selected, onSelect, readParts, motion, onSelectReads, scopes = [], focusedScope, onSelectScope }: Props) {
  const id = useId().replace(/:/g, '');
  const current = GROUPS.map((_, index) => data.current?.find(row => num(row.bucket) === index));
  const operations = data.operations ?? [];
  const results = mergeResultsByGroup(operations);
  const values = historical ? results.map(row => row[magnitude]) : current.map(row => row ? num(row[magnitude]) : 0);
  const unit = Math.max(1, Math.ceil(Math.max(...values) / 24));
  const allEdges = transitions(operations);
  const edges = allEdges.filter(edge => edge.from !== edge.to);
  const attributed = operations.filter(op => op.workGroup !== null);
  const available = historical ? data.operations !== null : data.current !== null;
  const topologyHeight = scopes.length > 1 ? Math.ceil(scopes.length / 3) * 62 + 10 : 0;
  return <div className={styles.canvas}>
    <svg viewBox={`0 0 1240 ${345 + topologyHeight}`} role="img" aria-label={historical ? 'Successful merge results produced in the interval by result size, with recorded transitions' : 'Current active parts by size, observed merge and mutation transitions, and table-level SELECT cost'}>
      <defs>{[[green, 'merge'], [purple, 'read']].map(([color, name]) => <marker key={name} id={`${id}-${name}`} viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10" fill="none" stroke={color} strokeWidth="1.5" /></marker>)}</defs>
      {topologyHeight > 0 && <g aria-label="Shards and replicas">
        <text x="16" y="26" fill="var(--text-muted)" fontSize="12">Table storage</text>
        {scopes.map((group, index) => {
          const x = 185 + index % 3 * 345, y = 6 + Math.floor(index / 3) * 62;
          const counts = group.instances.flatMap(instance => instance.parts === null ? [] : [instance.parts]);
          const min = Math.min(...counts), max = Math.max(...counts);
          const failures = group.instances.every(instance => instance.failures !== null) ? group.instances.reduce((sum, instance) => sum + (instance.failures ?? 0), 0) : null;
          const replicas = group.instances.every(instance => instance.scope.replica !== undefined);
          const focused = !!focusedScope && group.instances.some(instance => instanceKey(instance.scope) === instanceKey(focusedScope));
          const target = chooseFocus(group.instances);
          const activate = () => { if (target) onSelectScope?.(target.scope); };
          return <g key={group.key} role="button" tabIndex={0} aria-label={`Inspect ${group.label}`} aria-pressed={focused} onClick={activate} onKeyDown={event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); activate(); } }}>
            <title>{group.label}: {group.instances.length} {replicas ? 'replicas' : 'servers'}. Select to inspect this shard.</title>
            <rect x={x} y={y} width="325" height="51" rx="5" fill={focused ? 'rgba(71,133,230,.08)' : 'var(--bg-secondary)'} stroke={failures ? red : focused ? '#4785e6' : 'var(--border-primary)'} />
            <text x={x + 10} y={y + 19} fill="var(--text-primary)" fontSize="12" fontWeight="600">{group.label.slice(0, 32)} · {group.instances.length} {replicas ? 'replicas' : 'servers'}</text>
            <text x={x + 10} y={y + 38} fill="var(--text-muted)" fontSize="10">{counts.length ? min === max ? `${countLabel(min)} parts on each ${replicas ? 'replica' : 'server'}` : `${countLabel(min)} to ${countLabel(max)} parts per ${replicas ? 'replica' : 'server'}` : historical ? 'Historical part counts not captured' : 'Part counts unavailable'}{failures ? ` · ${failures} failed attempts` : ''}</text>
          </g>;
        })}
      </g>}
      <g transform={`translate(0 ${topologyHeight})`}>
      <text x="16" y="23" fill="var(--text-muted)" fontSize="10">{historical ? 'Merge results produced in the selected window · not an active-part snapshot' : 'Active parts now · arrows count completed merges in the selected window'}</text>
      <path d="M16,248 L1170,248 L1225,281 L70,281 Z" fill="rgba(71,133,230,.035)" stroke="var(--border-primary)" />
      {edges.map((edge, index) => {
        const from = xFor(edge.from), to = xFor(edge.to);
        const y = 160 - (index % 3) * 20;
        const path = `M${from + (to > from ? 50 : -30)},230 Q${(from + to) / 2},${y} ${to + (to > from ? -30 : 50)},230`;
        return <g key={`${edge.from}-${edge.to}-${edge.kind}`}><title>{edge.count} successful {edge.kind} operations: {GROUPS[edge.from]} largest source → {GROUPS[edge.to]} result</title><path d={path} stroke={edge.kind === 'mutation' ? purple : green} strokeWidth={Math.min(6, 1.5 + Math.log2(edge.count + 1))} strokeDasharray={edge.kind === 'mutation' ? '4 4' : undefined} fill="none" opacity=".65" markerEnd={`url(#${id}-${edge.kind === 'mutation' ? 'read' : 'merge'})`} />
          {motion && <circle className="flow-packet" r="3" fill={edge.kind === 'mutation' ? purple : green}><animateMotion dur={`${3 + index % 3}s`} repeatCount="indefinite" path={path} /></circle>}
          {edges.length <= 8 && <text x={(from + to) / 2 + 10} y={(230 + y) / 2 - 9} textAnchor="middle" fill={edge.kind === 'mutation' ? purple : green} fontSize="11" fontWeight="600" stroke="var(--bg-primary)" strokeWidth="4" paintOrder="stroke">{edge.count} {edge.kind === 'merge' ? 'merges' : 'mutations'}</text>}
        </g>;
      })}
      {GROUPS.map((label, index) => {
        const x = xFor(index), row = current[index];
        const work = summarize(attributed.filter(op => op.workGroup === index));
        const { local, downloaded: fetched } = resultCounts(operations, index);
        const failures = work.failed + work.mutationFailures;
        const withinGroup = allEdges.filter(edge => edge.kind === 'merge' && edge.from === index && edge.to === index).reduce((sum, edge) => sum + edge.count, 0);
        const blockCount = Math.ceil(values[index] / unit);
        return <g key={label} role="button" tabIndex={0} aria-label={`Inspect ${label}`} aria-pressed={selected === index} onClick={() => onSelect(index)} onKeyDown={event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); onSelect(index); } }}>
          <rect x={x - 70} y="35" width="157" height="278" fill="transparent" />
          {selected === index && <><path d={`M${x - 55},37 h45`} stroke="#4785e6" strokeWidth="3" /><ellipse cx={x + 5} cy="265" rx="72" ry="19" fill="rgba(71,133,230,.1)" /></>}
          <text x={x - 55} y="60" fontSize="16" fontWeight="600" fill="var(--text-primary)">{label}</text>
          <text x={x - 55} y="94" fontSize={historical && index === 0 ? 18 : 26} fill="var(--text-primary)">{historical && index === 0 ? 'Merge inputs' : available ? countLabel(historical ? results[index].parts : num(row?.parts)) : '—'}</text>
          <text x={x - 55} y="112" fontSize="10" fill="var(--text-muted)">{historical ? index === 0 ? 'level-0 source parts' : available ? 'merge results produced' : 'Part log unavailable' : available ? 'active parts now' : 'count unavailable'}</text>
          <text x={x - 55} y="132" fontSize="10" fill="var(--text-muted)">{historical ? index === 0 ? 'active count not captured' : available ? `${bytesLabel(results[index].bytes)} written` : '' : available ? bytesLabel(num(row?.bytes)) : ''}</text>
          {failures > 0 && <g><ellipse cx={x + 5} cy="238" rx="73" ry="42" fill="rgba(207,72,90,.08)" stroke={red} strokeWidth="2.5" /><rect x={x - 49} y="152" width="127" height="24" rx="12" fill={red} /><text x={x + 14} y="168" textAnchor="middle" fill="white" fontSize="11">{failures} failed attempts</text></g>}
          <Blocks x={x} y={250} count={blockCount} />
          <text x={x - 55} y="300" fontSize="10" fill="var(--text-muted)">{data.operations ? [local ? `${local} local ${local === 1 ? 'merge' : 'merges'}` : '', fetched ? `${fetched} ${fetched === 1 ? 'download' : 'downloads'}` : ''].filter(Boolean).join(' · ') : 'Part log unavailable'}</text>
          <text x={x - 55} y="317" fontSize="10" fill={work.mutationFailures ? red : withinGroup ? green : 'var(--text-muted)'}>{data.operations ? withinGroup ? `${withinGroup} ${withinGroup === 1 ? 'merge' : 'merges'} within group${work.mutations ? ` · ${work.mutations} mutations` : ''}` : work.mutations ? `${work.mutations} mutation attempts` : '' : 'Mutation history unavailable'}</text>
        </g>;
      })}
      {/* One table-level dependency. No per-size-group read attribution is implied. */}
      {readParts !== null && <path d="M1028,268 H1108" fill="none" stroke={purple} strokeWidth="1.5" markerEnd={`url(#${id}-read)`} />}
      <text x="28" y="340" fill={purple} fontSize="10">{historical ? 'Output counts describe merge work, not the parts that remained active or were read.' : "SELECT reads the table's active parts · read cost is not attributed to size groups"}</text>
      <g role="button" tabIndex={0} aria-label="Inspect SELECT cost" onClick={onSelectReads} onKeyDown={event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); onSelectReads(); } }}>
        <rect x="1090" y="35" width="142" height="285" fill="transparent" />
        <text x="1105" y="60" fill={purple} fontSize="16" fontWeight="600">SELECT</text>
        <text x="1105" y="94" fill="var(--text-primary)" fontSize={readParts === null ? 15 : 26}>{readParts === null ? 'Cost unavailable' : countLabel(readParts)}</text>
        <text x="1105" y="112" fill="var(--text-muted)" fontSize="10">{readParts === null ? 'No comparable query cost' : 'selected parts / query p95'}</text>
        <text x="1105" y="132" fill="var(--text-muted)" fontSize="10">{readParts === null ? 'recorded for this interval' : 'same query'}</text>
        {readParts !== null && <path d="M1130,239 l30,-15 30,15 -30,15 Z M1130,239 v35 l30,15 30,-15 v-35 M1160,254 v35" stroke={purple} fill="rgba(145,100,216,.13)" />}
        <text x="1105" y="300" fill={purple} fontSize="10">Inspect queries →</text>
      </g>
      </g>
    </svg>
    <p className={styles.muted} style={{ fontSize: 10, margin: '4px 0' }}>{available && <>One block ≤ {magnitude === 'bytes' ? bytesLabel(unit) : `${countLabel(unit)} ${historical && magnitude === 'parts' ? 'merge results' : magnitude}`}{historical && magnitude !== 'parts' ? ' written by successful local merges' : ''}. </>}Teal: successful merges (largest source → result). Purple dashed: mutation work. Red: failed attempts. {motion ? 'Motion illustrates relationships; totals stay fixed. ' : ''}{historical ? 'Output rows/bytes can be rewritten by several merges; they are not unique table data.' : 'Sparse data produces sparse glyphs.'}</p>
  </div>;
}
