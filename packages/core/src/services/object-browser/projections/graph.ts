import { exactTableScope, normalizeScope, nameScopeRank } from '../access/scope.js';
import { canonical } from '../model/canonical.js';
import { databaseOfFocusKey } from './filters.js';
import { KINDS } from '../model/kinds.js';
import { RELATIONSHIPS } from '../model/relationships.js';
import { OWN_ACCESS, type Attributes, type Capture, type GraphNode, type ObjectGraph, type ObjectKind, type Source } from '../model/types.js';

/** Left out when host records are compared: per-host measurements (replicas and shards hold
 * different amounts of data) and identifiers each host assigns to its own copy of an object. */
const MEASURED = new Set(['total_rows', 'total_bytes', 'active_parts', 'newest_part']);
const HOST_IDS = new Set(['id', 'uuid', 'granted_role_id']);
const comparable = (name: string) => !MEASURED.has(name) && !HOST_IDS.has(name);
const withoutHostIds = (evidence: Record<string, unknown>) =>
  Object.fromEntries(Object.entries(evidence).filter(([name]) => !HOST_IDS.has(name)));
/** Record fields whose value is not the same on every record; a field missing from a record counts as a value. */
function differingFields(records: { attributes: Record<string, unknown> }[]): string[] {
  const names = new Set(records.flatMap(r => Object.keys(r.attributes)).filter(comparable));
  return [...names].filter(name => new Set(records.map(r => name in r.attributes ? canonical(r.attributes[name]) : '')).size > 1).sort();
}

/** Display coalescing preserves native records. Never union grants into a principal. */
export function projectGraph(capture: Capture): ObjectGraph {
  const expectedHosts = [...new Set(capture.hosts.map(h => h.host))].sort();
  const grouped = new Map<string, GraphNode>();
  for (const record of capture.observations) {
    let node = grouped.get(record.key);
    if (!node) {
      node = { key: record.key, kind: record.kind, name: record.name, records: [],
        observedHosts: [], expectedHosts, differs: false, partial: false };
      grouped.set(record.key, node);
    }
    node.records.push(record);
  }
  const readable = (source: Source, host: string) => capture.coverage.some(c =>
    c.source === source && c.state === 'readable' && c.hosts.includes(host));
  for (const node of grouped.values()) {
    const resolved = node.records.filter(r => !r.attributes.unresolvedReference);
    node.observedHosts = [...new Set(resolved.map(r => r.host))].sort();
    const ownSets = new Set<string>();
    for (const record of node.records) {
      const ownReadable = readable('grants', record.host) && readable('role_grants', record.host);
      if (record.attributes.unresolvedReference || !readable(record.source, record.host)
        || ((node.kind === 'user' || node.kind === 'role') && !ownReadable)) node.partial = true;
      if (!record.attributes.unresolvedReference && ownReadable) {
        const own = capture.relationships.filter(e => e.host === record.host && e.from === node.key
          && (e.kind === 'grant' || e.kind === 'has-role'))
          .map(e => canonical([e.kind, e.to, withoutHostIds(e.evidence)])).sort();
        ownSets.add(canonical([...new Set(own)]));
      }
    }
    // Host comparison applies only to kinds expected on every host (KINDS[kind].everyHost).
    const everyHost = KINDS[node.kind].everyHost;
    const differences = everyHost ? [...differingFields(resolved), ...(ownSets.size > 1 ? [OWN_ACCESS] : [])] : [];
    node.differs = differences.length > 0;
    if (node.differs) node.differences = differences;
    if (everyHost) node.partial ||= node.observedHosts.length !== expectedHosts.length;
  }
  const edges = new Map<string, ObjectGraph['edges'][number]>();
  for (const r of capture.relationships) {
    if (!grouped.has(r.from) || !grouped.has(r.to)) continue;
    const key = canonical([r.from, r.to, r.kind, r.label, r.evidence]);
    let edge = edges.get(key);
    if (!edge) { edge = { key, from: r.from, to: r.to, kind: r.kind, label: r.label, hosts: [], records: [] }; edges.set(key, edge); }
    edge.records.push(r);
    if (!edge.hosts.includes(r.host)) edge.hosts.push(r.host);
  }
  return { nodes: [...grouped.values()], edges: [...edges.values()] };
}

/** Enumerate bounded directed paths; an edge must exist on a common host throughout. */
export function provenancePaths(graph: ObjectGraph, start: string, target: string, maxPaths = 50):
  { edges: string[]; hosts: string[] }[] {
  const paths: { edges: string[]; hosts: string[] }[] = [];
  const walk = (at: string, hosts: string[] | null, path: string[], seen: Set<string>) => {
    if (paths.length >= maxPaths || path.length >= 16) return;
    if (at === target) { paths.push({ edges: path, hosts: hosts ?? [] }); return; }
    for (const edge of graph.edges) {
      if (edge.from !== at || seen.has(edge.to) || !RELATIONSHIPS[edge.kind].provenance) continue;
      const common = hosts === null ? edge.hosts : hosts.filter(h => edge.hosts.includes(h));
      if (common.length) walk(edge.to, common, [...path, edge.key], new Set([...seen, edge.to]));
    }
  };
  walk(start, null, [], new Set([start]));
  return paths;
}

/** Tables a broad scope may link to, per focus kind; `null` is every table. A table
 * and a storage server scope it to their own tables, so the cap never drops them. */
const FOCUS_TABLES: Record<ObjectKind, (capture: Capture, focus: string) => ReadonlySet<string> | null> = {
  table: (_, focus) => new Set([focus]),
  location: (capture, focus) => new Set(capture.relationships.filter(r => r.kind === 'points-to' && r.to === focus).map(r => r.from)),
  disk: (capture, focus) => new Set(capture.relationships.filter(r => r.kind === 'points-to' && r.to === focus).map(r => r.from)),
  'row-policy': (capture, focus) => new Set(capture.relationships.filter(r => r.kind === 'policy-target' && r.from === focus).map(r => r.to)),
  user: () => null, role: () => null, 'grant-scope': () => null,
};

/** Whether a privilege's scope includes a table-level operation, from the operations the
 * collector stored (tableOperations): ALL ON *.* includes ALTER DELETE. */
export function coversOperation(scope: Attributes | undefined, operation: string): boolean {
  const operations = scope?.table_operations;
  return Array.isArray(operations) && operations.includes(operation);
}

/** Whether a privilege's scope includes at least one of `operations`. */
export function coversAny(scope: Attributes | undefined, operations: readonly string[]): boolean {
  return operations.some(operation => coversOperation(scope, operation));
}

/** Privileges in `graph` that include none of `operations`: the catalog draws them without lines to tables. */
export function privilegesOutside(graph: ObjectGraph, operations: readonly string[]): Set<string> {
  return new Set(graph.nodes.filter(n => n.kind === 'grant-scope' && !coversAny(n.records[0]?.attributes, operations)).map(n => n.key));
}

/** For privileges that include some of `operations` without being one of them (ALL, ALTER), the
 * ones they include, in the order given: what their lines to tables stand for. */
export function coveredOperations(graph: ObjectGraph, operations: readonly string[]): Map<string, string[]> {
  const covered = new Map<string, string[]>();
  for (const n of graph.nodes) {
    const scope = n.records[0]?.attributes;
    // Without a recorded access type there is no telling whether the privilege is a broad one.
    if (n.kind !== 'grant-scope' || scope?.access_type == null || operations.includes(String(scope.access_type))) continue;
    const included = operations.filter(operation => coversOperation(scope, operation));
    if (included.length) covered.set(n.key, included);
  }
  return covered;
}

/** Data objects in `graph` other than `table`: dimmed while a focus answers for that table. */
export function dataOutside(graph: ObjectGraph, table: string): Set<string> {
  return new Set(graph.nodes.filter(n => !['user', 'role', 'grant-scope'].includes(n.kind) && n.key !== table).map(n => n.key));
}

/** Catalog projection expands broad name scopes for one focus object, over the tables
 * FOCUS_TABLES gives for its kind (for a databaseFocusKey, the database's tables), at most `maxMatches` per scope, with the full count
 * in `scopeMatches`. Without a focus object only exact scopes link. Only privileges that
 * include one of `operations` link (coversAny). Edges remain host-specific metadata
 * candidates, including revokes as evidence. */
export function projectCatalogGraph(capture: Capture, focus?: string, maxMatches = 100, operations: readonly string[] = ['SELECT'], databases: readonly string[] | null = null): ObjectGraph {
  const relationships = [...capture.relationships];
  const focusKind = capture.observations.find(o => o.key === focus)?.kind;
  // A database focus key scopes broad privileges to that database's tables.
  const focusDatabase = databaseOfFocusKey(focus);
  const scoped = focus && focusKind ? FOCUS_TABLES[focusKind](capture, focus)
    : focusDatabase !== undefined ? new Set(capture.observations.filter(o => o.kind === 'table' && String(o.attributes.database) === focusDatabase).map(o => o.key)) : null;
  const tables = capture.observations.filter(o => o.kind === 'table' && !o.attributes.unresolvedReference
    && (databases === null || databases.includes(String(o.attributes.database)))
    && (!scoped || scoped.has(o.key)));
  const matched = new Map<string, Set<string>>(), linked = new Map<string, Set<string>>();
  const scopes = new Map(capture.observations.filter(o => o.kind === 'grant-scope').map(o => [o.key, o.attributes]));
  for (const grant of capture.relationships.filter(e => e.kind === 'grant')) {
    const r = grant.evidence;
    if (r.access_object || !coversAny(scopes.get(grant.to), operations)) continue;
    const scope = normalizeScope(r);
    // Without focus, broad and prefix scopes remain unexpanded.
    if (!focusKind && focusDatabase === undefined && !exactTableScope(scope.target)) continue;
    const all = matched.get(grant.to) ?? new Set<string>(), shown = linked.get(grant.to) ?? new Set<string>();
    matched.set(grant.to, all);linked.set(grant.to, shown);
    for (const table of tables) {
      if (table.host !== grant.host || nameScopeRank(scope.target, { database: String(table.attributes.database), name: String(table.attributes.name) }) === null) continue;
      all.add(table.key);
      if (!shown.has(table.key) && shown.size >= maxMatches) continue;
      shown.add(table.key);
      const label = Number(r.is_partial_revoke) === 1 ? 'excluded scope · evidence' : 'candidate name match';
      relationships.push({ ...grant, id: canonical([grant.id, table.key]), from: grant.to, to: table.key,
        kind: 'candidate-scope', label });
    }
  }
  const graph = projectGraph({ ...capture, relationships });
  const scopeMatches = Object.fromEntries([...matched].filter(([, keys]) => keys.size > maxMatches).map(([key, keys]) => [key, keys.size]));
  return Object.keys(scopeMatches).length ? { ...graph, scopeMatches } : graph;
}
