# Part lifecycle experimental feature

Entry point: `PartLifecycle.tsx`. Placement: Analytics → Part lifecycle, gated by
the existing experimental-features preference. Direct entry:
`#/analytics?tab=lifecycle` (standalone app).

This first slice reads current parts, recent/historical operation logs, current
mutation status, and exact-SQL query cohorts. It adds no collector, schema,
service registration, global store, or dependency. SQL uses the existing adapter
and cluster-aware placeholders. The entry point selects a logical table namespace;
shard nodes in the main graph keep physical-instance measurements separate. Optional
partition filtering applies to parts/operations; reads and current mutation
status in the lifecycle detail remain explicitly table-wide on one instance.

`topology.ts` discovers table definitions, reported Keeper replication identity,
and configured shard placement. Matching names define navigation entries, not
storage equivalence. Plain MergeTree instances can share a configured shard
without being assumed to contain replica copies. Every supported table opens its lifecycle directly. Background comparison
automatically focuses an instance using recorded failures, then the largest
observed per-partition count as a neutral fallback. The reason and physical scope
are explicit. Shard nodes inside the graph show replica counts, current part counts and
observed failures. Clicking a shard focuses its measured lifecycle; full replica
and partition evidence is collapsed under Compare servers. Users can optionally
change focus, and manual choices survive comparison refreshes. The busiest
current partition on each instance remains available in the evidence inspector.
Current table UUID coverage is checked before presenting an empty instance as
zero parts, in both the overview and the lifecycle detail; a dropped or
recreated table is reported instead of shown as zero active parts.

Distributed entries with consistent literal cluster/database/table arguments
resolve to their destination cluster; that cluster stays attached to every
subsequent query. Dynamic expressions, macros, named collections, nested routing,
and inconsistent destinations remain unresolved. SharedMergeTree entries stay
visible with an explicit unsupported shared-state notice. Keeper alias/path
equivalence is reported configuration evidence, not independently verified
ensemble identity. Unavailable topology sources and ambiguous placements remain
visible rather than being filled in from hostnames.

Current counts and historical log activity are separate. A pinned interval does
not fetch or display current part counts. Each failed data source is independently
unavailable. The newest 2,000 operations are loaded; truncation is explicit and
totals then describe only that subset. Source metadata lookup reads part_log
from seven days before the interval, bounded to required names. Source parts not
found there are looked up in system.parts (bytes_on_disk only, no creation time),
which covers failed merges whose sources are still on disk. Source parts found in
neither remain unattributed. Downloaded merged results count only DownloadPart
rows with level > 0; level-0 downloads are replicated inserts. Query cohorts are bounded to 200 aggregate rows and report
truncation. Logs may be disabled, sampled, delayed or expired; empty retained logs
are not proof that an event did not occur.

Known omissions: new-part/insert-impact view, effective settings and enforcing
limits, server shared-resource context, historical active-part capture, ages for
source parts older than the part_log lookup, patch-part support, CPU counters, and richer trend/
time-slider interaction. Distributed coordinator query costs are not combined
with backing-instance query cohorts. Failed CPU is intentionally unavailable until actual
failed rows have been validated on supported target versions. An exact SQL/user/
final-setting cohort reduces comparison ambiguity but does not establish equal
execution settings, underlying data or application context.

To move: mount the default export in another host and remove the Analytics
integration. To remove: delete this directory, its lazy import/tab/render and
`lifecycle` handling in `pages/Analytics.tsx`. URL tab state already accepts
arbitrary tab strings, so neither standalone nor Grafana URL hooks were changed.

Tests: `npx vitest run src/features/part-lifecycle --reporter=default` from
`frontend`. Fixture verification does not establish live-server SQL compatibility.
SQL execution tests are opt-in using `CLICKHOUSE_LOCAL_BINARY=/path/to/clickhouse`;
they use isolated temporary fixture tables. They pass with ClickHouse 26.11.
The logical catalog, shard placement, coverage and partition overview were also
checked on the connected ClickHouse 26.9.7.9 cluster: two shards, four nodes,
with independent MergeTree monitoring tables. Classic replication and Distributed
routing are additionally covered by fixtures; Cloud shared-state support remains
unimplemented.
See [proposal](../../../../docs/proposals/part-lifecycle.md) for the broader
data contract and remaining product scope.

Default presentation keeps supporting records out of the main reading path.
Group details open when a size group is selected. Query details and operation
records are collapsed; raw records show five events per page with filters.
Current blocks encode current active parts (or their bytes/rows). Historical
blocks encode successful local merge results produced in the interval; written
rows/bytes can be counted again as data passes through multiple merges. Historical
outputs do not reconstruct active parts or accumulation. Same-group successful
merges use a count annotation, not a self-loop.
