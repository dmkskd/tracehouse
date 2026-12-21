# Part flow

Analytics → Part flow. ClickHouse seen as a queue of parts: new parts in, merges out.

- SQL: `packages/core/src/queries/part-flow-snapshot-queries.ts` (the table snapshot) and `part-flow-queries.ts`
  (discovery, All tables, the parts of one size group in one minute)
- Service, model and table discovery: `packages/core/src/services/part-flow/`
- Types: `packages/core/src/types/part-flow.ts`
- Hooks: `frontend/src/hooks/usePartFlow.ts`
- Components: `frontend/src/components/part-flow/` (entry `PartFlow.tsx`)

## Loading

Opening a table loads one snapshot of every replica and partition for the window: part_log events, system.parts,
query_log and limits, four queries in parallel. Shard, replica and partition choices are computed from it in the browser
(`projectSnapshot`) without new queries; Refresh and a new window load a new snapshot. part_log events before the window
are read only where the window needs them: a day of merges and mutations, and the creation events of the parts merged in
the window or the hour before it, up to 8 days back. system.parts comes back as counts per host, partition_id, level and
size group for active parts not created in the window; other parts (inactive, created in the window, 0 rows, sources of
merges that failed in the window) one row each. The largest active parts of a size group are a separate query, run when a size group is picked.

## What is counted

- **Entry: all tables.** Every MergeTree table on the cluster: max active parts per partition on any replica
  (`MaxPartCountForPartition`, per table) against its limits, NewPart per minute, failed MergeParts, DelayedInserts.
  Every table is listed, red and amber first; the name opens the table.
- **Drill-down path:** All tables › table › Shard › replica › partition. Shard and replica buttons carry a bar of max
  active parts per partition against `parts_to_delay_insert` (a shard: its replica with the most). The partition picker
  lists every partition of the hosts in Servers (each on the replica with the most active parts of it): active parts, Δ
  active parts over the window, NewPart per minute and failed MergeParts, sortable by the first three. At partition level every part_log / system.parts count is filtered by `partition_id`; INSERT and
  SELECT stay table level, because query_log has no partition. So does the NewPart count behind new parts per INSERT.
- **Scope.** All shards counts one replica per shard, because replicas hold copies. A shard view counts one chosen replica.
- **Active parts now:** `system.parts`, active, on the hosts in Servers. Size groups: L0 = `level = 0`, others by `bytes_on_disk`.
- **Active parts per minute:** per-part lifetimes. Each part counts in its size group from its creation minute
  (NewPart, MergeParts, MutatePart, DownloadPart; parts older than the interval from the first minute) to its removal
  minute (merge or mutation source, or drop), or to the end if still active in `system.parts`. A part with no logged
  removal that is no longer active is left out, so a gap in part_log (outage, disk full) affects only the parts it
  touches. The interval ends at the server's current time, so the last minute matches `system.parts`.
- **Downloaded merges and mutations.** A replica that fetches a merged or mutated part logs DownloadPart without
  sources. The sources come from the MergeParts / MutatePart event with the same part name on another replica of the
  same shard. Inserted parts can already be level 1 (seen on ReplacingMergeTree here), so level does not identify a
  merged part.
- **Drops.** DROP PARTITION and TRUNCATE log RemovePart for the dropped parts at the drop, and create empty covering
  parts (0 rows) that are never active. Parts with 0 rows are not counted; a RemovePart for a part that no merge or
  mutation on the shard consumed in the preceding day is subtracted at its time.
- **In / out per minute:** NewPart plus DownloadPart that no merge or mutation produced; parts removed by merges =
  sources − 1; dropped parts separately.
- **Inserts, SELECT, limits, failed merges, merge pool:** every replica of the shards in Servers. Limits use the max active parts per
  partition on any of them and the table's own `parts_to_delay_insert` / `parts_to_throw_insert`, else the server default.

## Checks

`packages/core/src/__tests__/integration/part-flow.integration.test.ts`:

- `services/part-flow/__tests__/snapshot.test.ts`: active parts per minute from fixed part lifetimes (merges, parts
  older than the interval, a missing removal, an outage, one name on two hosts), and the projection of fetched merges,
  drops, failed merges and p95 per scope
- the snapshot on a live server (opt-in, read-only), all shards and one partition on one replica:

      CH_TEST_URL=http://localhost:8123 PART_FLOW_CH_URL=http://localhost:8123 PART_FLOW_CLUSTER=synthetic_data \
        PART_FLOW_TABLE=synthetic_data.events_local npm run test:integration -- part-flow

  History ends at the counts at the end of the window and never goes negative. The rates check needs inserts and merges in
  the last hour.

## Open points

- **Table state rule is a first draft, to tune with use** (agreed 2026-12-15). Now: red = max active parts per
  partition ≥ `parts_to_delay_insert`, or failed merges; amber = ≥ half of `parts_to_delay_insert`, or DelayedInserts.
  Not yet considered: RejectedInserts, merge pool saturation, a failed-merge threshold.
- **SELECT on Distributed tables.** The initiator's query_log entry is included along with the shard entries. Whether its
  SelectedParts also contains other shards' reads is not established: on the dev cluster it equals the shard sum for
  1,717 queries, is lower for 419 and higher for 84.
- **Sources older than 8 days** have no size, except sources of failed merges that are still active; their merges count as "unknown source size" and their removals are not
  placed in a group.
- **Drop timing.** A drop is placed at its RemovePart time. TTL part drops (`ttl_only_drop_parts`) are expected to
  follow the same path but have not been observed in a test.
- **Replicated DROP PARTITION** has been tested on a single node only.
- **"Pick a time"** and a rule for which stage is the cause are not built.
