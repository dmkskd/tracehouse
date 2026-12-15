# Part flow (experimental)

Analytics → Part flow, next to Part lifecycle, for comparing the two. Entry point `PartFlow.tsx`. SQL is in
`queries.ts` (feature-local for now; it moves to `packages/core` once the design settles). Table and shard discovery
is imported from `../part-lifecycle/topology`.

## What is counted

- **Entry: all tables.** Every MergeTree table on the cluster: max active parts per partition on any replica
  (`MaxPartCountForPartition`, per table) against its limits, NewPart per minute, failed MergeParts, DelayedInserts.
  Every table is listed, red and amber first; the name opens the table.
- **Drill-down path:** All tables › table › Shard › replica › partition. Shard and replica buttons show their active
  parts. The 5 partitions with max active parts are listed; opening one also picks its replica (limits are per partition
  on each replica). At partition level every part_log / system.parts read is filtered by `partition_id`; INSERT and
  SELECT stay table level, because query_log has no partition.
- **Scope.** All shards counts one replica per shard, because replicas hold copies. A shard view counts one chosen replica.
- **Active parts now:** `system.parts`, active, on the counted replicas. Size groups: L0 = `level = 0`, others by `bytes_on_disk`.
- **Active parts per minute:** worked back from now. Each created part (NewPart, MergeParts, MutatePart, DownloadPart)
  adds one to its group; each merge or mutation source removes one from its group. The interval ends at the server's
  current time, so the last minute matches `system.parts`.
- **Downloaded merges and mutations.** A replica that fetches a merged or mutated part logs DownloadPart without
  sources. The sources come from the MergeParts / MutatePart event with the same part name on another replica of the
  same shard. Inserted parts can already be level 1 (seen on ReplacingMergeTree here), so level does not identify a
  merged part.
- **Drops.** DROP PARTITION and TRUNCATE log RemovePart for the dropped parts at the drop, and create empty covering
  parts (0 rows) that are never active. Parts with 0 rows are not counted; a RemovePart for a part that no merge or
  mutation on the shard consumed in the preceding day is subtracted at its time.
- **Safeguard.** If the history still goes negative (a removal with no logged event), the chart marks every minute up
  to that point as unknown instead of drawing it.
- **In / out per minute:** NewPart plus DownloadPart that no merge or mutation produced; parts removed by merges =
  sources − 1; dropped parts separately.
- **Inserts, SELECT, limits, failed merges, merge pool:** every replica of the counted shards. Limits use the max active parts per
  partition on any of them and the table's own `parts_to_delay_insert` / `parts_to_throw_insert`, else the server default.

## Checks

`queries.integration.test.ts` runs the real queries on a live server (opt-in, read-only):

    PART_FLOW_CH_URL=http://localhost:8123 PART_FLOW_CLUSTER=synthetic_data PART_FLOW_TABLE=synthetic_data.events_local \
      npx vitest run src/features/part-flow

It checks that history ends at the current counts, never goes negative, and that the change in total active parts
equals parts added minus parts removed by merges or drops (conservation). Passes on the 4-node 26.9 dev cluster for
synthetic_data, nyc_taxi, uk_price_paid, replacing_test and web_analytics, and on a 26.11 scratch table with inserts,
merges, DROP PARTITION and TRUNCATE.

## Open points

- **Table state rule is a first draft, to tune with use** (agreed 2026-12-15). Now: red = max active parts per
  partition ≥ `parts_to_delay_insert`, or failed merges; amber = ≥ half of `parts_to_delay_insert`, or DelayedInserts.
  Not yet considered: RejectedInserts, merge pool saturation, a failed-merge threshold.
- **SELECT on Distributed tables.** The initiator's query_log entry is counted along with the shard entries. Whether its
  SelectedParts also contains other shards' reads is not established: on the dev cluster it equals the shard sum for
  1,717 queries, is lower for 419 and higher for 84.
- **Sources older than 8 days** have no size; their merges count as "unknown source size" and their removals are not
  placed in a group.
- **Drop timing.** A drop is placed at its RemovePart time. TTL part drops (`ttl_only_drop_parts`) are expected to
  follow the same path but have not been observed in a test.
- **Replicated DROP PARTITION** has been tested on a single node only.
- **"Pick a time"** and a rule for which stage is the cause are not built.
