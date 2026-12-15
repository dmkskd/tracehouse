# Part flow (experimental)

Analytics → Part flow, next to Part lifecycle, for comparing the two. Entry point `PartFlow.tsx`. SQL is in
`queries.ts` (feature-local for now; it moves to `packages/core` once the design settles). Table and shard discovery
is imported from `../part-lifecycle/topology`.

## What is counted

- **Scope.** All shards counts one replica per shard, because replicas hold copies. A shard view counts one chosen replica.
- **Active parts now:** `system.parts`, active, on the counted replicas. Size groups: L0 = `level = 0`, others by `bytes_on_disk`.
- **Active parts per minute:** worked back from now. Each created part (NewPart, MergeParts, MutatePart, DownloadPart)
  adds one to its group; each merge or mutation source removes one from its group. The interval ends at the server's
  current time, so the last minute matches `system.parts`.
- **Downloaded merges.** A replica that fetches a merged part logs DownloadPart without sources. The sources come from
  the MergeParts event with the same part name on another replica of the same shard. Inserted parts can already be
  level 1 (seen on ReplacingMergeTree here), so level does not identify a merged part.
- **In / out per minute:** NewPart plus DownloadPart that no merge produced; parts removed by merges = sources − 1.
- **Inserts, SELECT, limits, failed merges, merge pool:** every replica of the counted shards. Limits use the busiest
  partition on any of them and the table's own `parts_to_delay_insert` / `parts_to_throw_insert`, else the server default.

## Checks

`queries.integration.test.ts` runs the real queries on a live server (opt-in, read-only):

    PART_FLOW_CH_URL=http://localhost:8123 PART_FLOW_CLUSTER=synthetic_data PART_FLOW_TABLE=synthetic_data.events_local \
      npx vitest run src/features/part-flow

It checks that history ends at the current counts, never goes negative, and that the change in total active parts
equals parts added minus parts removed (conservation). Passes on the 4-node 26.9 dev cluster for synthetic_data,
nyc_taxi, uk_price_paid and replacing_test.

## Open points

- **SELECT on Distributed tables.** The initiator's query_log entry is counted along with the shard entries. Whether its
  SelectedParts also contains other shards' reads is not established: on the dev cluster it equals the shard sum for
  1,717 queries, is lower for 419 and higher for 84.
- **Sources older than 8 days** have no size; their merges count as "unknown source size" and their removals are not
  placed in a group.
- **Mutations fetched by a replica** (DownloadPart of a mutated part) add a part without removing its source.
- **DROP PARTITION, TRUNCATE and TTL part drops** remove parts without a merge event and are not subtracted.
- **"Pick a time"** and a rule for which stage is the cause are not built.
