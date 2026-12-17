/**
 * Part lifecycle: data travelling from INSERT (new parts) through background
 * merges (parts compacted) to SELECT (parts read). Proposal:
 * docs/proposals/part-lifecycle.md.
 *
 * Flow accounting, per host (status panel shows the host with the largest active_parts_change):
 *   inserted_parts = NewPart + DownloadPart of level-0 parts (inserted parts, local or fetched)
 *   merged_parts, merges = successful MergeParts: removes length(merged_from) parts, creates 1
 * Merged parts fetched from another replica are left out of both sides, so on a
 * replica that fetches merges instead of running them, merged_parts is undercounted.
 *
 * Failed merge = MergeParts with error NOT IN (0, 236). 236 (ABORTED) is a
 * cancelled merge (shutdown, SYSTEM STOP MERGES, DROP).
 *
 * Every panel honours the dashboard Table filter (`tbl`); empty means all tables.
 */

const queries: string[] = [
  // ═══════════════════ Status ═══════════════════

  `-- @meta: title='Part Lifecycle by Table' group='Part Lifecycle' interval='1 DAY' description='Active parts per partition vs parts_to_delay_insert and parts_to_throw_insert, MergeParts errors, active part growth.'
-- @cell: column=status type=rag green=healthy amber=inserts_delayed,merge_errors,merges_slower_than_inserts red=near_too_many_parts
-- @cell: column=pct_of_throw_limit type=gauge max=100 unit=%
-- @cell: column=failed_merges type=rag green<1 amber<10
-- @cell: column=active_parts_change_trend type=sparkline ref=0 color=#f0883e
-- @part_flow_link: on=table database=database table=table
-- @part_flow_link: on=max_part_count_partition_id database=database table=table partition=max_part_count_partition_id
WITH
    (SELECT toUInt64(value) FROM system.merge_tree_settings WHERE name = 'parts_to_delay_insert') AS delay_limit,
    (SELECT toUInt64(value) FROM system.merge_tree_settings WHERE name = 'parts_to_throw_insert') AS throw_limit
SELECT
    p.database AS database,
    p.table AS table,
    multiIf(
        p.max_part_count_for_partition >= parts_to_throw_insert * 0.9, 'near_too_many_parts',
        p.max_part_count_for_partition > parts_to_delay_insert, 'inserts_delayed',
        f.failed_merges > 0, 'merge_errors',
        p.level_0_parts_older_than_1h >= 10 OR f.active_parts_change > greatest(100, p.active_parts / 5), 'merges_slower_than_inserts',
        'healthy') AS status,
    arrayStringConcat(arrayFilter(x -> x != '', [
        if(r.max_merge_failures_per_part >= 10, concat('same merge failed ', toString(r.max_merge_failures_per_part), ' times'), ''),
        if(f.failed_merges > 0, concat(toString(f.failed_merges), ' failed merges'), ''),
        if(p.max_part_count_for_partition > parts_to_delay_insert, concat('partition ', p.max_part_count_partition_id, ' at ', toString(p.max_part_count_for_partition), ' / ', toString(parts_to_throw_insert), ' parts'), ''),
        if(p.level_0_parts_older_than_1h >= 10, concat(toString(p.level_0_parts_older_than_1h), ' level-0 parts unmerged for over 1 h'), ''),
        if(f.active_parts_change > greatest(100, p.active_parts / 5), concat('active parts +', toString(f.active_parts_change), ' in the last ', formatReadableTimeDelta(toUInt32(now()) - toUInt32(toDateTime({{time_range}})))), '')
    ]), '; ') AS reason,
    f.inserted_parts,
    f.merged_parts,
    f.merges,
    f.active_parts_change,
    f.active_parts_change_trend,
    f.failed_merges,
    r.max_merge_failures_per_part,
    p.active_parts,
    p.max_part_count_partition_id,
    p.max_part_count_for_partition,
    if(t.table_delay_limit > 0, t.table_delay_limit, delay_limit) AS parts_to_delay_insert,
    if(t.table_throw_limit > 0, t.table_throw_limit, throw_limit) AS parts_to_throw_insert,
    if(t.table_delay_limit > 0 OR t.table_throw_limit > 0, 'table', 'server') AS limits_source,
    round(100 * p.max_part_count_for_partition / parts_to_throw_insert, 1) AS pct_of_throw_limit,
    p.level_0_parts_older_than_1h
FROM (
    SELECT
        database,
        table,
        max(host_parts) AS active_parts,
        max(host_max_part_count) AS max_part_count_for_partition,
        argMax(host_max_partition_id, host_max_part_count) AS max_part_count_partition_id,
        max(host_level_0_old) AS level_0_parts_older_than_1h
    FROM (
        SELECT
            host,
            database,
            table,
            sum(parts) AS host_parts,
            max(parts) AS host_max_part_count,
            argMax(partition_id, parts) AS host_max_partition_id,
            sumIf(level_0_old, parts >= 2) AS host_level_0_old
        FROM (
            SELECT
                hostName() AS host,
                database,
                table,
                partition_id,
                count() AS parts,
                countIf(level = 0 AND modification_time < now() - INTERVAL 1 HOUR) AS level_0_old
            FROM {{cluster_aware:system.parts}}
            WHERE active
              AND NOT startsWith(partition_id, 'patch-')
              AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
              AND ({{drill_value:tbl | ''}} = '' OR concat(database, '.', table) = {{drill_value:tbl | ''}})
            GROUP BY host, database, table, partition_id
        )
        GROUP BY host, database, table
    )
    GROUP BY database, table
) AS p
LEFT JOIN (
    SELECT
        database,
        table,
        argMax(h_inserted_parts, h_active_parts_change) AS inserted_parts,
        argMax(h_merged_parts, h_active_parts_change) AS merged_parts,
        argMax(h_merges, h_active_parts_change) AS merges,
        max(h_active_parts_change) AS active_parts_change,
        argMax(h_trend, h_active_parts_change) AS active_parts_change_trend,
        sum(h_failed) AS failed_merges
    FROM (
        SELECT
            host,
            database,
            table,
            sum(b_in) AS h_inserted_parts,
            sum(b_merged_parts) AS h_merged_parts,
            sum(b_merges) AS h_merges,
            sum(b_failed) AS h_failed,
            sum(b_in) - sum(b_merged_parts) + sum(b_merges) AS h_active_parts_change,
            arrayCumSum(arrayMap(
                i -> CAST((groupArray(bucket), groupArray(b_in - b_merged_parts + b_merges)), 'Map(UInt32, Int64)')[i],
                range(toUInt32(24))
            )) AS h_trend
        FROM (
            SELECT
                hostName() AS host,
                database,
                table,
                least(23, intDiv(
                    toUInt32(event_time) - toUInt32(toDateTime({{time_range}})),
                    greatest(1, intDiv(toUInt32(now()) - toUInt32(toDateTime({{time_range}})), 24))
                )) AS bucket,
                toInt64(countIf(event_type IN ('NewPart', 'DownloadPart') AND error = 0
                    AND toUInt32OrZero(splitByChar('_', part_name)[4]) = 0)) AS b_in,
                toInt64(sumIf(length(merged_from), event_type = 'MergeParts' AND error = 0)) AS b_merged_parts,
                toInt64(countIf(event_type = 'MergeParts' AND error = 0)) AS b_merges,
                toInt64(countIf(event_type = 'MergeParts' AND error NOT IN (0, 236))) AS b_failed
            FROM {{cluster_aware:system.part_log}}
            WHERE event_date >= toDate({{time_range}})
              AND event_time > {{time_range}}
              AND event_type IN ('NewPart', 'DownloadPart', 'MergeParts')
              AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
              AND ({{drill_value:tbl | ''}} = '' OR concat(database, '.', table) = {{drill_value:tbl | ''}})
            GROUP BY host, database, table, bucket
        )
        GROUP BY host, database, table
    )
    GROUP BY database, table
) AS f ON f.database = p.database AND f.table = p.table
LEFT JOIN (
    SELECT database, table, max(failures) AS max_merge_failures_per_part
    FROM (
        SELECT hostName() AS host, database, table, part_name, count() AS failures
        FROM {{cluster_aware:system.part_log}}
        WHERE event_date >= toDate({{time_range}})
          AND event_time > {{time_range}}
          AND event_type = 'MergeParts'
          AND error NOT IN (0, 236)
          AND ({{drill_value:tbl | ''}} = '' OR concat(database, '.', table) = {{drill_value:tbl | ''}})
        GROUP BY host, database, table, part_name
    )
    GROUP BY database, table
) AS r ON r.database = p.database AND r.table = p.table
LEFT JOIN (
    SELECT
        database,
        name AS table,
        toUInt64OrZero(extract(engine_full, ' parts_to_delay_insert = ([0-9]+)')) AS table_delay_limit,
        toUInt64OrZero(extract(engine_full, ' parts_to_throw_insert = ([0-9]+)')) AS table_throw_limit
    FROM system.tables
    WHERE engine LIKE '%MergeTree%'
) AS t ON t.database = p.database AND t.table = p.table
ORDER BY indexOf(['near_too_many_parts', 'inserts_delayed', 'merge_errors', 'merges_slower_than_inserts', 'healthy'], status), pct_of_throw_limit DESC, failed_merges DESC
LIMIT 200`,

  // ═══════════════════ Ingest ═══════════════════

  `-- @meta: title='New Parts by Table' group='Part Lifecycle' interval='1 DAY' description='part_log NewPart rows per table.'
-- @cell: column=parts_per_hour type=rag green<300 amber<1800
SELECT
    concat(database, '.', table) AS table_name,
    count() AS new_parts,
    round(count() / greatest(1, (toUInt32(now()) - toUInt32(toDateTime({{time_range}}))) / 3600), 1) AS parts_per_hour,
    toUInt64(quantile(0.5)(rows)) AS median_rows,
    formatReadableSize(quantile(0.5)(size_in_bytes)) AS median_size,
    round(100 * countIf(size_in_bytes < 1048576) / count(), 1) AS pct_under_1mb,
    countIf(error != 0) AS failed
FROM {{cluster_aware:system.part_log}}
WHERE event_date >= toDate({{time_range}})
  AND event_time > {{time_range}}
  AND event_type = 'NewPart'
  AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
  AND ({{drill_value:tbl | ''}} = '' OR concat(database, '.', table) = {{drill_value:tbl | ''}})
GROUP BY database, table
ORDER BY new_parts DESC
LIMIT 100`,

  `-- @meta: title='Insert Pressure by Table' group='Part Lifecycle' interval='1 DAY' description='query_log INSERTs per table with exception_code 252 (TOO_MANY_PARTS), DelayedInserts and RejectedInserts.'
-- @cell: column=too_many_parts type=rag green<1 amber<1
-- @cell: column=delayed_inserts type=rag green<1 amber<100
SELECT
    arrayJoin(tables) AS table_name,
    count() AS inserts,
    countIf(type != 'QueryFinish') AS failed,
    countIf(exception_code = 252) AS too_many_parts,
    sum(ProfileEvents['DelayedInserts']) AS delayed_inserts,
    round(sum(ProfileEvents['DelayedInsertsMilliseconds']) / 1000, 1) AS delayed_seconds,
    sum(ProfileEvents['RejectedInserts']) AS rejected_inserts
FROM {{cluster_aware:system.query_log}}
WHERE event_date >= toDate({{time_range}})
  AND event_time > {{time_range}}
  AND query_kind = 'Insert'
  AND type IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')
  AND NOT startsWith(table_name, 'system.')
  AND NOT startsWith(table_name, '_table_function.')
  AND ({{drill_value:tbl | ''}} = '' OR table_name = {{drill_value:tbl | ''}})
GROUP BY table_name
ORDER BY too_many_parts DESC, delayed_inserts DESC, failed DESC, inserts DESC
LIMIT 100`,

  // ═══════════════════ Merge ═══════════════════

  `-- @meta: title='Inserted Parts vs Merged Parts' group='Part Lifecycle' interval='1 DAY' description='Level-0 NewPart and DownloadPart rows, sum(length(merged_from)) and count of successful MergeParts, per 10 min.'
-- @chart: type=grouped_line group_by=t value=inserted_parts,merged_parts,merges style=2d
SELECT
    toStartOfInterval(event_time, INTERVAL 10 MINUTE) AS t,
    countIf(event_type IN ('NewPart', 'DownloadPart') AND error = 0
        AND toUInt32OrZero(splitByChar('_', part_name)[4]) = 0) AS inserted_parts,
    sumIf(length(merged_from), event_type = 'MergeParts' AND error = 0) AS merged_parts,
    countIf(event_type = 'MergeParts' AND error = 0) AS merges
FROM {{cluster_aware:system.part_log}}
WHERE event_date >= toDate({{time_range}})
  AND event_time > {{time_range}}
  AND event_type IN ('NewPart', 'DownloadPart', 'MergeParts')
  AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
  AND ({{drill_value:tbl | ''}} = '' OR concat(database, '.', table) = {{drill_value:tbl | ''}})
GROUP BY t
ORDER BY t`,

  `-- @meta: title='Merge Outcomes' group='Part Lifecycle' interval='1 DAY' description='part_log MergeParts rows per 10 min by error; 236 (ABORTED) shown as cancelled.'
-- @chart: type=stacked_bar group_by=t value=merges series=outcome orientation=v style=2d
SELECT
    toStartOfInterval(event_time, INTERVAL 10 MINUTE) AS t,
    multiIf(error = 0, 'succeeded', error = 236, 'cancelled', concat('failed: ', errorCodeToName(error))) AS outcome,
    count() AS merges
FROM {{cluster_aware:system.part_log}}
WHERE event_date >= toDate({{time_range}})
  AND event_time > {{time_range}}
  AND event_type = 'MergeParts'
  AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
  AND ({{drill_value:tbl | ''}} = '' OR concat(database, '.', table) = {{drill_value:tbl | ''}})
GROUP BY t, outcome
ORDER BY t`,

  `-- @meta: title='Failing Merges by Target Part' group='Part Lifecycle' interval='7 DAY' description='part_log MergeParts rows with error NOT IN (0, 236) (236 = ABORTED, cancelled), grouped by part_name.'
-- @cell: column=failures type=rag green<1 amber<10
SELECT
    hostName() AS host,
    concat(database, '.', table) AS table_name,
    part_name AS target_part,
    errorCodeToName(any(error)) AS error_name,
    count() AS failures,
    toString(min(event_time), 'UTC') AS first_failure,
    toString(max(event_time), 'UTC') AS last_failure,
    any(length(merged_from)) AS source_parts,
    substring(any(exception), 1, 300) AS exception
FROM {{cluster_aware:system.part_log}}
WHERE event_date >= toDate({{time_range}})
  AND event_time > {{time_range}}
  AND event_type = 'MergeParts'
  AND error NOT IN (0, 236)
  AND ({{drill_value:tbl | ''}} = '' OR concat(database, '.', table) = {{drill_value:tbl | ''}})
GROUP BY host, database, table, part_name
ORDER BY failures DESC
LIMIT 100`,

  // ═══════════════════ Active Parts ═══════════════════

  `-- @meta: title='Partitions by Merge Level' group='Part Lifecycle' description='Active system.parts per partition_id by level.'
-- @cell: column=pct_of_throw_limit type=gauge max=100 unit=%
-- @cell: column=oldest_level_0_part_minutes type=rag green<60 amber<1440
WITH
    (SELECT toUInt64(value) FROM system.merge_tree_settings WHERE name = 'parts_to_delay_insert') AS delay_limit,
    (SELECT toUInt64(value) FROM system.merge_tree_settings WHERE name = 'parts_to_throw_insert') AS throw_limit
SELECT
    p.host,
    concat(p.database, '.', p.table) AS table_name,
    p.partition_id,
    p.parts,
    p.level_0,
    p.level_1_to_3,
    p.level_4_plus,
    p.oldest_level_0_part_minutes,
    if(t.table_delay_limit > 0, t.table_delay_limit, delay_limit) AS parts_to_delay_insert,
    if(t.table_throw_limit > 0, t.table_throw_limit, throw_limit) AS parts_to_throw_insert,
    if(t.table_delay_limit > 0 OR t.table_throw_limit > 0, 'table', 'server') AS limits_source,
    round(100 * p.parts / parts_to_throw_insert, 1) AS pct_of_throw_limit,
    p.size_on_disk
FROM (
    SELECT
        hostName() AS host,
        database,
        table,
        partition_id,
        count() AS parts,
        countIf(level = 0) AS level_0,
        countIf(level BETWEEN 1 AND 3) AS level_1_to_3,
        countIf(level >= 4) AS level_4_plus,
        if(countIf(level = 0) = 0 OR count() < 2, 0,
           intDiv(toUInt32(now()) - toUInt32(minIf(modification_time, level = 0)), 60)) AS oldest_level_0_part_minutes,
        formatReadableSize(sum(bytes_on_disk)) AS size_on_disk
    FROM {{cluster_aware:system.parts}}
    WHERE active
      AND NOT startsWith(partition_id, 'patch-')
      AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
      AND ({{drill_value:tbl | ''}} = '' OR concat(database, '.', table) = {{drill_value:tbl | ''}})
    GROUP BY host, database, table, partition_id
) AS p
LEFT JOIN (
    SELECT
        database,
        name AS table,
        toUInt64OrZero(extract(engine_full, ' parts_to_delay_insert = ([0-9]+)')) AS table_delay_limit,
        toUInt64OrZero(extract(engine_full, ' parts_to_throw_insert = ([0-9]+)')) AS table_throw_limit
    FROM system.tables
    WHERE engine LIKE '%MergeTree%'
) AS t ON t.database = p.database AND t.table = p.table
ORDER BY pct_of_throw_limit DESC, p.parts DESC, p.oldest_level_0_part_minutes DESC
LIMIT 100`,

  // ═══════════════════ Read ═══════════════════

  `-- @meta: title='Parts Read per SELECT by Table' group='Part Lifecycle' interval='1 DAY' description='query_log SELECTs on one MergeTree table: ProfileEvents SelectedParts vs SelectedPartsTotal.'
-- @cell: column=avg_selected_parts type=rag green<50 amber<300
SELECT
    tables[1] AS table_name,
    count() AS selects,
    round(avg(ProfileEvents['SelectedParts']), 1) AS avg_selected_parts,
    round(avg(ProfileEvents['SelectedPartsTotal']), 1) AS avg_selected_parts_total,
    round(100 * sum(ProfileEvents['SelectedParts']) / greatest(1, sum(ProfileEvents['SelectedPartsTotal'])), 1) AS pct_parts_selected,
    max(ProfileEvents['SelectedParts']) AS max_selected_parts,
    round(100 * countIf(hasTokenCaseInsensitive(query, 'final') OR Settings['final'] = '1') / count(), 1) AS pct_with_final,
    formatReadableSize(quantile(0.95)(memory_usage)) AS p95_memory,
    countIf(type != 'QueryFinish') AS failed
FROM {{cluster_aware:system.query_log}}
WHERE event_date >= toDate({{time_range}})
  AND event_time > {{time_range}}
  AND query_kind = 'Select'
  AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
  AND length(tables) = 1
  AND tables[1] IN (
      SELECT concat(database, '.', name) FROM system.tables
      WHERE engine LIKE '%MergeTree%' AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema'))
  AND ({{drill_value:tbl | ''}} = '' OR tables[1] = {{drill_value:tbl | ''}})
GROUP BY table_name
ORDER BY avg_selected_parts DESC
LIMIT 100`,
];

export default queries;
