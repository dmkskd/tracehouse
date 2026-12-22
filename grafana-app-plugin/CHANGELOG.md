# Changelog

All notable changes to the TraceHouse Grafana plugin will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.24.0] - 2026-12-22

### New features

- **Merges:** Experimental Part flow, to trace `TOO_MANY_PARTS` back to merges and inserts.
- **Analytics:** Dashboard tables link to a table or partition in Part flow.

### Improvements

- **Time Travel:** Overview range uses the shared time range picker.
- **Analytics:** Panel descriptions use ClickHouse column and event names.
- **Analytics:** Fullscreen for table results.

### Bug fixes

- **Analytics:** JSON Columns Inventory lists columns without materialized subcolumns.

## [0.23.2] - 2026-12-10

### New features

- **Merge X-Ray:** CPU cores over time, vertical merge column bands and a reason when a merge has no samples.
- **Merges:** Vertical / Horizontal marker and filter, and replica fetches labelled Replica Fetch.
- **Analytics:** Part Lifecycle dashboard.

### Bug fixes

- **Analytics:** Correct materialized subcolumns count in the JSON dashboard.

## [0.23.1] - 2026-12-08

### New features

- **Queries:** Latency trend column, column sorting, filters and a columns menu.
- **Merges:** Column filters and a columns menu.
- **Overview:** Operational events shown in the 3D arena.

### Improvements

- **Query Details:** Redesigned History latency chart.
- **Queries:** Richer hover preview.
- **Overview:** Consistent Aggregated / By Server controls and more camera controls.
- **Object Browser:** Experimental isometric view, minimap, drag-to-pan and database focus.

### Bug fixes

- **Security:** Hardened value escaping in generated and drill-down SQL.

## [0.23.0] - 2026-11-25

### New features

- **Object Browser (beta):** A read-only view of relationships and configured access paths for tables, users, roles, and other objects.
- **Analytics:** An Access dashboard and an `@object_link` directive to open objects in the Object Browser.

### Improvements

- **Time Travel:** Added configurable memory and duration thresholds, with options to include queries that failed before starting and TraceHouse's own queries.

## [0.22.1] - 2026-11-20

### Bug fixes

- **Grafana plugin:** Scoped CSS to plugin components.
- **Grafana plugin:** Namespaced browser storage keys under `dmkskd-tracehouse-app:`. Existing settings are copied to the new prefixed keys and the old keys are kept, so a rollback finds the settings as they were before the upgrade.

## [0.22.0] - 2026-11-19

### New features
- **Time Travel:** Added a Sankey view from the pinned resource preview, breaking down resource usage by activity, table, and operation.

## [0.21.2] - 2026-11-15

### Improvements
- **Time Travel:** Improved server selection with search for larger clusters and responsive Aggregated / By Server controls.

## [0.21.1] - 2026-11-13

### Improvements
- **Time Travel:** Activity tooltip highlights active bands and lists the largest first.
- **Time Travel:** Faster hover when zoomed in.

### Bug fixes
- **Time Travel:** Fixed X-Ray window samples query on `query_metric_log`.

## [0.21.0] - 2026-11-12

### New features
- **Analytics:** Added operational event overlays with filters, detail links, and shared-link support.
- **Analytics:** Added drag-to-zoom across the dashboard, with Zoom out to restore previous ranges.

### Improvements
- **Time Travel:** Failed operations now show red hatching and error codes in the 2D timeline.
- **Time Travel:** Improved hover tooltips for server usage and active operations.
- **Monitoring Capabilities:** More precise permission checks when connecting.

### Bug fixes
- **Time Travel:** Fixed CPU capacity detection treating multi-core servers as having one core.
- **Time Travel / Merges:** Fixed details, logs, and X-Ray mixing merge or mutation retries across attempts and servers.

## [0.20.0] - 2026-11-10

This release's highlight is support for ClickHouse clusters configured with a timezone other than UTC, where TraceHouse used to show shifted or missing data ([#5](https://github.com/dmkskd/tracehouse/issues/5)).

### New features
- **Grafana:** Data links on time series panels can open TraceHouse at the clicked point in time (`th_at`, `th_pad`, `th_from`, `th_to`), on the Queries, Merges, Events, and Time Travel pages. The demo stack includes a linked copy of the ClickHouse mixin dashboard.
- **Analytics:** New `@merge_link` directive: clicking a merge in a chart or table opens it on the Merges page. The merge panels in Merge Analytics and the Knowledge Base use it.
- **Events:** Error events now show the current `system.errors` state for that error: whether it occurred again since, or the server restarted.

### Improvements
- **Analytics:** New "Preview on hover" option in the dashboard list shows a live preview of a dashboard while you hover over its card. It is off by default.

### Bug fixes
- Fixed timestamps when the ClickHouse server runs in a timezone other than UTC. Time Travel charts showed shifted or missing points, and Analytics dates could be off by one day.
- **Merges:** Fixed duplicate or stale rows when sorting merge activity that contains several retries of the same part.

### Security
- Updated dependencies to address npm audit findings.

## [0.19.3] - 2026-10-26

### Improvements
- **Overview:** Clicking a block in the resource arena now opens a live details panel.
- **Queries / Merges:** Links to a running or just-finished operation now wait for it instead of reporting "not found".

## [0.19.2] - 2026-10-22

### New features
- **X-Ray:** Queries can now be inspected from the built-in `system.query_metric_log` (ClickHouse 24.10+), without installing the TraceHouse sampler.
- **Analytics:** Dashboards can embed their own SQL; export can include queries, and import creates an independent copy.
- **Analytics:** New `@summary` directive shows result-wide totals above a chart or table.

### Improvements
- **Overview:** The resource arena now shows recently finished queries and merges, not only running ones.
- **Query Details:** The execution plan can be shown in ClickHouse plan order as well as data-flow order.
- **Time Travel / Overview:** Chart heights now adapt to the screen size.
- **Analytics:** Merge Analytics now shows where merge CPU and time go by table, level, result size, and reason.

### Bug fixes
- **Time Travel:** Fixed lag when hovering the chart.
- **Queries:** Query comparison no longer drops selected queries when auto-refresh pushes them out of the list.

## [0.19.1] - 2026-09-14

### Improvements
- **Query Details:** Redesigned the Overview tab: identity and status on one line, the SQL and any error, one summary block, then the links to the other tabs.
- **Overview:** Redesigned the main page: a compact vitals row, and uniform destination cards that each lead with the question they answer instead of a per-card mix of sparklines and bars.
- **Time Travel:** The Operations table now shows a plain User column, and only labels a merge when its reason is notable (TTL, mutation, lightweight delete).

### Bug fixes
- **X-Ray / Time Travel:** Fixed missing labels in the 3D views when TraceHouse is opened from a local file.

## [0.19.0] - 2026-09-12

### New features
- **Query Details:** New Flow view on the Distributed tab, showing an execution step by step across initiator and shards.
- **Query Details:** Overview now splits query time into work and waiting (CPU, queue, disk, network), plus a "Parked" remainder.
- **Analytics:** New "Wait Breakdown" dashboard: work vs waiting per query shape, over time, and by user.
- **Link Sharing:** Every page now keeps its state in the URL, so a shared link reopens the same view, filters, and time range.

### Improvements
- **System Map:** Added light mode and more metrics, simplified the map, and refreshed the catalog to ClickHouse 26.8.
- **X-Ray:** Disk, CPU, and network wait are now shown separately instead of as one figure.
- **Time Travel:** The separate query, merge, and mutation tables below the timeline are now one Operations list, sortable by memory, CPU, network, or disk.
- **Merges:** A TTL merge that drops a whole part is now labelled as such, not as no rows removed.
- **Query Details:** The time breakdown now names the thread time and thread count behind it, giving the "Parked" share context.

### Bug fixes
- **Queries:** Sorting by a column other than start time now ranks running and completed queries as one list.
- Copying SQL, links, and tables now works when TraceHouse is served over plain HTTP.

### Security
- Updated the `js-cookie` and `uuid` dependencies to address npm audit findings.

## [0.18.6] - 2026-08-17

### Improvements
- **Monitoring Capabilities:** Unavailable features now indicate whether they require a newer ClickHouse version or simply need to be enabled.
- **Analytics:** Renamed the "App Query Cost" dashboard to "TraceHouse Query Cost".
- **Analytics:** Cosmetic fixes to Dashboard Focus mode.

### Bug fixes
- **Grafana:** Fixed the navigation menu and breadcrumb staying on the previous page.

## [0.18.5] - 2026-08-05

### Improvements
- **Time Travel:** Added a link to the Analytics "Workload Breakdown" dashboard for a precise view of the sampled totals.

### Bug fixes
- Database, table, and column names are now escaped in queries, fixing identifiers that contain backticks or backslashes.

## [0.18.4] - 2026-07-31

### Improvements
- **Merges:** Failed merges and mutations can now be filtered by one or more ClickHouse error codes, with suggestions based on the current results.
- **Events:** Added a Merges lane for failed merges, mutations, and MergeTree part operations.

### Bug fixes
- **Merges:** Fixed a bug where filters ran after the result limit, causing failed merges to be missed.
- **Merges:** Fixed failed details being replaced by another replica's successful merge.
- **Queries / Merges:** Fixed running activity outside the selected time range.

## [0.18.3] - 2026-07-31

### Improvements
- **Queries / Merges:** You can now select multiple values for the same filter and use quick presets for running, recent, failed, and slow activity.
- **Queries:** Failed queries can now be filtered by one or more ClickHouse error codes, with suggestions based on the current results.
- **Time Travel:** Enhanced the timeline navigator with Average, Maximum, and Change views, adaptive scales, and smooth navigation through historical data.
- **Events:** Reduced initial collection to 100 events per source and added a visible truncation indicator.
- **Analytics Dashboards:** Panels that require a newer ClickHouse version now show a clear compatibility message instead of failing.

### Bug fixes
- **Events:** Fixed event lists failing to load on ClickHouse versions earlier than 24.1 by using a compatible query when distributed `LIMIT BY` is unavailable.
- **Queries:** Query history now includes ClickHouse `ExceptionBeforeStart` errors, and server filters use the server's actual `hostName()` instead of connection aliases. Query details now also load on ClickHouse 23.8.
- **Mutations:** Fixed the Mutations view on ClickHouse 23.8. Active and completed mutations now load, with a warning that this version cannot identify killed mutations.
- **Distributed Query Analysis:** The query topology view now works on ClickHouse 23.8 through 24.8. These versions provide less processor detail than ClickHouse 25.3+, so TraceHouse uses the available query data and explains the limitation.
- **Grafana:** Preserved repeated URL parameters so multi-value filters survive navigation and reloads.
- **Cluster Connections:** Feature availability is now rechecked after connecting to or switching clusters, preventing stale results and unnecessary errors in ClickHouse logs.

### Security
- Updated DOMPurify and Immutable dependencies to address npm audit findings.

## [0.18.2] - 2026-07-29

### Improvements
- **Time Travel:** Added Overall and Per server views with multi-server selection.
- **Time Travel:** Overall CPU and memory now use total usage and capacity across selected servers.

## [0.18.1] - 2026-07-27

### Bug fixes
- Fixed time-range handling across Events, Analytics, Queries, Merges, and Time Travel by normalizing custom ranges and generated ClickHouse timestamps to explicit UTC, preventing time shifts when the browser and ClickHouse server use different time zones.

## [0.18.0] - 2026-07-27

### New features
- **Events:** New view for investigating errors, failures, restarts, and related ClickHouse activity.
- **Time Travel:** Added event correlation to the Timeline.
- **Query Analysis:** Added [`EXPLAIN ANALYZE`](https://clickhouse.com/docs/reference/statements/explain#explain-analyze).
- **Analytics / Dashboards:** Added Focus mode for exploring large dashboards one panel at a time.

### Improvements
- Reorganized the top navigation and grouped additional functionality under **More**.
- **Queries / Merges:** Unified running and historical activity in a consistent view.

### Bug fixes
- Fixed a CSS issue affecting the Running and History tabs on the Queries and Merges pages.

## [0.10.0] - 2026-02-17

### Features
- Analytics page with 3D surface visualizations for query and merge patterns
- Merge tracker with real-time progress, throughput, and X-ray drill-down
- Time Travel replay for parts, merges, and table evolution over any time window
- Query analysis with breakdowns by user, query kind, and status
- Cluster topology view with shard/replica status and resource utilization
- Engine Internals browser for MergeTree parts, partitions, and storage policies
- Database Explorer for browsing tables, columns, and storage details
- Replication monitoring with queue depth, log lag, and sync status
- Overview dashboard with cluster health: CPU, memory, queries, merges, replication lag
- Configurable refresh rates with admin controls to limit aggressive polling
