# PostgreSQL metadata export

The DataFusion connector can import a private JSON export without a PostgreSQL connection. `postgres_import::validate_bundle` takes a `PgExportBundle` and a caller-assigned version string. It validates the entire export before returning a `ValidatedImport`. This adapter does not select access paths or change the logical advisor.

| PostgreSQL | Format | Inputs |
| --- | --- | --- |
| 17 | 1 | Logical snapshot only. The original per-gather setting is retained, but `parallel_worker_limit()` returns zero. |
| 19 | 2 | Logical snapshot plus PG19 cost settings, table worker overrides and index sizes. |

Other server/format pairs fail. `planning_metadata()` rejects format 1 rather than supplying PG19 defaults.

## Collect a private export

Run this only against a database you are authorized to inspect. Table names, most-common values (MCVs) and histogram boundaries can reveal sensitive data. Do not publish or commit the output.

```sh
(set -C; umask 077
 psql -X -q -A -t -v ON_ERROR_STOP=1 -v export_schema=public \
   -f scripts/postgres-advisor/export.sql > new-private-catalog.json)
```

The [exporter](../scripts/postgres-advisor/export.sql) uses the caller's `psql` environment, a read-only repeatable-read transaction and a 30-second statement timeout. It reads catalogs, statistics and relation sizes, not table rows. It does not run `ANALYZE` or read index metapages. Collection time identifies the export, not a reproducible version of external data. Refresh stale statistics separately with appropriate permission.

## What the importer retains

- `bundle()` preserves the source, settings, constraints, statistics and index definitions, including unsupported indexes. One export covers one schema. Tables and indexes share its name space; duplicate names fail. Key order, direction, null ordering, operator classes and collations stay distinct from ordered `INCLUDE` columns.
- `snapshot()` supplies Arrow schemas and core estimates for ordinary nonpartitioned tables. Supported built-ins are integers, floats, boolean, text, varchar, date and bounded numeric types representable as Decimal128. The importer checks type names against OIDs and retains typmods. Negative `reltuples` means unknown. Negative `n_distinct` scales by total rows, not non-null rows.
- MCV frequencies use total rows. The histogram covers non-null rows outside **all** source MCVs, including entries omitted by core limits. Its endpoints are not semantic min/max bounds. Datum strings preserve decimal precision. Unsupported interpolation, narrow scalar types and unknown or nondeterministic text collations retain raw statistics. `pg_stats` does not supply the sample size.
- For estimates only, a comparison between a `Date32` column and a constant string cast to `Date32` uses the same statistics as a typed date literal. Only valid `YYYY-MM-DD` dates with years 0001–9999 qualify. Other casts retain the fallback estimate. The executable expression does not change.
- Core keys require validated, nondeferrable constraints and non-null unique columns. PG19 also requires explicit enforcement. Cross-schema and nullable composite foreign keys stay raw. `warnings()` reports conversion limits.
- `planning_metadata()` maps known table estimates and compatible unique B-trees under bare, schema-qualified and `pg`-qualified names. Only valid, ready, live, immediate, nonpartial single-key B-trees with a supported built-in default operator class and matching ordering qualify. `INCLUDE` positions can repeat key columns without extending the key. Historical exports without `immediate` or `check_xmin` retain the index only in the bundle. The adapter also omits indexes with `indcheckxmin` set from core metadata: offline planning cannot verify the target transaction's visibility horizon, even if the index has since become usable. Estimated pages and rows remain separate from main-fork bytes, heap visibility and column correlation. Query-specific total heap pages remain unset. Worker caps do not predict actual launches.

## Optional PG19 measurement

For a trusted offline capture, add `"measured_height": {"version": 1, "fastlevel": 0}` to the **individual index object** in format 2. Use the same database, schema, table, index and capture as the export. Version 1 records the B-tree metapage's `fastlevel`, the level used by PostgreSQL 19's `_bt_getrootheight`. Zero is valid for a leaf-only tree. PostgreSQL also reports zero for an empty tree without a root. Missing or null means unknown; the importer never derives height from index size. Do not attach a measurement from another snapshot. The importer checks the format and index kind, not the provenance of measurements.

Run `cargo test --locked -p optd-datafusion --test postgres_import` for synthetic export round trips and offline search. To time in-memory decoding, validation and mapping separately, add `time_pg19_import -- --ignored --nocapture` on an idle host.
