# Curated PostgreSQL basic metadata fixtures

These are real schema/basic-statistics artifacts from disposable PostgreSQL 17.9
with pg_hint_plan 1.7.0, loaded from the repository's TPC-H SF 0.1 and JOB parquet
inputs using `scripts/postgres-advisor/local.sh`. They contain no execution timings,
actual-row measurements, MCV/customer values, credentials, or connection strings.

- `tpch-sf0.1-all-basic.json`: all eight TPC-H tables at SF0.1; used by the live advisor.
- `job-all-basic.json`: all 21 JOB tables, loaded from complete repository source parquet files; used by the live advisor.
- `tpch-sf0.1-basic.json`: retained original customer/orders/lineitem fixture for exact frozen Q3 regression evidence.
- `job-1a-basic.json`: retained original five-table fixture for exact frozen JOB 1a regression evidence.

The files use `PlanningSnapshot`'s serde representation. PostgreSQL `ANALYZE`
statistics are estimates: negative NDV fractions are scaled by estimated table rows;
non-null frequencies account for null fractions. Histograms are **not** used as
min/max bounds. These initial fixtures intentionally contain no rich distributions
or semantic key relationships inferred from statistics. Schema nullability comes
from PostgreSQL attributes, including declared primary-key NOT NULL behavior.

Versions identify frozen metadata inputs, not external data snapshots or automatic
freshness guarantees. All-table coverage supplies schema/statistics for the workloads,
not a guarantee that every query can be optimized or hinted. These are not workload
execution or performance results. The harness records fresh artifacts and
hint-enforcement/equivalence evidence only under ignored `.pi/pg-advisor/` paths;
it never silently regenerates these committed inputs or unrelated SLT expectations.

To collect all-table evidence explicitly, run `bash scripts/postgres-advisor/local.sh collect-all`
locally (requires all parquet inputs and up to 12 GiB for the disposable PostgreSQL
fixture). This loads all tables, runs ANALYZE, writes snapshots/source statistics
under ignored `.pi/pg-advisor/<nonce>/`, and removes its owned container. Review and
copy snapshots deliberately; runtime planning never recollects them.

Current all-table snapshot SHA256:
- TPC-H: `c52196f55924f9f10d83564b23fe7e66ca198ac22ea01bbb85b2437c5f34b705`
- JOB: `c395df3e5fa02a7dd225d30e68f95b0cf790191b0ff67b04be3fa9db709ca7b3`

The historical API dataset ID `job-1a` is retained for client compatibility; it now
selects `pg17.9-hint1.7.0-job-all-basic-v1`, not the old five-table metadata.
