# Curated PostgreSQL basic metadata fixtures

These are real schema/basic-statistics artifacts from disposable PostgreSQL 17.9
with pg_hint_plan 1.7.0, loaded from the repository's TPC-H SF 0.1 and JOB parquet
inputs using `scripts/postgres-advisor/local.sh`. They contain no execution timings,
actual-row measurements, MCV/customer values, credentials, or connection strings.

- `tpch-sf0.1-basic.json`: customer, orders, lineitem; covers flat TPC-H q3.
- `job-1a-basic.json`: company_type, info_type, movie_companies, movie_info_idx,
  title; covers JOB 1a. Complete source tables were loaded, not synthetic tuples.

The files use `PlanningSnapshot`'s serde representation. PostgreSQL `ANALYZE`
statistics are estimates: negative NDV fractions are scaled by estimated table rows;
non-null frequencies account for null fractions. Histograms are **not** used as
min/max bounds. These initial fixtures intentionally contain no rich distributions
or semantic key relationships inferred from statistics. Schema nullability comes
from PostgreSQL attributes, including declared primary-key NOT NULL behavior.

Versions identify frozen metadata inputs, not external data snapshots or automatic
freshness guarantees. Coverage is limited to the named tables; these are not full
TPC-H/JOB workload or performance results. The harness records fresh artifacts and
hint-enforcement/equivalence evidence only under ignored `.pi/pg-advisor/` paths;
it never silently regenerates these committed inputs or unrelated SLT expectations.
