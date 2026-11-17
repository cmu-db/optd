# PostgreSQL metadata export format 1

The PostgreSQL advisor consumes metadata, not a live database connection. The user
runs `scripts/postgres-advisor/export.sql` with their own PostgreSQL 17 client and
credentials. Neither the frontend nor the planning API needs a PostgreSQL URL.

## Collect explicitly; keep the file private

```sh
# Refuse to overwrite an existing file; create sensitive output owner-readable only.
(set -C; umask 077
 psql -X -q -A -t -v ON_ERROR_STOP=1 -v export_schema=public \
   -f scripts/postgres-advisor/export.sql > new-private-catalog.json)
```

Connection/authentication stay in the user's ordinary `psql` environment. `-X`
disables local startup scripts. The SQL opens a read-only repeatable-read transaction,
uses catalog/statistics views and built-in functions, and has a statement timeout.
It does not run ANALYZE, scan source tables, or execute submitted advisor SQL.

**ANALYZE is separate and optional.** Run it deliberately beforehand only with the
appropriate privileges and resource/locking consent. Export never recollects stale
statistics automatically. Missing statistics remain unknown, not zero.

MCVs and histogram boundaries can contain real names, identifiers and customer
values. Database/table/column names can also be sensitive. Do not commit or publish
an arbitrary export, put it into static site assets, or send it to a public demo.
Collection time identifies metadata collection, not external data time travel.

## Package shape

`PgExportBundle` is the strict serde contract in
`optd/connectors/datafusion/src/postgres_import.rs`:

- `format_version`: exactly 1.
- `source`: server version, database/schema, collection time, encoding/collation,
  method, optional known sample-row count and sensitivity declaration. `pg_stats`
  does **not** expose an actual sample size; this exporter emits null.
- `settings`: only whitelisted planner cost/cache/memory/collapse/parallel settings,
  never credentials or an unrestricted settings dump.
- `relations`: exact names/kinds, estimated rows/pages, visibility/size metadata,
  ordered columns and source attnums, type OIDs/names/typmods/nullability/collation,
  declared constraints, and full index definitions/usability/key/include metadata.

Each column retains null fraction, raw signed NDV, width, physical-order correlation,
MCV values/frequencies and histogram bounds. Datum arrays contain **typed textual
values** obtained through PostgreSQL JSON conversion, not a split of array display
text. Decimal values do not round-trip through a floating-point JSON number. Physical
correlation is not a cross-column correlation statistic.

## Validation and normalization

`validate_bundle` finishes validation/conversion before returning a ready snapshot.
Unsupported relation kinds/types and inconsistent source identities/statistical
populations fail the entire import; no partial schema becomes ready. All original
metadata remains available inside a successfully validated artifact, including
unsupported expression/partial/specialized index definitions.

The supported schema subset is ordinary nonpartitioned heap tables with built-in
integer, boolean, float, text/varchar, date and bounded numeric types. Numeric must
fit Arrow Decimal128 exactly (precision 1–38, representable scale). Built-in names
must agree with their PostgreSQL OIDs. Source typmods are retained explicitly. Narrow
int2/float4 schemas/basic statistics can be retained without inventing a core scalar
representation for their richer distributions. Views, partitions, domains, enums,
arrays and other unsupported types do not silently become substitute tables/types.

Conversion rules:

- Negative `reltuples` means unknown, not zero or an exact count.
- Negative `n_distinct` scales by estimated **total** rows; non-null frequencies
  separately use `1 - null_frac`. Counts/NDVs remain estimates in full-table units.
- MCV frequencies are fractions of total rows. Rounding is reconciled against the
  non-null population, and omitted MCV mass is not reassigned to the PG histogram.
- Histograms represent non-null, non-MCV residual mass. Bounded numeric/date intervals
  are deliberately merged and converted to the core's nonoverlapping representation.
  Unsupported interpolation/collation stays raw with warnings, not a fake zero.
- Histogram endpoints are never copied into semantic observed min/max bounds.
- Completeness and collection provenance do not imply an exact measurement or known
  sampling size. Core equality/range estimation consumes compatible distributions;
  population-changing operators invalidate them.
- Only validated, nondeferrable, enforced non-null unique keys are asserted to core
  analyses. Supported FK mappings must target such an imported key with matching
  types/arity. Nullable composite or cross-schema relationships remain explicit raw
  metadata rather than guessed semantic facts.

Metadata is a cache and may be stale relative to source data/schema. There is no
background recollection, automatic stale-statistics fallback, or promise that the
source database remains unchanged after export.
