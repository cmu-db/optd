# PostgreSQL join-order advisor

`optd_datafusion::postgres_advisor::plan_sql` is a planning-only Rust API. It binds
SQL against caller-supplied schemas and statistics, runs the regular optd logical
optimizer, and returns a nested `pg_hint_plan` `Leading` recommendation on the
**original SQL**. It does not connect to PostgreSQL or execute submitted SQL.

## Inputs and outputs

`PlanningSnapshot` selects one catalog namespace, schema, caller-assigned version,
and table metadata. Each `PlanningTable` contains its exact name, Arrow schema,
and optional `optd_core::TableStatistics`. Missing statistics remain unknown; the
optimizer may use default estimates and the response reports a warning. Schema-only
table providers explicitly fail if scanned; they are not empty executable tables.

The caller is responsible for the metadata's provenance and validity. The version
identifies the supplied artifact, not the current state of an external database.
Changing PostgreSQL data does not update a supplied snapshot automatically.

`PlanningOutput` contains both the native `PlannedQuery` and a serializable
`PlanningResponse`:

- `catalog_version` and byte-preserved `original_sql`;
- `hinted_sql` and a list of hint strings;
- a structured join tree with original scan occurrences and SQL aliases;
- optimizer pass trees/profiles and warnings.

All cardinalities and costs are **estimates**. Logical costs are optd work proxies,
not PostgreSQL cost units, latency predictions, actual rows, or execution results.
Pass durations measure the optimizer itself, not the submitted query's execution.

## Supported SQL boundary

The initial capability supports one SELECT query block over ordinary tables in the
selected schema, with inner/cross joins. Table aliases are case-aware; repeated
references to the same table need distinct aliases. Quoted aliases are escaped for
hint syntax, and comment delimiters/control characters in hint identifiers are
rejected. Aliases are mapped from SQL occurrences through optimizer scan/rename
nodes, not reconstructed from visualization labels.

CTEs, subqueries, set operations, outer/semi/anti joins, table functions, SELECT
INTO, row locks, multiple statements, existing hint comments, and unsupported scalar
functions fail explicitly. A conservative function allowlist excludes functions
with external effects. Successful binding also requires support in the existing
DataFusion-to-optd logical bridge; PostgreSQL dialect parsing does not imply full
PostgreSQL language/type/operator compatibility.

The API limits SQL to 32 KiB, eight table occurrences, 1,024 expression nodes, and
expression/parser depth 48. Catalogs have at most 256 tables and 256 columns per
table. These bounds constrain planning work; they are not a preemptive CPU deadline.
A network service must additionally enforce body limits, request admission and an
independently terminable planning-worker deadline.

Errors have a machine-readable `code` and a descriptive `message`. Unsupported or
unmappable rewrites return an error rather than emitting a guessed hint. A one-table
query returns unchanged SQL without a fake join-order hint.

## Applying the recommendation

For example, a supported three-table tree can produce:

```sql
/*+ Leading((("c" "o") "l")) */
SELECT ... FROM customer c JOIN orders o ON ... JOIN lineitem l ON ...;
```

Only the comment is added. No rewritten predicates, projections, aliases, casts,
or query text are substituted into the original statement. No scan or join method
is forced: PostgreSQL remains free to choose sequential/index scans and join methods.

A formatted hint is not evidence that PostgreSQL accepted it, that it is feasible
under a particular server configuration, or that it improves performance. Validate
with the matching PostgreSQL/pg_hint_plan release, hint diagnostics, and actual
`EXPLAIN (FORMAT JSON)` output before relying on enforcement. Only deliberately run
`EXPLAIN ANALYZE` can supply actual execution measurements.

## Local verification

Pure planning tests require no PostgreSQL, Docker, source data, or database URL:

```sh
cargo test --release -p optd-datafusion --test postgres_planning --locked
```

PostgreSQL integration is local-only: no PG service runs in GitHub Actions. Existing
catalog PG tests are ignored by default and reject `GITHUB_ACTIONS` before accessing
a connection URL. See `optd/catalog/README.md` for the explicit local catalog tests.
