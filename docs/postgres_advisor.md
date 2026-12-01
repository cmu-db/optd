# PostgreSQL hinted-SQL advisor

`optd_datafusion::postgres_advisor::plan_sql` is a planning-only Rust API. It binds
SQL against caller-supplied schemas and statistics, runs the regular optd logical
optimizer, and returns a nested `pg_hint_plan` `Leading` recommendation on the
**original SQL**. It does not connect to PostgreSQL or execute submitted SQL.

`postgres_physical::plan_sql_with_catalog` additionally consumes a validated private
PostgreSQL export and chooses supported B-tree access/hash/nested-loop candidates.
It returns an additive `physical` estimate and final access/join trace fragment;
see the [physical model, properties and limitations](postgres_physical_planning.md).
The native API uses this mode for private imports; curated basic-only datasets
retain relational planning with optional join-order hints. Physical search follows
the optimized logical join tree; if it cannot select methods, a warning accompanies
the independently generated join-order hint. The live datasets cover
all eight TPC-H SF0.1 and 21 JOB tables using frozen PostgreSQL ANALYZE statistics.
The frontend exposes all 22/113 benchmark statements, but selection and metadata
coverage do not guarantee optimizer or hint support.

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
- an optional structured join tree with original scan occurrences and SQL aliases;
- optional `hint_error: {code, message}` when planning succeeded but hints are unavailable;
- optimizer pass trees/profiles and warnings.

All cardinalities and costs are **estimates**. Logical costs are optd work proxies,
not PostgreSQL cost units, latency predictions, actual rows, or execution results.
Pass durations measure the optimizer itself, not the submitted query's execution.

## Supported SQL boundary

Planning accepts read-only SELECT queries over ordinary tables in the selected
schema, including CTEs, derived tables, subqueries and supported outer joins. The
existing DataFusion-to-optd bridge and optimizer still determine which shapes and
types can actually be planned. Hint generation is narrower: one inner/cross-join
block with at most 32 occurrences, distinct aliases, and safely representable
identifiers. Other successfully optimized shapes return `hint_error` with their
plan, not guessed hints. Aliases are mapped from SQL occurrences through scan/rename
nodes, not reconstructed from visualization labels. Quoted aliases remain case-aware.

Set operations, table functions, SELECT INTO (including nested SELECT INTO),
data-modifying CTEs, row locks, multiple statements, existing hint comments, and
unsupported scalar functions fail explicitly. A conservative function allowlist excludes functions
with external effects. Successful binding also requires support in the existing
DataFusion-to-optd logical bridge; PostgreSQL dialect parsing does not imply full
PostgreSQL language/type/operator compatibility.

The API limits SQL to 32 KiB, 32 table references, 1,024 expression nodes, and
expression/parser depth 48. Catalogs have at most 256 tables and 256 columns per
table. These bounds constrain planning work; they are not a preemptive CPU deadline.
A network service must additionally enforce body limits, request admission and an
independently terminable planning-worker deadline.

Errors have a machine-readable `code` and a descriptive `message`. Validation,
binding, and optimizer failures remain request errors. After successful relational
optimization, unmappable rewrites instead
return the real plan and traces with `hint_error`, empty `hints`, and empty
`hinted_sql` (HTTP 200). Missing scan mapping also makes `join_tree` null. Clients
must display the plan independently and hide hinted-SQL copy/download controls on
hint failure; no guessed hint or stale SQL is substituted. This does not expand the
supported SQL boundary above. A successfully mapped one-table query still returns
unchanged SQL without a fake join-order hint.

## Local HTTP service

```sh
cargo run --release -p optd-datafusion --bin optd-advisor -- --bind 127.0.0.1:7432
```

The separately hosted static frontend lives in `optd-web/optimizer/`. Its development
proxy connects to this native process; static Pages hosting cannot execute Rust.
This local service refuses non-loopback binding, validates Host/Origin headers and
has no PostgreSQL credentials, connection-string parameter, or query execution path.
Public hosting/authentication/HTTPS require a separate deployment configuration.

- `GET /api/health`: planning-only readiness.
- `GET /api/session`: mint/validate an ephemeral local capability (32 CSPRNG bytes).
  Send it as `Authorization: Bearer <token>`; never place it in a URL.
- `GET /api/datasets`: curated versions plus only the caller's private ready imports.
  Anonymous callers see only curated datasets. An expired/invalid capability errors,
  rather than silently selecting another metadata version.
- `POST /api/catalogs/import`: authenticated format-1 JSON, at most 4 MiB. The whole
  package is validated in an isolated worker before one atomic ready-version insertion.
  See [the exporter contract](postgres_catalog_export.md); no database URL is accepted.
- `POST /api/optimize`: `{ "dataset_id": "tpch-sf0.1", "sql": "SELECT ..." }`.
  Returns request identity, pinned metadata version, original/hinted SQL, traces and
  warnings; unsupported SQL returns a typed error rather than a substitute plan.

Optimization bodies are limited to 64 KiB and SQL to 32 KiB. Private import bodies
are limited to 4 MiB. At most two planning/import child processes are admitted;
extra submissions receive a busy error. A 60-second planning supervisor
deadline terminates and reaps the actual process, including synchronous optimizer
CPU work. Worker input/output are bounded independently. An async timeout alone
would not provide this guarantee. Imports retain a separate eight-second enforced deadline.
Each local scope expires one hour after creation; a one-minute maintenance sweep
also evicts idle expired scopes (access revocation is immediate at expiry).
At most 16 scopes, eight versions
and 16 MiB encoded raw/normalized metadata per scope are retained. All uploads are
private even if their sensitivity flag says otherwise. Source arrays/unsupported
index definitions remain in that scoped memory, not static files or a public list.
Server restart loses private imports; there is no recollection or stale fallback.
The local capability mechanism is not a production hosting/authentication setup.

Disconnecting the browser stops waiting; the
supervised request still reaches its bounded terminal outcome.

History is disabled by default. `--history` explicitly opts into a fresh temporary
SQLite `QueryHistoryStore`, capped at 1,000 attempted records per server lifetime.
Only syntactic templates are captured (not anonymization); full SQL/parameter/error
capture is not enabled. History issues cannot replay SQL or replace the planning
outcome. Imported artifact versions are recorded in resolution context; no external
PostgreSQL data-time-travel snapshot is invented. Temporary history is removed on
normal shutdown; crash leftovers are ordinary OS temporary files, not durable
production history. No history-reading endpoint is exposed.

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

The advisor's explicit local harness is:

```sh
# Requires Docker, duckdb CLI, curl, openssl, python3 and the Rust toolchain.
# If needed, fetch repository fixtures explicitly first:
bash scripts/download_tpch_hf.sh
bash scripts/download_job_hf.sh
bash scripts/postgres-advisor/local.sh test
```

The harness pins PostgreSQL 17.9 by official image digest and the official
`pg_hint_plan` `REL17_1_7_0` source archive by SHA256. `local.sh build` builds only
the local image. The image is retained for reuse; no image is pushed anywhere.

Each test run creates a fresh nonce-labelled container with a tmpfs data directory,
no external network, no published database port, and CPU/memory bounds. It uses
only a local Unix Docker socket, never an inherited remote context. Cleanup removes
the owned container on exit; no existing database, container or named volume is
selected. Tests verify the ownership nonce before database access. Both the shell
harness and Rust integration reject `GITHUB_ACTIONS`, even when explicitly invoked.
They are ignored/excluded from default CI selection.

Loading deliberately creates/analyzes disposable benchmark tables. This is not an
exporter for a user's database. TPC-H loads all eight SF 0.1 repository tables. JOB
loads the complete repository source tables needed by query 1a (`company_type`,
`info_type`, `movie_companies`, `movie_info_idx`, `title`); it is not a full-JOB run.

The local tests bind real PostgreSQL schemas/basic statistics into the planning API,
compare actual EXPLAIN JSON join skeletons with requested trees, inspect hint-use
diagnostics, and compare direct deterministic results on controlled q3/1a SQL.
Directional quoted-alias tests require two distinct actual plan orientations and
include an ignored-hint control. Per-statement timeouts bound database work. These
checks do not establish a performance improvement or arbitrary SQL equivalence.
Metadata/evidence are written under ignored `.pi/pg-advisor/<run-nonce>/`, not into
published benchmark performance records.
