# Optimizer Architecture

## Scope and Sources of Truth

The [core framework](../optd/core/src/optimize/mod.rs) runs logical rewrites and an optional
[terminal physical planner](#terminal-physical-planning). The [DataFusion pipeline](#datafusion-pipeline)
uses only the logical passes.

See [demand-driven analyses](analysis_framework.md), [unnesting](holistic_unnesting.md),
[join ordering](join_ordering_design.md), and the [query hypergraph](query_hypergraph.md).

## Append-Only Invariant

`Operator`, `Expr`, and `Column` are opaque arena handles. Optimization treats existing
`OperatorData`, `ExprData`, and `ColumnData` payloads as immutable. Append replacement nodes to
`OptimizerContext::query`. For map-based rewrites, record old-to-new operator mappings in
`OptimizerContext::rewrites` and rebuild parents with the resolved inputs.

Old handles still describe the same subtrees. Use
`QueryContext::add_operator`, `add_expr`, and `add_column`, or the payload `.add(...)` helpers, rather
than mutating an existing node during a normal rewrite.

## Physical alternatives

A logical operator has `Execution::Logical` and no parallelism. To try a physical method, append
an operator with `Execution::Physical` and keep its handle. The degree counts participants,
including the leader if it participates. `Gather` and `GatherMerge` instead name the number of
background workers and emit one leader stream. Only `GatherMerge` preserves the specified order.

For split aggregates, use `AggregateState::new` to bind the transition column to the original
call and result. `Aggregation::validate_states` checks the binding across physical sorts and an
optional gather. Run `cargo run -p optd-core --example physical_ir` to inspect alternatives for
one grouped sum without changing the logical root.

Keep the active tree logical for rewrite passes and for export to Substrait or DataFusion.
Physical alternatives outside that tree can share its column and expression handles.

## Pass Interfaces

All passes implement `Pass`, which supplies a stable name. Logical passes have two implementation levels:

- `QueryPass` rewrites or analyzes a whole query and returns `PassResult::Changed` or
  `PassResult::Unchanged`.
- `OperatorRewrite` handles one operator and returns `Rewrite::Keep` or
  `Rewrite::Replace(new_operator)`. `OperatorRewriteAdaptor` turns it into a `QueryPass` and owns
  traversal, input resolution, parent rebuilding, and rewrite-map updates.

`OperatorRewrite` defaults to bottom-up traversal and may opt into top-down traversal through
`Direction`. Traversal visits each reachable operator handle once per pass invocation. Shared inputs
are visited once, and rewritten paths are materialized through the rewrite map.

A rule must return `Rewrite::Keep` when it made no change. A `QueryPass` must likewise return
`PassResult::Unchanged` once stable. Reporting a change unconditionally prevents convergence and,
when an iteration limit is configured, produces `OptimizeError::MaxIterationsReached`.

## Rewrite Map and Root Materialization

`RewriteMap::replace(old, new)` records a replacement, and `RewriteMap::resolve(op)` follows a chain
to its latest operator. The adaptor rebuilds reachable parents whose inputs resolve to replacements.
After a logical pass reports `Changed`, `PassManager` resolves and updates the query root.

Replacements may leave unreachable nodes in the arenas. This is intentional: deduplication and
compaction are not responsibilities of `QueryContext`.

## Pass Manager

`PassManager` runs passes in registration order. Each individual pass runs to fixpoint before the
next pass starts. `PassManager::new()` has no iteration limit;
`PassManager::with_max_iterations(n)` applies a per-pass safeguard.

Both `run` and `run_with_trace` record a `PassProfile` per invocation with pass index, pass-local
iteration, result, and duration. Only `run_with_trace` also snapshots the query after each invocation.

## Terminal physical planning

To opt in to [terminal planning](../optd/core/src/optimize/physical.rs), call
`PassManager::add_physical_planner` after registering all logical passes.
Both `run` and `run_with_trace` reject a second planner or a later pass before any rewrite.
The default pipeline stays logical.

`PhysicalPlanner::plan` receives the final logical root, the query arena, and the current analyses.
The planner must preserve query semantics, price candidates before pruning, and return the winning
`PlanCost` and comparison count. It must not change the active root. The manager checks arena
references, exact estimate coverage, and physical stream properties. These checks cannot prove
logical equivalence. For a full winner, the manager installs `cost.root()` without adding a
logical rewrite or pricing the winner again. The next iteration reports `Unchanged` without
repeating the search. Both iterations appear in profiles and trace snapshots. For a join-subtree
winner, the manager validates its estimates and properties but leaves the full logical root active.

`OptimizerContext::physical_planning()` borrows the logical root and decision.
`take_physical_planning()` moves the result out before you consume the context. A skip records
`Unsupported` or `BudgetExhausted` and leaves the logical root active. An empty query, a logical-only
run, or a failed run has no result. A failed terminal pass leaves the logical root active, even if
it reached the iteration limit after selection. Starting a run clears the previous result before
validation. To plan again, set the active root to the retained logical handle first. The manager
rejects physical input. Neither query snapshots nor serialized plans contain the decision.

### PostgreSQL fixed-tree search

Register [`PostgresPhysicalPlanning { metadata, required }`](../optd/core/src/physical/postgres/search.rs)
with `add_physical_planner`. Supply a `PgPlanningMetadata` snapshot with storage estimates for each
scan. Core cardinality estimates still come from the planning catalog. Run
`cargo run -p optd-core --example fixed_search` for an in-memory example that renders the
retained `PlanCost` without pricing the plan again.

`RequiredProperties::default()` compares serial methods only. Set `workers_planned` to
`NonZeroUsize::new(n)` to also compare a parallel-aware sequential scan with `n` background workers,
capped at `max_parallel_workers_per_gather`. A zero request or cap disables this alternative.
Leader participation changes scan parallelism, not the worker request. A Gather collects filtered
rows before a join, scalar aggregate, output marker, or the query root.

The [PostgreSQL fixed-tree driver](../optd/core/src/physical/postgres/search/fixed.rs) visits
children in logical order. For each outer candidate plan and join method, it requests inner
candidates with the expected invocation count. Search and
[standalone costing](../optd/core/src/physical/plan_cost.rs) use the same rule:
nested loops multiply the incoming count by the outer row estimate. A PostgreSQL hash
join passes that count to its probe side. An independent one-batch build runs only once
per first execution of the enclosing loop, not on every rescan. For example, if a loop
runs twice and drives a hash ten times per run, the build runs twice and the probe side
runs twenty times. When the hash is instead the outer input of a nested loop,
each loop execution pays the hash startup again. A retained build saves only its own
work. Its probe input pays its own rescan cost, including any startup that a nested
loop must repeat. Spilled or externally bound builds run on every invocation.

`CostModel::rescan_policy` determines which inputs restart, rescan or remain stored.
PostgreSQL replays sorted output only without outer dependencies. Changing a binding
requires sorting fresh input. The default policy passes rescans through, so shared
nodes with equal call counts and worker requests retain a single estimate. Standalone
costing validates reachable operator handles before policy analysis.
Search reprices affected index paths without modifying the original operators. It does
not recover alternatives already pruned under another invocation count. The optional
post-selection reversal pass leaves repeated subtrees alone. Standalone costing
enters the requested worker region below Gather. Search carries that request from a worker
scan through row-local wrappers and prices Gather in the enclosing region. Stream delivery
and participant count do not determine the worker request.

Search prunes complete alternatives separately for each join input request. With identical
properties, rows and width, a candidate dominates another if it costs no more on first execution,
rescan and first execution excluding startup. The earlier candidate wins exact ties. Root
selection compares first-execution totals without this pruning.

The candidate builders decide which scans, probes and joins to price. They do not recursively
plan their inputs. For a selection, search prices sequential scans before eligible index probes,
then applies the filter to every candidate.
Search compares private hash joins on the first eligible column equality with nested loops.
Both retain the full inner join predicate. Hash sizing and batching use the full build.
Only the estimated largest equal-key group can trigger the extra skew penalty. For scans
through selections, projections and renames, costing uses an enforced single-column key,
a retained PostgreSQL MCV fraction (of all rows, including nulls in the denominator), or
PG19's histogram-without-MCV estimate of `1 / base rows`. The latter is not a uniqueness
proof. Filters scale the expected group with the input rows.

For a build that is one inner join `R JOIN S ON R.f = S.k`, a parent hash on `R.id`
can cost a singleton group if both `R.id` and `S.k` have admitted single-column unique
B-trees. No measured height or foreign key is needed: ordinary equality matches at most
one S row per R row and skips NULLs. Each equality must compare bare columns of the same
`Int32` or `Int64` type using built-in equality. The child equality must be a mandatory
conjunct. Either child can be the retained side. Both children and the parent probe
must resolve to scans through filters, projections or renames. This cost estimate neither
propagates distributions nor changes logical cardinalities. Other joined keys keep the
conservative whole-input test.

This model assumes one heap per scan. Format 2 does not identify legacy inheritance
children: a unique index on a parent does not guarantee uniqueness across inherited rows.
Do not rely on the singleton estimate for scans that include those children.

Search also handles
selections, projections, column-reference maps, renames, output markers, and single-stage plain
`COUNT(*)`, `SUM`, and `MIN` calls supported by the cost model. Filter costing treats a valid
ISO date string cast to `Date32` as a typed literal without changing the expression. A filter
directly on a scan can use a serial, non-covering unique B-tree probe for an exact Boolean, Int32, Int64, or Date32
literal equality conjunct. Search keeps the filter and ignores probes under `OR`, probes without
a resolved tree height, and repeated probes without sufficient total heap pages. If the heap page,
index page, or index row estimate is below one, search skips that probe and keeps sequential
scans available.

A nested loop can also probe a unique B-tree on its inner scan with a same-type outer column
from an equality conjunct. The same type and storage restrictions apply. Search follows inner
renames and projections to the scan, retains filters and the full join predicate, and charges only
residual checks beyond the exact bound. It prices the probe for this outer's invocation count.
Only the nested loop can supply these bindings. By default, search keeps the original join sides.
`SearchOptions` can add reversed nested-loop probes, estimate missing B-tree heights, and revisit
selected private hash joins. Hash reversal requires the old projected build to spill and the new
projected build to fit without overflow. Exported widths, when available, must pass the same gate.
Reversal uses the remaining comparison budget. Search does not run joins in workers.

For the benchmark, `--compare-hash-builds` conflicts with `--reverse-spilling-hash-builds`.
Use `plan_benchmark_sql_with_hash_comparison` with `HashComparison::Private` to opt in
without changing existing `BenchmarkJoinPolicies` literals.
`SearchOptions::with_hash_comparison` projects join inputs to the columns needed by their
predicates and consumers. It prices both private hash orientations before pruning, even if
both fit. A projection restores the original column order after a swap. Reuse the same
`PostgresCostModel::with_column_widths` map when recosting: base columns use catalog
averages when available, and other columns use type widths. Both paths spend the normal
comparison budget, so exhaustion skips planning rather than keeping a partial winner.

`--preserve-shared-builds` (`HashComparison::PreserveShared`) adds an experimental
placement heuristic to serial hash comparison. Following PostgreSQL 19
[`compute_parallel_worker`](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/optimizer/path/allpaths.c),
a table worker override takes precedence over the scan threshold, subject to the
per-Gather cap. Zero disables workers. The frontier preserves alternatives with more
potential scan CPU savings along the probe side. When both inputs can feed a shared
in-memory hash, compare the net savings after Gather setup and transfer. A private hash
or nested loop keeps the savings on its partial outer, not its inner. A serial-only
path gets no savings. The guard excludes a path only if it is strictly cheaper on
first use but strictly more expensive after allowing for the shared opportunity.
Ties and zero net savings leave startup and rescan tradeoffs to ordinary pruning.
Before excluding paths, the guard checks surviving alternatives that can tie or
beat the preferred shared path on serial cost. It preserves the alternatives if a
survivor could rescan an independent input under an outer estimated at one row.
Statistics are not a singleton proof. Structural bounds and unique point lookups
are exempt, as are indexed inner probes. This does not ban nested loops.
The heuristic skips inputs expected to execute more than once and explicit parallel
searches. It does not change reported serial costs, force workers, or predict actual
Gather placement, partial aggregation or worker availability.

`--price-outer-degree` (`HashComparison::OuterDegree`) requires `--preserve-shared-builds`.
After ordinary selection, it compares the winning root hash with a surviving reverse
that uses the exact same children. Both builds must fit in one batch and both sides
must support partial scans. The outer path supplies the worker count for the entire
shared subtree. The comparison discounts scan, filter and in-memory hash CPU, but not
page costs, private builds or loop probes. It charges one Gather at the join output
and one private build per participant. It caps the predicted degree at the smaller
of `max_parallel_workers` and `max_worker_processes` without changing ordinary
frontier pruning. It skips batched descendants, private builds over joins and loops
without an indexed inner probe.
Only a strict cost improvement with more predicted workers can change the winner.
Equal degrees and uncertain rescans keep the original plan. The reported cost remains
serial. PostgreSQL may choose a different Gather location or a private hash.

`SearchOptions::with_delayed_probes()` adds an optional alternative to serial
probe rotation with bidirectional probes, hash comparison and a shared-build guard.
For `D ⋈ (X ⋈ P)`, search can hash D and X before probing P when X and P form an
inner hash join, D and X have a direct hash equality and X binds a unique index on P.
The original X–P predicate and all terms requiring P stay on the final inner join.
A projection restores the original columns and order. Search does not delay probes
inside a loop’s inner subtree, even when the estimated outer row count is one.
Extra comparisons use the normal search budget. No default or CLI option changes.

`--rotate-index-probes` is an opt-in exception to fixed-tree search. It requires
`--bidirectional-index-probes` and `--preserve-shared-builds`. For an inner join
`D ⋈ (P ⋈ L)` with two leaves P and L, search can also price `(D ⋈ P) ⋈ L`
when the entire parent predicate binds on D and P. The alternative probes a unique
B-tree on P, hashes L, then restores the original output columns. It competes with
the original plans under the same comparison budget and shared-build guard.
When combined with `--price-outer-degree`, rotation runs before shared-build pruning.
The degree comparison sees the winning plan and can only reverse its root hash,
not a nested loop or a join inside the rotated subtree.

The model follows PostgreSQL 19 [`initial_cost_hashjoin`, `final_cost_hashjoin` and
`cost_rescan`](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/optimizer/path/costsize.c).
Build insertion and probe comparisons differ even without spill (see also Kim et al.,
[Sort vs. Hash Revisited](https://www.vldb.org/pvldb/vol2/vldb09-257.pdf), §4.1.2).
PostgreSQL's [`hash_inner_and_outer`](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/optimizer/path/joinpath.c)
can use a private build per participant or a shared parallel hash. The benchmark hints do
not force that choice, so the serial comparison does not assume a worker count.

One comparison is one node estimate, including child alternatives and repeated inner searches.
`comparison_budget` defaults to 2,000,000 and cannot raise that cap. Search stops before the next
estimate would exceed the limit. It selects the lowest first-execution total, breaking ties by
enumeration order. By default, an unsupported plan or an exhausted budget yields `PhysicalSkip`.
Invalid settings, missing required statistics, and malformed inputs fail the pass.

`with_join_subtree_fallback()` opts into advice when an unsupported output wrapper prevents full
search. Search tries the first inner join under output, projection, map, aggregation, sort, and
limit operators. The wrapper that failed must be among those omitted. Search does not descend
through aliases, filters, subqueries, or join inputs to find a smaller winner. Both attempts share
one comparison budget. `SelectedJoinSubtree` retains the join estimates and the full-root
unsupported reason, but leaves the full logical root active.

### Local PostgreSQL benchmark planning

The `plan-postgres-benchmark` example reads a trusted format-2 catalog file and one SQL
statement from stdin. It does not connect to PostgreSQL. The HTTP advisor and upload workers
still enforce the eight-occurrence limit and use the default logical pipeline.

`plan_benchmark_sql` defaults to the same logical pipeline as the public advisor, including
hypergraph normalization and DPhyp. DPhyp streams neighborhood subsets in the same ascending
order. The benchmark releases cached cardinality and lineage estimates of losing candidates,
not IR nodes or active DP entries. The native 64-bit hypergraph representation still applies;
`hypergraph_capacity` reports an unrepresentable group instead of choosing another strategy.
The example omits visualizer snapshots and requires a full physical winner. `order_only_sql` uses
the exact directed `Leading` tree from `hinted_sql`, which adds scan and join methods. Both arms
preserve the input SQL bytes after the hint prefix. `catalog_version` is the SHA-256 of the input
catalog bytes. Neither arm adds a `Set` hint. The advisor costs serial paths, but the exported SQL
leaves PostgreSQL free to choose parallel execution.

`--base-filter-backoff` opts into [exponential backoff](analysis_framework.md#base-filter-conjunctions)
for predicates on different columns of one scan. It does not change how the planner combines
join conditions or `OR` alternatives. Omit the flag to use the default ordered estimates.

`--greedy` explicitly replaces hypergraph normalization and DPhyp with `GreedyJoinOrdering`
after projection elimination. It starts with the cheapest input and costs connected extensions
of a left-deep tree, then restores the original output column order. This avoids repeated
searches of large inner join trees but can miss cheaper bushy plans. The output labels the
search as `dphyp` or `greedy`. The planner never
switches strategies based on size or retries a failed DPhyp query with greedy ordering.

The private benchmark path has a 300-second planning deadline. The public advisor retains its
60-second deadline and its existing request limits. The benchmark's two-million physical
comparison budget and expression limits still apply. `physical_budget_exhausted`,
`physical_unsupported`, and `planning_timeout` are errors, not join-order advice.

Build the example from the checkout. The offline checker uses the canonical SQL from
`workload_capture.workload("job-imdb")`, without adding a trailing newline. It checks both hint arms
against the directed physical plan and exact catalog index identities. Supply the planner file
path. The checker does not search `PATH` for the binary. By default it checks all 113 JOB inputs
sequentially. Use `--query` to check a subset. Both modes stop the worker after
310 seconds. The ordinary smoke mode samples RSS and stops workers above 4 GiB. On Linux,
`--measured` uses hard limits instead: 4 GiB of address space and 305 CPU seconds. It sets
`RAYON_NUM_THREADS=2` and `TOKIO_WORKER_THREADS=2` in the child. Synthetic metadata checks
planning and output, not plan quality or PostgreSQL behavior.

```sh
cargo build --locked --release -j2 -p optd-datafusion --example plan-postgres-benchmark
bin="${CARGO_TARGET_DIR:-target}/release/examples/plan-postgres-benchmark"
python3 scripts/postgres-advisor/check_job_plans.py "$bin" --synthetic \
    --query 1a --query 3c --query 4b --query 32b
# Linux only.
python3 scripts/postgres-advisor/check_job_plans.py "$bin" --catalog "$CATALOG" --measured
```

`--measured` passes all three physical options below to the example and requires native DPhyp.
For a one-query Linux invocation with a hard 4 GiB address-space limit, a 305-second
CPU limit, and a 310-second process deadline, run the following in a shell. Set `CATALOG` to a
trusted format-2 export, `QUERY_SQL` to the input SQL file, and `ADVICE` to the output file. The
thread environment is independent of the PostgreSQL hint policy.

```sh
(
    export RAYON_NUM_THREADS=2 TOKIO_WORKER_THREADS=2
    ulimit -v 4194304
    ulimit -t 305
    timeout 310s "$bin" "$CATALOG" \
        --estimate-missing-index-heights \
        --bidirectional-index-probes \
        --reverse-spilling-hash-builds
) < "$QUERY_SQL" > "$ADVICE"
```

To extract one canonical JOB input, set `QUERY` to its name and write the SQL without an extra
newline:

```sh
PYTHONPATH=scripts/postgres-advisor python3 -B -c \
    'import sys; from check_job_plans import job_queries; sys.stdout.write(job_queries()[sys.argv[1]])' \
    "$QUERY" > "$QUERY_SQL"
```

## DataFusion Pipeline

[`runner.rs`](../optd/connectors/datafusion/src/runner.rs) defines the pass list and order in
`default_pass_manager`. Link to that function rather than copying the order into operational guides.
These paths use the same logical pipeline:

- For supported queries, `optimize` calls `run` and returns a `PlannedQuery`. The final-plan
  functions `explain_box`, `explain_json`, and `explain_flat` also use `optimize`.
- In [`explain_udfs.rs`](../optd/connectors/datafusion/src/explain_udfs.rs), `explain_steps` and
  `explain_optimizer_json` use `run_with_trace`. They show the initial plan and one entry per
  pass index. Each entry keeps the last snapshot and iteration, sums durations, and reports
  `changed` if any iteration changed the plan.
- [`profile_passes_sql`](../optd/connectors/datafusion/src/profiling.rs) calls `run` and reads
  `profiles()` without snapshots or aggregation. A change and the final stable iteration produce
  two records.

SQL `EXPLAIN` and `EXPLAIN ANALYZE` go to DataFusion, not through the optd IR pipeline.
When step logging is enabled, the [CLI](../optd/connectors/datafusion/src/bin/optd-cli.rs)
requests a separate trace before executing the statement. The explain functions unwrap
`LogicalPlan::Explain` and `LogicalPlan::Analyze` to optimize the underlying query.

After logical optimization, `execute_optimized_ir_with_mode` normally converts the logical IR
[directly to a DataFusion physical plan](../optd/connectors/datafusion/src/to_df_physical.rs).
Only `ToPhysicalError::Unsupported` triggers a fallback to
[logical conversion](../optd/connectors/datafusion/src/to_df_logical.rs). Build and execution
errors propagate. In the CLI and SLT tests, `--logical` sets `optd.physical_planning` to false
and selects logical conversion up front. Neither path runs the PostgreSQL planner.

DataFusion supplies its own distribution and ordering requirements. The direct converter starts
hash joins in `CollectLeft` mode, which requires a single build partition. A `Partitioned` hash join instead
needs compatible partitions on both sets of join keys. Equal worker counts do not establish that
property. DataFusion can repartition inputs where needed. A global `ORDER BY` needs a single
sorted stream, for example a sort on one partition or a sort-preserving merge of locally sorted
partitions. PostgreSQL's fixed-tree search does not plan these exchanges or sorts.

### Metadata-only PostgreSQL advice

[`postgres_advisor::plan_sql`](../optd/connectors/datafusion/src/postgres_advisor.rs) binds one
PostgreSQL SELECT block to a caller-supplied `PlanningSnapshot`. The snapshot identifies one schema
and supplies Arrow table schemas and optional optd statistics. Neither advisor entry point contacts
PostgreSQL, scans providers, collects statistics or executes SQL. `plan_sql` stays logical.

Call `plan_sql(&snapshot, sql).await` on a Tokio runtime with time enabled. The owning
`PlanningOutput` contains the logical `PlannedQuery` and a serializable response. The response
includes the original SQL, logical trace, warnings, and join tree. For joins, `hinted_sql` prefixes one
nested `Leading` comment and otherwise preserves the SQL byte for byte. For a single table it returns
the original SQL unchanged. PostgreSQL still chooses access paths and join methods.

Name ordinary tables directly in `FROM` and `JOIN`. Use inner or cross joins and distinct aliases
for repeated table occurrences. PostgreSQL `ONLY` relation modifiers and parenthesized join groups
are unsupported. Writes, multiple statements, subqueries, existing hint comments, and unsupported
or ambiguous bindings return `AdvisorError` without a hint. The limits are 32 KiB of SQL, eight
occurrences, 1,024 expressions, and expression depth 48. Relation identifiers longer than 63 bytes are rejected
rather than truncated. The 60-second deadline bounds the response. It cannot preempt a synchronous
optimizer pass already running on a blocking thread.

#### Advice from an offline export

Call `postgres_advisor::plan_imported_sql(&import, sql).await` with the `ValidatedImport` returned
by `postgres_import::validate_bundle`. Format 1 stays logical. Format 2 adds two steps to the same
pass manager after join ordering. `PushFilterThroughScanRename` moves a filter through a table
alias using its column map, leaving the alias in place above the filter. This exposes an equality
on a scan to the existing serial [fixed-tree search](#postgresql-fixed-tree-search). An unknown
index height excludes that probe, not the sequential scan, by default.

Core callers can opt in with `PostgresPhysicalPlanning::with_estimated_heights()` before
registration. For standalone costing or recosting the selected tree, use
`PostgresCostModel::new(&metadata)?.with_estimated_heights()`. The model's `probe_height`
reports measured or estimated levels without changing the catalog. Measurements, including zero, always win. The estimate assumes a balanced tree,
one metapage and 70% full internal pages with 20-byte pivots. It needs positive index rows
and at least two whole index pages. Sparse or bloated indexes can have a different fastlevel.
The offline advisor does not enable this option.

After binding, the format 2 advisor sums heap pages once per table occurrence for repeated
probe costing. A self-join counts both aliases. Unused tables, alternate catalog names and index
pages do not contribute. Missing statistics leave the total unknown, not zero or a partial sum.
The sum belongs to the request: `ValidatedImport::planning_metadata()` still returns no query
total. For standalone recosting, set `total_table_pages` to the same occurrence sum.

`PlanningOutput.physical` retains the logical root and the terminal decision. For `status: selected`
and `scope: full`, the winning physical root stays active. The response includes the comparison
count and the winning estimates. The trace includes the change and the stable iteration.

The format 2 advisor enables the join-subtree fallback. For `status: selected` and
`scope: join_subtree`, `physical.plan` and all its costs describe only the retained join subtree.
They do not price omitted operators or reflect demand from a limit. `root_unsupported_reason`
explains why the full query was not planned. The active tree and trace remain logical.
`unsupported` and `budget_exhausted` report a reason or limit without a physical plan. Errors
such as missing required statistics fail the request.

The advisor resolves each scan against the original SQL occurrences. A retained winner must map
every occurrence to emit hints. The advisor prefixes one comment with `Leading` for joins and,
on selection, `SeqScan`, named `IndexScan`, `HashJoin` or `NestLoop` hints. A skip keeps just
`Leading` for joins and returns a single-table query unchanged. An unsafe hint identifier fails
the request. The SQL after the prefix is unchanged. The scan and join hints do not enforce
predicates, aggregate strategy, or parallelism. Check the PostgreSQL plan before relying on them.

#### Local HTTP advisor

Run `cargo run --release -p optd-datafusion --bin optd-advisor` and use the printed loopback
address (default `127.0.0.1:7432`). The service requires that exact `Host` and, if present, the
matching HTTP `Origin`. It has no authentication. Use it only on a trusted machine.

- `GET /api/health` reports planning-only readiness.
- `GET /api/datasets` lists synthetic, schema-only datasets, their versions and example SQL.
  If configured, it also lists the `private` dataset, its version and physical planning capability.
- `POST /api/optimize` accepts a JSON object with only `dataset_id` and `sql`, for example
  `{"dataset_id":"people","sql":"SELECT id FROM person"}`. It returns the selected dataset's response
  above plus a request ID and history status. Planning errors return HTTP 422 with a `code`
  and `message`. Responses may contain SQL and diagnostics. The service sets `Cache-Control: no-store`.

To enable `dataset_id: private`, start the service with `--catalog /path/to/export.json
--catalog-version fixture-v1`. Use a trusted export of at most 32 MiB and a new public label
for each snapshot (1–128 ASCII letters, digits, dots, underscores or hyphens). The server validates
and pins the file at startup. It sends those bytes only to private planning workers through stdin.
Restart to change snapshots. HTTP requests cannot choose files or upload exports. Anyone with
access to the service can learn schema and statistics through plans, diagnostics and estimates.

The registered dataset route allows 10 seconds to read a body of at most 64 KiB. The SQL limits
above still apply. Each request runs in a fresh child process. Two workers can run at once.
Further requests receive HTTP 503 `busy`. The supervisor limits worker output to 4 MiB and gives the worker eight
seconds, then kills it and waits up to five seconds for exit, even after a client disconnects.
A timeout returns HTTP 503 `worker_timeout` only after reaping. Unconfirmed termination returns
`worker_cleanup_failed` and permanently removes that slot from service. Restart the server to
restore capacity after checking for lingering processes.

History is off by default. `--history` records up to 1,000 attempts per server in memory. It keeps
request IDs, dataset versions, optimizer and build metadata, status, and timing. It stores no SQL,
templates, parameters, plans, or error messages.

For a trusted replay, start `optd-advisor --catalog /path/to/export.json --catalog-version fixture-v1
--history-db /private/replay.sqlite`. Do not also pass `--history`. Use a private directory and
keep the executable unchanged while the advisor runs. The server creates or migrates the SQLite
file. Restart with the same file to keep prior records. Send the known query to `/api/optimize`
with `dataset_id: private`, and keep its `request_id` to find the typed events. The `begin` event
identifies the exact pinned export by SHA-256, independent of the catalog label. A `finish` event
records the planning outcome and, for a returned plan, pass decisions and a summary without
names or expressions. `selected_join_subtree` records the comparison count and methods in
preorder for the selected subtree only. `selected` denotes a full plan. There is no SQL,
query digest, catalog payload, hint text, or free-form error
message in durable history. A `begin` without a `finish` is incomplete. Delete or archive the
SQLite file while the advisor is stopped according to your retention policy; the durable mode
has no automatic eviction.

There is no history endpoint. Use the [catalog history API](../optd/catalog/README.md#query-history)
for bounded local reads. Each history write has a 300 ms limit. Failures appear in `history.issue`
without replacing or retrying the planning result. Ctrl-C stops acceptance of new connections
and lets active workers finish within their deadlines. Shutdown waits up to 30 seconds in total
for connections and workers, including disconnected requests. It exits with an error if a slot
never returns or a connection fails to drain.

#### Request-local PostgreSQL uploads

Start `optd-advisor --allow-catalog-upload` to add `POST /api/optimize/upload`. A pinned
catalog is not required. Use the same loopback `Host` and `Origin` policy as the registered
route. Send `Content-Type: application/json` and a JSON object with `sql`, `catalog`, and an
optional boolean `include_plan_dag`. `sql` is one SELECT. `catalog` is the PostgreSQL 19 format-2
export object, not a path, a JSON string, or a dataset ID. Forward the raw export JSON without a
JavaScript number round trip.

The body limit is 32 MiB (33,554,432 bytes), including the JSON wrapper. The decoded SQL limit is
32 KiB (32,768 UTF-8 bytes). The upload shares the two worker slots and takes a slot before reading
the body. Only the worker parses and validates the export. A non-format-2 catalog is rejected;
`physical.status: unsupported` still means a valid PG19 request received logical advice only.

For full and join-subtree advice, `postgres_advisor::plan_upload_sql` compares projected hash
orientations, protects shared builds and prices eligible root hashes at the outer scan's
predicted worker count (the `--price-outer-degree` policy above). The model uses exported
scan thresholds and table worker overrides. A zero per-Gather cap, `max_parallel_workers` or
`max_worker_processes` leaves the default serial search in place. The registered route and
benchmark defaults are unchanged.

Reported costs remain serial estimates. The upload emits no `Set` or `Parallel` hints.
PostgreSQL chooses whether to plan parallel work and how many workers to request. Fewer may
launch. Copy `hinted_sql` verbatim and check the actual plan. The advisor does not execute it.

Set `include_plan_dag` to `true` to add `plan_dag` to a successful response. If the advisor
selects a physical plan, `plan_dag.status` is `selected`. `root_id` identifies the root in `nodes`.
Each node has a numeric `id`, an `operator` name, and an ordered `children` array of node IDs.
A join lists its outer input first. IDs are local to one response, range from 0 to 511, and
refer to shared inputs by the same ID. Operator names are `output`, `projection`, `map`,
`filter`, `rename`, `aggregate`, `sort`, `seq_scan`, `index_scan`, `hash_join`, and `nested_loop`.
Scan nodes include the SQL `alias`, or the table name for an unaliased scan. Index scans also
include `index`. When available, `estimates` contains `rows`, `width` in bytes, `startup` and
`total` in planner cost units, plus `rescan_startup` and `rescan_total` for one subsequent
invocation. These values come from the selected plan, not a new costing run. No query ran.
A node may have `details` with SQL fragments in `join_conditions`, `filters`, `group_by`,
`aggregates`, `index_conditions`, `outputs`, or `sort_keys`. Join conditions include keys and
residuals from the selected operator. The fragments use SQL aliases and may include literals
from the request. They are labels, not runnable statements or PostgreSQL execution results.
Unsupported or oversized fields are omitted, not truncated. Each field has at most 16 items,
each fragment at most 1 KiB, and the graph includes at most 32 KiB of details. The worker omits
all details if they would raise the response above the worker output limit. The DAG does not
include catalog statistics payloads.

For a join-subtree winner, `plan_dag.scope` is `join_subtree`. The root and all estimates belong
to the retained join subtree. The DAG has no nodes or cost estimates for the surrounding logical
operators. A full winner omits `plan_dag.scope`, as in the original DAG response.

If physical search skips the plan, `plan_dag` is `{"status":"logical_only"}`. Use `physical`
for the reason and the existing join-order advice. If the graph cannot be projected within
512 nodes and 64 traversal levels, or has an unsupported shape, `plan_dag` is
`{"status":"unavailable"}`. Neither status includes graph nodes. Omit `include_plan_dag` or
set it to `false` to keep the registered route's response shape.

`catalog_version` is `upload-` followed by the SHA-256 of the embedded export object's bytes.
Treat responses and exports as private. The service does not pin or register uploads, write them
to disk, or record upload history. Without
`--allow-catalog-upload`, the route returns 404. See the [PG19 replay](../scripts/postgres-advisor/pg19/README.md#replay-http-upload-advice)
for a local check against the PostgreSQL executor.

## Adding or Changing a Pass

For a logical pass in the DataFusion pipeline:

1. Implement the pass under `optd/core/src/optimize/` and add its module/re-export.
2. Implement `OperatorRewrite` for a local rule or `QueryPass` for a whole-query rewrite.
3. Re-export public APIs from `optd/core/src/lib.rs` when needed.
4. Register the pass in `default_pass_manager` at the semantically correct point.
5. Add narrow core tests; add SLT coverage when behavior is observable through DataFusion.
6. Verify convergence and [select checks for the change](development.md#selecting-verification).
7. Update this document when the pipeline or framework contract changes.

Ordering is semantic. For example, expression cleanup and unnesting must occur before passes that
rely on explicit join shapes. Add or update a pipeline-order test when introducing such a dependency.

## Profiling

Run the [profiling binary](../optd/connectors/datafusion/src/bin/profile_passes.rs) on synthetic
queries. Omit `-- 10` to use the default of 100 runs per query.

```sh
cargo run --release -p optd-datafusion --bin profile_passes -- 10
```

Output is TSV with query, run, iteration, pass index, pass name, result, and duration. Measure before
encoding performance claims in documentation; do not preserve point-in-time timings as permanent
agent instructions.
