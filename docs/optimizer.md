# Optimizer Architecture

## Scope and Sources of Truth

The framework lives in `optd/core/src/optimize/`. The DataFusion connector assembles the production
pipeline in `optd/connectors/datafusion/src/runner.rs::default_pass_manager`; use that function as
the authoritative pass list and order.

Related design documents:

- `docs/analysis_framework.md` — demand-driven analyses
- `docs/holistic_unnesting.md` — unnesting design
- `docs/join_ordering_design.md` — join enumeration and costing
- `docs/query_hypergraph.md` — join hypergraph representation

## Append-Only Invariant

Optimization treats existing `OperatorData`, `ExprData`, and `ColumnData` payloads as immutable.
A pass appends replacement nodes to `OptimizerContext::query` and records old-to-new operator
mappings in `OptimizerContext::rewrites`. Parents and the query root are then materialized with the
resolved inputs.

This preserves analysis results associated with old handles: their payloads never change. Use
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
After a changed pass invocation, `PassManager` resolves and updates the query root.

Replacements may leave unreachable nodes in the arenas. This is intentional: deduplication and
compaction are not responsibilities of `QueryContext`.

## Pass Manager

`PassManager` runs passes in registration order. Each individual pass runs to fixpoint before the
next pass starts. `PassManager::new()` has no iteration limit;
`PassManager::with_max_iterations(n)` applies a per-pass safeguard.

Every invocation records a `PassProfile` with pass index, pass-local iteration, result, and duration.
`run_with_trace` additionally snapshots the query after each invocation for optimizer explain
output.

## Terminal physical planning

To opt in, call `PassManager::add_physical_planner` after registering all logical passes.
Both `run` and `run_with_trace` reject a second planner or a later pass before any rewrite.
The default pipeline stays logical.

`PhysicalPlanner::plan` receives the final logical root, the query arena, and the current analyses.
The planner must preserve query semantics, price candidates before pruning, and return the winning
`PlanCost` and comparison count. It must not change the active root. The manager checks arena
references, exact estimate coverage, and physical stream properties. These checks cannot prove
logical equivalence. The manager installs `cost.root()` directly, without adding a logical rewrite
or pricing the winner again. The next iteration reports `Unchanged` without repeating the search.
Both iterations use the normal profiles and trace snapshots.

`OptimizerContext::physical_planning()` borrows the logical root and decision.
`take_physical_planning()` moves the result out before you consume the context. A skip records
`Unsupported` or `BudgetExhausted` and leaves the logical root active. An empty query, a logical-only
run, or a failed run has no result. A failed terminal pass leaves the logical root active, even if
it reached the iteration limit after selection. Starting a run clears the previous result before
validation. To plan again, set the active root to the retained logical handle first. The manager
rejects physical input. Neither query snapshots nor serialized plans contain the decision.

### PostgreSQL fixed-tree search

Register `physical::postgres::search::PostgresPhysicalPlanning { metadata, required }` with
`add_physical_planner`. Supply a `PgPlanningMetadata` snapshot with storage estimates for each
scan. Core cardinality estimates still come from the planning catalog. Run
`cargo run -p optd-core --example fixed_search` for an in-memory example that renders the
retained `PlanCost` without pricing the plan again.

`RequiredProperties::default()` compares serial methods only. Set `workers_planned` to `Some(n)`
to also compare a parallel-aware sequential scan with `n` background workers, capped at
`max_parallel_workers_per_gather`. Zero disables this alternative. Leader participation changes
scan parallelism, not the worker request. A Gather collects filtered rows before a join, scalar
aggregate, output marker, or the query root.

Search preserves join order and input sides. It compares private hash joins on the first eligible
column equality with nested loops. Both retain the full inner join predicate. Search also handles
selections, projections, column-reference maps, renames, output markers, and single-stage plain
`COUNT(*)`, `SUM`, and `MIN` calls supported by the cost model. A filter directly on a scan can
use a serial, non-covering unique B-tree probe for an exact Boolean, Int32, Int64, or Date32
literal equality conjunct. Search keeps the filter and ignores probes under `OR`, probes without
a measured tree height, and repeated probes without sufficient total heap pages. If the heap page,
index page, or index row estimate is below one, search skips that probe and keeps sequential
scans available. Search does not parameterize probes, swap join sides, or run joins in workers.

One comparison is one node estimate, including child alternatives and repeated inner searches.
`comparison_budget` defaults to 2,000,000 and cannot raise that cap. Search stops before the next
estimate would exceed the limit. It selects the lowest first-execution total, breaking ties by
enumeration order. Unsupported plans and exhausted budgets yield `PhysicalSkip`, never a partial
winner. Invalid settings, missing required statistics, and malformed inputs fail the pass.

## DataFusion Pipeline

At the time of writing, `default_pass_manager` registers:

1. `SubqueryToJoin`
2. `ExprSimplify`
3. `HolisticUnnesting`
4. `MarkJoinToSemiJoin`
5. `PredicatePushdown`
6. `JoinTreeNormalize`
7. `ProjectionElimination`
8. `JoinOrdering`

Do not duplicate this list in operational instructions; it changes as the optimizer evolves. Update
this section when the architecture changes, while treating `default_pass_manager` as canonical.

### Predicate placement and outer joins

`PredicatePushdown` runs to a fixpoint before join normalization. It combines adjacent safe
selections and moves filters through projections and renames by column handle. DataFusion import
binds aliases by projection position or qualified input field. Pushdown checks that each renamed
reference maps to a column available below the rename. It stops at maps. Grouped aggregation
has a separate rule below.

Before moving or inferring a predicate, `Evaluation::Skip` checks the entire candidate subtree, including both
join inputs, the ON condition, and any filter. This also applies to adjacent selections,
projections, and renames. The proof requires repeatable scans and excludes arithmetic, casts,
unknown functions, aggregates, and limits. A filter can change which batches execution reads
even when every row passes. For example, a filter below a join can request another batch from
a throwing projection before `LIMIT 1` stops execution. Changing ON can also expose a hash key
and skip a throwing input. When only WHERE moves, the pass retains the original ON expression.

Only a post-join filter can remove unmatched rows. For each null-supplying side, the pass asks
whether the filter can be true when every column on that side is NULL. Ordinary comparisons with
a direct operand from that side yield UNKNOWN. A direct `IS NOT NULL` yields FALSE. One rejecting
arm suffices for `AND`, but every arm must reject for `OR`. References inside `COALESCE`,
`IS NULL`, or null-safe equality do not prove rejection.

Rejecting right-side NULLs turns LEFT into INNER and FULL into RIGHT. Rejecting left-side NULLs
turns RIGHT into INNER and FULL into LEFT. Rejecting both turns FULL into INNER. The pass routes
predicates against the resulting join type without swapping inputs or replacing column handles.

| Join | Single-input WHERE moves to | Single-input ON moves to |
| --- | --- | --- |
| INNER | Either input | Either input |
| LEFT | Left | Right |
| RIGHT | Right | Left |
| FULL | Neither | Neither |

A two-input WHERE condition can join the ON conditions only for INNER. A preserved-side ON
condition must not filter out preserved rows. The pass does not reduce semi, anti, single, or
mark joins.

For ordinary `=` between same-type Int32, Int64 or Date32 columns on opposite inputs, the
pass copies direct `=`, `<`, `<=`, `>` and `>=` literal filters to the other key. The literal
must have the column's exact type. INNER copies in both directions. LEFT copies only left to
right and RIGHT only right to left. FULL, special joins and null-safe keys do not infer filters.
Original filters and key equalities remain. The pass recognizes reversed comparisons and follows
column handles through projections, renames and preserved join inputs. A copied filter can reject
NULLs on a lower outer join, so inference and reduction share the same fixpoint.

### Grouping and HAVING

For a nonempty list of direct input columns, each HAVING conjunct that references only
those keys has the same truth value for every row of a group, including a NULL group.
`PredicatePushdown` moves such conjuncts below the aggregation. Terms with no references,
aggregate results or unknown columns stay above. Scalar aggregation must still produce its
single group on empty input.

The rule checks `Evaluation::Skip` on the entire HAVING expression, each aggregate call and
the input subtree. A rejected group can skip a failing aggregate argument or another HAVING
term. Limits and unsafe inputs also block the move. The same fixpoint can then combine the
new filter with WHERE and fold contradictory bounds.

Two key-only aggregations with the same ordered column handles need only the inner one.
The inner result already has one row per tuple, including NULLs. The rule accepts an intervening
identity projection and requires a skippable input. It never drops a key position or infers
uniqueness from statistics.

### Proven empty inputs

In the same fixpoint, `PredicatePushdown` replaces a safe filter with a zero-row `ConstScan`
when a conjunct is FALSE or a Boolean NULL, or when exact bounds on one available column do
not overlap. It intersects the typed integer and day ranges above in `i128`, including open
endpoints. It does not use estimates, floating-point ranges, null-safe equivalence classes or
`ConstraintSet::contradictory` as proof. A comparison to NULL alone is not a supported bound.

An empty scan has `rows = []`, not `[[]]`. The pass keeps `Output` and takes column handles in
`AvailableColumns` order. Emptiness propagates through projection, rename, safe map and sort,
a limit over an already empty input, and keyed aggregation with skippable keys and calls
(such as `COUNT(*)`). Scalar aggregation stays in place. The pass checks `Evaluation::Skip`
before eliminating a join or skipping a subtree. Either empty input empties INNER, CROSS and
left SEMI. Left ANTI with an empty right input returns its left input. LEFT and RIGHT require
an empty preserved side; FULL requires both sides empty. Otherwise the join still produces
unmatched rows. Mark and single joins stay in place.

A folded scan records the non-null fields of the replaced schema on its own operator handle.
For a filter, this is the input schema, before the filter rejects NULLs. This lets a retained map
infer the nullability of its expressions. An outer join can still null-extend the same column.

DataFusion import records names, qualifiers and nullability in result order. Both bridges apply
them directly when `Output` wraps a zero-row `ConstScan`. A projected alias can remove the
source qualifier, while two fields with the same name can have different qualifiers. If a rewrite proves
an output field non-null, both bridges restore the promised nullable field with a same-type
`TRY_CAST` at export. This output contract does not supply facts to the optimizer.

## Adding or Changing a Pass

1. Implement the pass under `optd/core/src/optimize/` and add its module/re-export.
2. Implement `OperatorRewrite` for a local rule or `QueryPass` for a whole-query rewrite.
3. Re-export public APIs from `optd/core/src/lib.rs` when needed.
4. Register the pass in `default_pass_manager` at the semantically correct point.
5. Add narrow core tests; add SLT coverage when behavior is observable through DataFusion.
6. Verify convergence and run checks appropriate to the changed surface in `docs/development.md`.
7. Update this document when the pipeline or framework contract changes.

Ordering is semantic. For example, expression cleanup and unnesting must occur before passes that
rely on explicit join shapes. Add or update a pipeline-order test when introducing such a dependency.

## Profiling

Build and run the profiling binary with an optional run count (default `100`):

```sh
cargo build --release -p optd-datafusion --bin profile_passes
./target/release/profile_passes [runs]
```

Output is TSV with query, run, iteration, pass index, pass name, result, and duration. Measure before
encoding performance claims in documentation; do not preserve point-in-time timings as permanent
agent instructions.
