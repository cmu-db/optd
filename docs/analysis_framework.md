# Analysis Framework

## Goal

Use `analyses.get::<A>(ctx, op)` to request an analysis of one operator. The analysis decides
whether to inspect inputs, walk parents, traverse the whole plan, or consult the catalog.
The [traits, registry, and tests](../optd/core/src/analysis.rs) live in `optd-core`.

## Core Traits

- `Analyzable` defines the result type `Value` and the `get` method that `AnalysisContext::get`
  calls. An analysis need not store state.
- `AnalysisContext` owns the catalog, cardinality settings, query-local column sketches, and a
  registry of analysis instances. `registry_entry` creates an instance on first use, keyed by type.
- `Analysis` lets the registry downcast an instance and clear its cache. The internal
  `CachedAnalysis` trait provides `get_cached` for analyses that compute one value per handle.
  `OperatorAnalysisState` tracks both cached values and computations in progress. If `get_cached`
  encounters the same analysis and operator recursively, it returns `AnalysisError::CyclicDependency`.

## Computation Strategies

### Bottom-up (synthesized)

A bottom-up analysis can request results for its inputs. For example, `AvailableColumns` combines
input columns for an inner join. The [append-only invariant](optimizer.md#append-only-invariant)
keeps the subtree under an existing handle stable, even when a rewrite replaces it in the active
plan. Results that also depend on statistics require the same analysis inputs.

### Top-down (inherited)

An operator can have several parents when the plan shares a subtree. Use
`analyses.get::<ParentsOf>(ctx, op)` to get a `Vec<Operator>` of immediate parents. The vector
is empty for the root, an unreachable operator, or a query without a root.

`ParentsOf` builds a `ParentIndex` for the reachable plan on demand. It checks the root on each
lookup and rebuilds the index when the root changes. No manual `clear()` is needed for that change.
For an example that walks multiple parent paths, see [`JoinGroupOf`](query_hypergraph.md#hypergraph-construction).

## Caching Policy

- `AnalysisContext::clear` clears registered caches but keeps the instances, catalog, cardinality
  settings, and base sketches. Installing column sketches or changing the validated cardinality
  settings clears derived results.
- `fork()` creates a fresh registry with the same analysis inputs. Likewise, `PlannedQuery::analyze`
  starts with fresh caches and the inputs retained by `OptimizerContext::into_planned_query`.
- `CardinalityEstimationV1` and the default logical cost model share cached profiles through `Arc`.
  The public `get` returns an owned `CardinalityProfile`.
- Join-key checks use `Catalog::table_by_ref_shared` to read immutable metadata snapshots.
  `MemoryCatalog` shares a snapshot until statistics change or the table is dropped. Existing
  readers keep the old snapshot. Other catalogs default to wrapping an owned lookup.
  A snapshot covers one table lookup, not the whole query. Providers must supply consistent
  metadata across table references. Clear or recreate the analysis context after catalog changes.

`LogicalFactsAnalysis` keeps estimator-independent value lineage and predicate constraints separate
from cardinality policy. `CardinalityEstimationV1` consumes those facts, catalog key relationships,
and query-local base-column sketches. Pair selectivity, directional join-key coverage, and filtered
NDV propagation remain estimator policy rather than logical facts. See
[`statistics_architecture.md`](statistics_architecture.md) for the ownership and propagation
contracts.

### Base-filter conjunctions

`BaseFilterPolicy::Independence` keeps V1's original order. It applies grouped comparisons,
then residual predicates in input order, then prepared LIKE groups. Later residuals see the
profile left by earlier filters.

`AnalysisContext::set_base_filter_policy(BaseFilterPolicy::ExponentialBackoff)` opts into a
correlation heuristic. For an `AND` over one scan, V1 estimates each column's predicates
against the unfiltered input using the same comparison, logical constraint, and LIKE rules.
It sorts the resulting selectivities from smallest to largest and combines them as
`s1 * sqrt(s2) * s3^(1/4) * ...`. A zero stays zero. This can overestimate rows when
predicates are independent or negatively correlated.

The scan may have projections or renames. V1 keeps the default path for stacked filters,
joins, mixed-column terms, repeated aliases of one value, and groups covering a declared
unique key. A single-column `OR` stays inside its group. Changing policy clears cached
estimates. Forks and planned queries retain the choice.

### LIKE filters

For a selection, V1 groups case-sensitive `LIKE` and `NOT LIKE` predicates on the same
UTF-8 column, including `AND`, `OR`, and `NOT` over those predicates. It evaluates the
whole expression once per most-common value (MCV). NULL inputs never pass. If `M`
tracked rows match, `T` rows are tracked, and `F` are non-null, the estimate is
`M + (F - T) * p`, bounded by `M` and `M + F - T`. These bounds refer to catalog
estimates, not guarantees about the data.

For the untracked rows only, `%` matches all and a literal without wildcards uses
uniform remaining NDV unless it was already tracked. Other patterns use the configured
LIKE prior. With MCVs, divide that prior by the number of literal characters (at least
one) to discount longer patterns without assuming independent characters. This is a
heuristic, not a substring statistic. Negation complements the non-null probability.
After removing duplicates and direct complements, use the midpoint of the possible
intersection `[max(0, 1 - sum(1 - p_i)), min(p_i)]` for `AND` and its dual for `OR`.
This avoids multiplying small probabilities for correlated substrings. The midpoint
can still overestimate disjoint patterns or underestimate highly overlapping ones.

V1 pushes negation to leaves and flattens adjacent identical Boolean operators before
estimating overlap. When an equality fixes the input column, V1 tests that literal
against the pattern group and leaves the equality estimate unchanged or multiplies
it by zero. Other direct comparisons on that column already reject NULL, so V1 uses
the conditional non-null LIKE fraction. It does not model correlation with their ranges.
These adjustments affect estimates only, not logical constraints or execution.

To bound planning work, V1 falls back to generic predicate estimation if parsing a
selection visits more than 128 nodes or reads more than 16 KiB of pattern text. For
each column group, it also caps matching at 1,048,576 estimated token-by-byte steps
across all tested values. A group over budget contributes no partial MCV estimate.

`_` matches one Unicode scalar and `%` matches any sequence. Backslash can quote `%`,
`_`, or itself. The IR has no custom escape field. Ambiguous backslashes, dynamic
patterns, `ILIKE`, and mixed-column disjunctions retain the generic fallback.

## Future: Indexed Representation

The original design considered a link-cut tree for incremental updates to a tree-shaped plan.
The current `ParentIndex` instead supports shared inputs and rebuilds from the root.
