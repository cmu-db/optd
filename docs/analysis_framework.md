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
- `CardinalityEstimationV1` shares cached profiles internally through `Arc`. Its public `get`
  returns an owned `CardinalityProfile`.

`LogicalFactsAnalysis` keeps estimator-independent value lineage and predicate constraints separate
from cardinality policy. `CardinalityEstimationV1` consumes those facts, catalog key relationships,
and query-local base-column sketches. Pair selectivity, directional join-key coverage, and filtered
NDV propagation remain estimator policy rather than logical facts. See
[`statistics_architecture.md`](statistics_architecture.md) for the ownership and propagation
contracts.

## Future: Indexed Representation

The original design considered a link-cut tree for incremental updates to a tree-shaped plan.
The current `ParentIndex` instead supports shared inputs and rebuilds from the root.
