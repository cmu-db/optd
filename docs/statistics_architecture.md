# Statistics and Value-Lineage Architecture

## Scope

Optimizer statistics are derived lazily for one query and cached in `AnalysisContext`. Persistent
caching and collection scheduling belong at the catalog boundary and are future work.

The implementation borrows behavioral ideas from the `ac/test-card-est` exploration without
sharing its IR property system or expression-specific statistic transforms.

## Separation of concerns

`LogicalFactsAnalysis` derives facts that are true independently of any cardinality model:

- each output column's logical value identity;
- direct base-column provenance through projections, renames, and aliases;
- opaque definitions for computed values;
- equality classes;
- literal and numeric range constraints;
- contradictions and residual predicates.

`CardinalityEstimationV1` consumes those facts alongside catalog statistics and query-local
sketches. It owns estimator policy, fallback assumptions, and operator-specific row-count math.
An expression such as `x + 1` is recorded as an opaque derivation by lineage; lineage does not gain
an `AddOne`, `ExtractYear`, or function-specific variant. A future transformation provider may
recognize the stored expression and derive statistics explicitly.

This distinction also separates two meanings of provenance:

- **value lineage** answers which base or derived logical value an output carries;
- **estimate source** answers whether a number is exact, catalog-provided, sketch-derived,
  operator-derived, or a fallback.

## Demand-driven caching

Both logical facts and cardinality profiles are operator analyses. Existing operator handles are
immutable under the optimizer's append-only invariant, so bottom-up results remain valid until the
analysis context is cleared. Query-local base-column sketches are carried in each catalog
`ColumnStatistics` payload. `PlannedQuery` retains that catalog so post-optimization analysis uses
the same statistical inputs as optimization.

## Sketches

The `optd-sketches` crate provides IR-independent, serializable implementations of:

- HyperLogLog for approximate distinct counts;
- SpaceSaving for bounded frequent-item summaries.

Both consume the canonical scalar byte encoding defined by `optd-core`. Compatibility therefore
does not depend on display formatting or catalog JSON. The complete `ColumnSketches` payload records
the encoding version; HyperLogLog additionally records precision and hash seed. Deserialization and
installation validate sketch shape, counter bounds, population, and encoding compatibility.

A scan prefers an installed HLL over catalog NDV; catalog NDV remains the fallback. SpaceSaving improves equality filters, skewed
equality-join pair counts, and directional semi/anti key coverage. For an inner join, tracked values
contribute their frequency cross-products; for left-side coverage, a tracked left frequency
contributes once when the value is known to occur on the right, independent of right-side duplicate
multiplicity. The untracked remainder uses the NDV-overlap model. Classic HLL is forbidden for set-intersection estimation: inclusion-exclusion subtracts noisy
cardinality estimates and is practically unstable, especially for small overlaps. It currently
improves the join domain estimate only through per-column NDV. Use an intersection-capable
Theta/KMV sketch or sampled overlap when available.

DataFusion does not supply HLL or SpaceSaving payloads automatically. The connector's current
runtime collector obtains exact aggregate row count, non-null count, NDV, minimum, and maximum for
referenced columns. The explicit full-scan collector used by fixture tests and the regression
harness stores HLL and SpaceSaving in the same `ColumnStatistics` payload. Production collection
still requires a bounded/full-scan collector or persisted catalog provider that supplies those
sketches.

Sketches are propagated only while their population remains unchanged:

- projection, rename, sorting, and direct aliases may retain them;
- filtering, limiting, joins, cross products, aggregation, and opaque computations invalidate them;
- a future statistics-transform interface may produce a sound replacement sketch.

## Catalog distributions

`ColumnStatistics::distribution` is separate from HLL and SpaceSaving sketches. A scan with a
catalog row count can retain the distribution in its column profile. Aliases, projections, and
sorts can carry it through if the population stays the same. Filters, limits, joins, and aggregation
invalidate it. Opaque computations do not inherit the input column's distribution.

Equality estimates use the most-common-value (MCV) frequencies and spread the remaining non-null
rows across the estimated number of untracked values. An empty MCV list leaves sketch estimation
available. Range estimates use matching MCV rows and matching fractions of residual histogram
buckets when either component is present. For discrete buckets, interpolation excludes tracked MCV
coordinates from the bucket's support. Unrepresented non-null rows use the range fallback rather
than being assigned to a bucket. If non-null frequency is missing, the table row count minus the
catalog null count is the non-null estimate. With a partial null count, this is an upper bound on
the estimated non-null population, not an assertion that there are no other nulls.

The estimator intersects compatible bounds on each column against the base population before
estimating the remaining conjuncts. An equality inside the intersection uses the base equality
estimate once, not the estimate for the equality and the range separately. An equality outside
that intersection contributes no rows. Int32 and Int64 compare without rounding. Other scalar types must
match the catalog's comparison rules. Unusable distributions fall back to the existing estimator.
Histogram endpoints never become logical bounds, and distribution frequencies are estimates in
full-table row units, not measured query results. The DataFusion runtime collector does not acquire
catalog distributions.

## Join and outer-join facts

Inner joins combine input facts and add equality facts from the join condition. Semi, anti, and mark
joins retain facts from the preserved input. Outer joins do not claim that their `ON` equalities hold
for null-extended rows: left joins retain only left constraints, right joins retain only right
constraints, and full outer joins retain neither side's constraints.

Cardinality profiles materialize nontrivial column equivalence classes from logical value identity.
This lets join estimation avoid repeatedly charging transitive or redundant equality edges while
keeping equality reasoning independent of estimator internals.

Equality estimation separates two quantities:

- pair selectivity estimates matching tuple pairs for inner joins;
- directional coverage estimates the probability that a preserved-side row has at least one
  partner for semi/anti joins.

For left coverage, the uniform fallback is
`left_non_null_fraction * intersection_ndv / left_ndv`. The containment fallback sets
`intersection_ndv = min(left_ndv, right_ndv)`. When compatible ordered bounds are available,
disjoint ranges prove a zero intersection and numeric/date ranges scale each side's NDV by the
fraction of its range in the overlap. This remains a uniform approximation; histograms and samples
are the planned replacement. Multiple independent equality edges currently multiply their
single-column estimates; sampled multi-column NDV and overlap are required for correlated composite
keys.

Provider-asserted single-column unique keys make non-null frequency an exact NDV while the profile
still represents the complete base population. A later join may duplicate those values, so the
uniqueness shortcut is not reused once row provenance becomes derived. A single-column FK to a
complete, unfiltered referenced population proves that every surviving non-null local row has a
partner. Filtering the referenced side invalidates that coverage guarantee.

Semi-join output profiles apply occupancy thinning to unrelated columns and cap equality-key NDV by
the estimated intersection domain. Ordinary equality makes the surviving key non-null. For a pure
single-key anti join, the key's unmatched non-null frequency and NDV are the directional complements
of matched coverage; with multiple keys or residual predicates, the conservative occupancy fallback
is retained because a row may fail for another reason.

## Filtered NDV propagation

Selection distinguishes value-domain restriction from row thinning:

- direct equality yields at most one surviving value, inequality removes the modeled literal from
  the domain, and ordered ranges proportionally reduce NDV after removing the input null fraction
  from predicate selectivity; discrete strict comparisons also tighten to the predecessor/successor;
- other columns use the uniform occupancy model
  `D' = D * (1 - (1 - s)^(F / D))`, where `F / D` is average non-null multiplicity and `s` is row
  survival probability.

The occupancy model is more useful than merely capping NDV by output rows, but it still assumes
independent thinning and uniform multiplicity. Conditional statistics and sampling are needed for
correlated filters.

## Extension points

Planned extensions should preserve these boundaries:

- persist base sketches through the catalog statistics contract;
- extend histogram/sampling consumers to additional types and join estimation;
- add multi-column sketches with explicit population and encoding compatibility;
- recognize derived expressions through an estimator/planner transformation interface rather than
  adding variants to `ValueId`;
- expose derivation traces for explain output without making them part of logical identity.
