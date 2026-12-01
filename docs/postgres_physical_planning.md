# PostgreSQL-oriented physical advisor

`optd_datafusion::postgres_physical::plan_sql_with_catalog` accepts an immutable
`ValidatedImport` and the same supported SQL boundary as the [planning API](postgres_advisor.md).
It binds/optimizes relational IR first, then enumerates a separate PostgreSQL-oriented
access/join fragment. Native IR is retained; the optional `physical` report and final
trace fragment describe the candidates actually used to emit method hints.

This is an owned, bounded approximation, **not PostgreSQL EXPLAIN, PostgreSQL cost
parity, measured execution, or a performance guarantee**. Original SQL remains
byte-preserved after the hint comment. Filters/projections/aggregation/sorting still
have their original SQL semantics; the fragment is not a full PostgreSQL plan.

## Metadata and eligibility

The physical planner consumes exported relation rows/pages, column widths, NDV/null
statistics, physical correlation, visibility-map page counts, index definitions and
whitelisted cost/cache/work-memory settings. Leaf selectivity is obtained through
metadata-only optd cardinality analysis, including the imported MCV/histogram consumer;
no provider scan or submitted SQL execution occurs.

Eligible indexes must be ordinary, valid/ready/live, nonpartial column B-trees on an
ordinary nonpartitioned table. Keys need default `pg_catalog` operator classes and
matching deterministic column collations. Unsupported index metadata remains in the
private import and produces a limitation; it is never silently treated as eligible.
Names that cannot be represented safely inside a hint comment are also excluded.

Physical join qualification currently requires explicit ON/WHERE predicates;
USING/NATURAL joins return an explicit physical limitation (the relational API
remains independently available). Direct compatible literal equality/ranges bound
an index prefix; later keys are not
used as skip scans. Compatible column equality can bind prefix keys from another
query occurrence. Other predicates still affect leaf filtering but are not guessed
to be index qualifications. Bitmap/expression/partial/specialized paths, general
merge joins, arbitrary expression indexes and general parameterized join subtrees
are not generated.

Index-only eligibility requires every demanded base column (including predicates,
joins and ordering) to be a key/INCLUDE column. Wildcards are expanded conservatively.
It is **not a heap-free execution assertion**: visibility-map coverage contributes
remaining heap work, and actual visibility can change after export.

## Search and properties

At most 32 original scan occurrences are considered. Search follows the optimized
logical join tree in postorder, preserving outer/inner orientation rather than
enumerating alternate join orders. Each subtree retains nondominated startup/total/
I/O/CPU alternatives keyed by required outer bindings, delivered ordering (direction
and NULL placement), and probe columns. Constant-bound index prefixes
can be removed from delivered ordering; forward/backward scans are alternatives.

Parameterized base index paths cannot stand alone. A nested-loop outer must supply
all required bindings. Hash alternatives require an equijoin and unparameterized
inputs. Nested loops preserve outer ordering; hash joins do not. Missing required
ordering incurs a modeled sort before final comparison. Simple LIMIT/OFFSET affects
startup/total comparison; no early-termination or ordering advantage is assumed
through blocking aggregates/distinct or unmodeled computed ordering.

The search has a two-million candidate-comparison ceiling. The native service's shared
two-child admission bound and enforced 60-second planning process deadline also apply;
a physical search error preserves the independently generated join-order hint and
reports why no physical methods were selected. A whole-worker timeout is still
reported as a request failure.

## Cost approximation

Costs use exported settings and are independent of the generic DataFusion work model:

- Sequential: relation pages times sequential page cost, plus tuple/predicate CPU.
- B-tree: estimated descent levels, traversed index pages/tuples, search/tuple CPU,
  and heap pages. Heap page touches interpolate random occupancy and clustered
  access using squared physical correlation. Correlation is **not** cross-column
  dependence. Remaining heap work is reduced only for index-only candidates using
  the exported visibility fraction.
- Cache: effective-cache bytes divided by the estimated table/index working set is
  a static residency assumption, not measured cache occupancy. Cached random page
  work is bounded below by sequential distinct-page cost, not zero or a cheaper
  random-page floor. Otherwise a full uncorrelated index walk could incorrectly
  outrank a sequential scan merely from the static cache assumption.
- Nested loop: repeated parameterized lookups are charged per outer row. Repeated
  distinct probe values can reduce buffer I/O by up to 75%, not comparison/tuple CPU.
  Unparameterized inner materialization and memory-dependent rescan/spill I/O are
  approximated explicitly.
- Hash: build/probe/key CPU, inner tuple width/overhead and work-memory-dependent
  partition spill I/O. Sort: N-log-N comparisons and memory-dependent spill I/O.

Unknown reltuples uses an explicit warned 1,000-row fallback, never an invented empty
population. Missing widths use 16 bytes per demanded column plus 24 bytes of tuple
overhead; missing NDVs use square-root row-count heuristics, bounded by estimated
leaf rows. These are cost assumptions, not collected statistics. Join cardinality
uses uniform independent attributes with duplicate/transitive equality suppression
and null accounting; skewed joins, cross-column dependence and conditional NDVs are
not solved by the leaf MCV consumer. Numeric saturation prevents overflow, not evidence
about actual rows. No parallel-plan, Memoize, merge-join, executor-feedback or full
blocking-operator optimization is claimed. Cost calibration requires future controlled
experiments; one EXPLAIN or timing is not proof of improvement.

## Hints and native API

Only the chosen candidate tree emits `SeqScan`, `IndexScan`, `IndexOnlyScan`,
`HashJoin` or `NestLoop`, together with provenance-safe nested `Leading` when needed.
The formatter does not infer methods directly from predicate text. PostgreSQL may
still add necessary filters/sorts/materialization or implement legal index-only
fallbacks; applicability must be checked on the actual target when executing hints.

Curated basic-only datasets continue to use relational `Leading` recommendations.
Private format-1 imports supply index/cost metadata and use physical planning in the
isolated worker, with the model identifier recorded in optional local history.
The frontend labels fragment estimates separately from actual rows/time and never
fills actual metrics from these costs.
