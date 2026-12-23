# Unnesting For Direct Physical Execution

## Summary

By default, the DataFusion connector converts optimized logical IR directly to a DataFusion
physical plan. Use `--logical` in the CLI or SLT tests to compare with logical conversion.

The phase goals and test plan below describe the original unnesting proposal. For current
coverage, see [supported unnesting shapes](holistic_unnesting.md#supported-v1-shapes).

## Current Execution Path

The [DataFusion pipeline](optimizer.md#datafusion-pipeline) runs `HolisticUnnesting` on logical
IR. During direct conversion, `to_df_physical` checks `FreeColumns` on the inner input of a join.
If that input still has free columns, the converter reports `Unsupported` and the runner tries
`to_df_logical`. Build and execution errors do not trigger fallback.

The [TPC-H unnesting test](../optd/connectors/datafusion/src/explain_udfs.rs) checks optimized
IR for remaining correlated subquery joins. It does not test direct physical execution.

## Experimental PostgreSQL SQL emission

[`to_postgres_sql`](../optd/connectors/datafusion/src/to_postgres_sql.rs) passes an optimized
optd `PlannedQuery` through the DataFusion logical bridge and PostgreSQL unparser. This path is
opt-in and does not change PostgreSQL advice or DataFusion execution. Pass the original result
schema to preserve output column names. Parse PostgreSQL numeric literals with
`datafusion.sql_parser.parse_float_as_decimal` before building the IR.

Q4 is a correlated `EXISTS` round trip, not an emitted decorrelation. PostgreSQL plans both
versions as semijoins. Q17 emits a grouped AVG join instead of a scalar subquery. The emitter
keeps outer-join input filters in their own query blocks and rejects inputs that need a scope
but lack one unambiguous alias. It also rejects mark joins such as the tested Q21 shape,
repeated output labels, and alias restoration over repeated source names. Validate emitted
SQL in PostgreSQL before use; this is not a general round-trip guarantee.

## Phase 1: TPC-H Unnesting

The original target was to decorrelate all correlated TPC-H subqueries in optd IR before direct
physical conversion, following DataFusion where practical.

Support at minimum:

- TPC-H Q2-style correlated scalar aggregate subqueries.
- Correlated `EXISTS` lowered to `LeftSemi`.
- Correlated `NOT EXISTS` lowered to `LeftAnti`.
- Correlated `IN` and `NOT IN` forms used by TPC-H.
- Simple equality correlations between outer and inner columns.
- Correlated predicates inside conjunctions after `ExprSimplify`.

Use `FreeColumns` to verify the rewrite:

- Before unnesting, identify subquery-derived join inputs whose inner side has free columns from the outer side.
- After unnesting, assert that rewritten join inputs no longer contain free outer columns.
- For scalar aggregate subqueries, lift correlated conjuncts into the parent join, add inner correlation columns as aggregate grouping keys, and project those keys through wrapper operators as needed.
- If an exposed inner correlation key conflicts with an outer qualified field name, compute a fresh unqualified key and rewrite the lifted join predicate to use it.
- Add optimizer tests that inspect `FreeColumns` on rewritten plans, not only SQL results.
- In the direct physical path, reject any join input whose `FreeColumns` are not
  satisfied by that input's own schema.

## Direct Physical Execution Follow-Up

The proposal called for stricter behavior than the [current fallback](#current-execution-path):

- Require the optimized optd plan to have no correlated join inputs before physical conversion, checked with `FreeColumns`.
- Keep `to_df_logical` available for tests, debugging, and compatibility.
- Ensure physical conversion failures are loud, not silent fallbacks.

## Phase 2 Future Work

The proposal deferred the second phase of unnesting and cited the TUM/Hyper research line:

- `Unnesting Arbitrary Queries`
- `The Complete Story of Joins in Hyper`
- newer work on complex and deeply nested query unnesting

The deferred scope included arbitrary correlated subqueries, `Single` and `Mark` join
handling, deeper nesting, and a general optd-native unnesting framework.

## Testing Strategy

For the current direct physical path:

- Keep focused `--logical` coverage for the compatibility path.
- Keep `to_df_physical` converter-level coverage.
- Test that the optimizer pipeline includes `HolisticUnnesting` after `ExprSimplify`.
- Test that `HolisticUnnesting` lifts correlated semi-join predicates and scalar aggregate predicates, then verify the rewritten inner input with `FreeColumns`.

For Phase 1 implementation:

- Add optimizer tests for every correlated TPC-H shape encountered.
- Add focused tests for scalar aggregate, `EXISTS`, `NOT EXISTS`, `IN`, and `NOT IN`.
- Add tests that verify rewritten inner inputs have no outer references according to `FreeColumns`.
- Add negative tests for unsupported non-TPC-H correlated shapes.
- Add TPC-H SLT coverage proving all correlated TPC-H queries still produce expected results.

For physical execution:

- Add tests proving optd-enabled SQL uses `to_df_physical`.
- Add tests proving DataFusion logical optimization is no longer used after optd optimization.
- Add strict-path TPC-H coverage for all queries affected by unnesting.
