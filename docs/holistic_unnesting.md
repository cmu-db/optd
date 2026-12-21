# Holistic unnesting

`HolisticUnnesting` runs after `SubqueryToJoin` and `ExprSimplify` in the DataFusion
connector. It applies a closed rewrite to one reachable site at a time, then
rediscovers sites from the new root. Rewrites append operators, expressions,
and column metadata. They do not mutate existing handles.

The pass adapts the outermost-first approach of Thomas Neumann's "Improving
Unnesting of Complex Queries" (BTW 2025). It supports predicate lifting for
non-aggregate subqueries and a binding domain for a single aggregate. It does not
implement the paper's nested propagation or shared-domain materialization.

## Expression lowering

`SubqueryToJoin` converts scalar subqueries to `Single` joins. It lowers bare
`EXISTS` and direct positive `IN` to semi joins, and bare `NOT EXISTS` to anti
joins. Direct nullable `NOT IN` is not rewritten to an anti join. `IN` in a
larger expression uses two non-null marks and a `CASE` to represent SQL's three
truth values.

Before choosing a join for `EXISTS`, the pass can prove that the subquery always
produces one row. A scalar aggregate emits a row even when its input is empty.
The proof only crosses projections, renames, safe maps, and sorts. It also
checks that it can skip the subtree without dropping unproved effects or
potentially failing expressions. It does not cross `HAVING`, `LIMIT`, or
`OFFSET`, and does not apply to grouped aggregates or `IN`.

## The aggregate binding domain

The aggregate rewrite admits a single aggregate with a repeatable, closed
outer input and a repeatable, closed inner input beneath a chain of filters.
It allows supported maps, projections, renames, sorts, and filters above the
aggregate. It rejects unknown functions and table providers, mixed-scope
nested inputs, and row limits. The connector marks `MemTable` and `ListingTable` scans
as repeatable under the assumption that source data stays stable during a
statement. Other providers are not marked by default.

1. Collect the actual outer references in the inner subtree, in outer output
   order. Group the outer input by these keys to produce one row per distinct
   binding tuple, including tuples with `NULL` components. Use fresh column
   handles and physical names for each use of this domain. Restrict binding
   types to ones whose equal values are interchangeable, excluding floating
   point keys, for example.
2. Join the domain to the inner input with the original filters, after replacing
   outer references with domain columns. Aggregate real matches by the domain
   keys and any original grouping keys. No synthetic input rows reach an
   aggregate argument.
3. For an originally ungrouped aggregate, use a left join from a second use of
   the domain to seed one row for each missing binding. At this boundary,
   replace missing `COUNT` values with typed zero. The null-extended values for
   `SUM`, `AVG`, `MIN`, and `MAX` already match their SQL empty-input values.
   Originally grouped aggregates skip this step. A missing group is not an
   empty scalar aggregate.
4. Rebuild the supported wrappers above the aggregate. Reattach the result to
   the original outer input and project away the binding columns. The original
   outer duplicates and visible column handles and order are preserved.

The seed and reattachment joins compare binding identity with `IS NOT DISTINCT
FROM`. They do not change the user's `=` or other comparison. The DataFusion
bridge maps null-safe hash keys to `NullEqualsNull` and uses the full predicate
when it cannot extract a compatible set of hash keys.

`Single` becomes `LeftOuter` only when the result has at most one row for each
binding. For an ungrouped aggregate, the seed establishes that invariant. For a
grouped aggregate, every original grouping key must be fixed by a direct,
same-type equality between that key and a binding column in the input filters.
The pass leaves grouped scalar queries with unproved multiplicity as `Single`.
A free-column check alone does not prove scalar cardinality.

The domain can rescan the outer input and use a filtered nested loop for
inequalities. The rewrite targets correctness, not a guaranteed speedup.

## Limits and verification

A scalar filter can read one nested scalar aggregate that depends only on the
same ancestor binding. For example, an order filter may compare the order total
to the average shipment total for the outer customer. The projected, ungrouped
nested aggregate must have one result and no `HAVING`. Its seeded output has
exactly one row per customer, so it can supply the domain for matching orders.
This does not cover references to both the customer and the current order.

The pass does not push a correlation through a null-supplying join or across a
row limit. General nested propagation, shared
subquery materialization, and checked per-binding scalar cardinality in the
physical converter are separate work.

Core tests check closure, output handles, convergence, and rejection of
unproved shapes. The correlated aggregate SLT checks SQL results. Connector
runner tests also assert `IrExecutionPath::Physical`; an SLT result alone can
pass through logical fallback. A forced logical run checks that the strict
assertion rejects that path.
