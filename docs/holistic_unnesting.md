# Holistic unnesting

`HolisticUnnesting` runs after `SubqueryToJoin` and `ExprSimplify` in the DataFusion
connector. It applies a closed rewrite to one reachable site at a time, then
rediscovers sites from the new root. Rewrites append operators, expressions,
and column metadata. They do not mutate existing handles.

The pass adapts the outermost-first approach of Thomas Neumann's "Improving
Unnesting of Complex Queries" (BTW 2025). It supports predicate lifting for
non-aggregate subqueries and distinct binding domains for aggregates, including
one nested scalar. It does not materialize shared domains.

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

The aggregate rewrite requires a repeatable, closed outer input and a
repeatable, closed inner base beneath the filters.
It allows supported maps, projections, renames, sorts, and filters above the
aggregate. It rejects unknown functions and table providers, unsupported
nested shapes, and row limits. The connector marks `MemTable` and `ListingTable` scans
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

When `IN` adds mark joins directly above the outer input, the domain can use
just their left input. Each mark preserves every left row and adds only a
marker. The original rows retain the marks for the `IN` test. This requires
that no binding uses a marker and the entire outer tree is closed and
repeatable. This shortcut applies only to scalar aggregates.

A sibling filter can reject a key before the original scalar runs. Building
all bindings can therefore expose an error even in a deterministic expression.
The mark-domain check requires safe evaluation of the source, mark inputs,
scalar filters, arguments and wrappers. It allows the usual skip-safe forms
plus checked constant date bounds, literal prefix matches, non-distinct
`SUM` of an `Int64` or `Decimal128` column when the backend guarantees wrapping
addition, and floating-point scaling of these columns. DataFusion opts into
wrapping `SUM` when it creates the optimizer context. Other backends default
to rejecting this extra evaluation.

The consumer can raise errors too. Unless the join is itself the root, the
shortcut requires one selection that compares an outer column to the scalar
once, then one projection that drops the scalar. Q20 compares available
quantity converted to `Float64` with the scaled sum. Its two outer `IN` marks
share the projection, not the scalar result. The pass installs a replacement
on all paths to the same join in one step, so neither mark sees a partially
rewritten input.

Checking only the operators above the projection misses work on their other
inputs. A change in demand can expose an error there even if the scalar is
safe. The pass walks from the root to the scalar, checking every branch and
visiting each shared operator once. Outside the separately checked scalar and
its consumer filter, it requires repeatable scans, transparent projections,
cross products, and marks, selections or sorts with safe expressions. It
declines `LIMIT` and unfamiliar operators. A division in the scalar, its
consumer or another input of an enclosing mark keeps the correlated join
for logical execution.

The domain can rescan the outer input and use a filtered nested loop for
inequalities. The rewrite targets correctness, not a guaranteed speedup.

## Nested scalar filters

A scalar aggregate filter can read one projected, ungrouped scalar aggregate
with one result and no `HAVING`. The nested domain comes from the filtered
left input of `Single`, even if the aggregate reads only ancestor values.
Only the selection directly above `Single` can supply safe, independent
conjuncts to that input. For example, if `t.k = l.k` in that selection
eliminates key zero, `MAX(10 / u.k)` with `u.k = l.k` does not divide by zero.
If the equality is in a separate selection above the scalar filter, the pass
keeps it there. Moving it below the scalar filter could suppress the error.

If the nested filter reads both `l.k` and `t.b`, the pass first joins the
parent domain to `t`, rebasing any filters on that input. Each resulting row
carries a representative for `l.k` alongside `t.b`. The nested domain groups
these pairs, including pairs with `NULL` components. The pass seeds the nested
aggregate per pair and joins it back to the **ungrouped** intermediate rows
by null-safe identity. Two identical `t` rows share one nested result but
still contribute twice to the parent count.

For a nested scan with a direct, same-type `=` conjunct for every binding,
the pass can group by distinct local representatives instead of attaching
the domain before grouping. For example, `u.b = t.b AND u.k = l.k` gives
`(u.b, u.k)`. The rewritten comparisons `u.b = u.b AND u.k = u.k` still
reject nulls. The seed still uses the actual domain. This can evaluate extra
local groups, so the pass restricts substitution to safe expressions and
aggregates. It does not infer representatives from `OR`, null-safe equality,
or a join input.

## Limits and verification

The pass does not push a correlation through a null-supplying join or across a
row limit. General nested propagation, shared
subquery materialization, and checked per-binding scalar cardinality in the
physical converter are separate work.

Core tests check closure, output handles, convergence, and rejection of
unproved shapes. The correlated aggregate SLT checks SQL results. Connector
runner tests also assert `IrExecutionPath::Physical`; an SLT result alone can
pass through logical fallback. A forced logical run checks that the strict
assertion rejects that path.
