# Query Hypergraph

Reference: Birler & Neumann, "Efficient Enumeration of the Complete Join Search Space",
DBPL 2025 at SIGMOD 2025. https://db.in.tum.de/~birler/papers/joinspace.pdf

## Goal

A `QueryHypergraph` represents one [join group](join_ordering_design.md#multi-group-queries).
Nodes are the input subtrees that the group can reorder. Hyperedges encode join predicates and
constraints on which nodes must be present on each side of a join.

The paper's Section 2.5 defines hyperedges as *pairs of sets* `(left_set, right_set)` —
not a single SES — to support efficient physical operators (e.g. hash join) for
multi-relation predicates. The current implementation computes TES bottom-up using
**CD-E** (Algorithm 3 in the paper).

---

## Key Concepts from the Paper

### SES and TES (§2.1, §2.5, §3.1)

- **SES(◦)** — syntactic eligibility set: the set of base relations referenced by the
  predicate of join operator ◦.
- **TES(◦)** — total eligibility set: the extended set of relations that must be present
  in the input of ◦ before it can be applied. TES ⊇ SES. The TES is split into
  `TES-left` and `TES-right` to form the hyperedge `(TES-left, TES-right)`.

### CD-A: TES construction (§3.1, Algorithm 1)

For each join operator ◦_b, bottom-up:

```
TES(◦_b) = SES(◦_b)

for ◦_a in STO(left(◦_b)):          // operators in left subtree
    if ¬assoc(◦_a, ◦_b):  TES(◦_b) += left(◦_a)
    if ¬l-asscom(◦_a, ◦_b): TES(◦_b) += right(◦_a)

for ◦_a in STO(right(◦_b)):         // operators in right subtree
    if ¬assoc(◦_a, ◦_b):  TES(◦_b) += right(◦_a)
    if ¬r-asscom(◦_a, ◦_b): TES(◦_b) += left(◦_a)
```

CD-A is incomplete (over-constrains). CD-E (Algorithm 3) improves it by:
1. Adding only `TES(◦_a)` instead of the full subtree `T(◦_a)`.
2. Skipping the extension when a connectivity check shows the reordering would require
   a cross product anyway (making the restriction redundant).

### Selections and Maps as faux-table nodes (§2.7)

> "Selection and map operators can be interpreted as joins with faux tables. This allows
> them to be considered as a natural part of the query graph."

The paper explicitly includes `Selection` and `Map` as nodes in the hypergraph, treating
them as joins with a single-relation "faux table". Group-by operators are explicitly
excluded from this treatment.

### Cross products (§2.6)

A disconnected query graph (cross product) is handled by adding a dummy edge between
the two disconnected components, reinterpreting `R × S` as `R ⋈_{RS} S` where `RS` is
an always-true predicate between arbitrary representatives.

### Operator compatibility tables (§2.2, Tables 1–3)

The paper provides lookup tables for `assoc(◦_a, ◦_b)`, `l-asscom(◦_a, ◦_b)`, and
`r-asscom(◦_a, ◦_b)` for all combinations of: inner join (B), group join (Z), left outer
join (E), full outer join (K), and their null-rejecting variants. These tables drive TES
construction.

---

## The Key Design Question: Which Operators Are Nodes?

In [`hypergraph.rs`](../optd/core/src/hypergraph.rs), `HypergraphBuilder::collect` descends
only through `Join` and `CrossProduct`. Every other operator becomes one node representing
its entire subtree. For example, a `Rename` supplies its alias as the node label. A `Selection`
or `Map` above a join hides that join from the current graph. The builder does not turn the
selection predicate into a separate edge or introduce a faux table.

## Data Model

- `HypergraphNode` holds the subtree root, a label, and its `AvailableColumns`. Its index in
  `QueryHypergraph::nodes` is the `NodeId`.
- `Hyperedge` stores the source operator, a compatibility class, an optional predicate, and two
  `NodeSet` bitmasks for the left and right endpoints. Each bit represents one node, so a graph
  can contain at most 64 nodes.

## TES Construction Algorithm

`ses_for_predicate` matches the columns used by the predicate against the available columns of
nodes on each input. If it finds no match on one side, it includes **all** nodes on that side.

### CD-E (implemented)

`cd_e_for_predicate` examines previously collected joins in each input subtree. For incompatible
operators, it extends the relevant side with the earlier join's left or right TES only if
`connected` finds a path. The connectivity check uses union-find over edges already collected.
It excludes edges whose combined endpoint mask matches the earlier join's combined TES.

## Hypergraph Construction

`build_hypergraph` builds one graph bottom-up from the supplied root:

- For a `Join`, `conjuncts` flattens nested `AND` expressions into separate edges. Inner joins
  compute endpoints per conjunct. For example, `A.x = C.x AND B.y = C.y` can connect `A` to `C`
  and `B` to `C` independently. Other join types use the whole condition's endpoints for every
  conjunct. In both cases the join record for later TES checks uses the whole condition.
- For a `CrossProduct`, one dummy edge with `predicate: None` connects the lowest-indexed node
  on each side. The edge has the `Inner` compatibility class.

`JoinTreeNormalize` and `JoinOrdering` call the builder directly for each group root. The separate
`HypergraphOf` analysis caches graphs by the root returned by `JoinGroupOf`. `JoinGroupOf` walks
[`ParentsOf`](analysis_framework.md#top-down-inherited) across non-join operators. It returns the
highest join or cross product on one parent path, or `None` if it finds no join. It does not
enumerate all groups.

## Operator Compatibility Tables

`assoc`, `l_asscom`, and `r_asscom` use `HyperedgeJoinType`, not the full IR join type.
`LeftSemi`, `LeftAnti`, `LeftMark`, and `Single` share one class. Both left and right outer
joins use `LeftOuter`. The tables include null-rejecting variants, but `from_join_type` does
not inspect predicates to select them. [Candidate construction](join_ordering_design.md#plan-reconstruction)
uses the source operator to recover the IR join type.

---

## Pretty Printing

Example of `QueryHypergraph::pretty`:

```
Hypergraph (3 nodes, 2 edges)

Nodes:
  [0] orders           @0   columns: [o_orderkey(#0), o_custkey(#1)]
  [1] customer         @1   columns: [c_custkey(#2), c_name(#3)]
  [2] lineitem         @3   columns: [l_orderkey(#4), l_suppkey(#5)]

Edges:
  e0  ({0}, {1})  @2  Inner  (o_custkey(#1) = c_custkey(#2))
  e1  ({0}, {2})  @4  Inner  (o_orderkey(#0) = l_orderkey(#4))
```

- `({0}, {1})` is `(TES-left, TES-right)` as node-index sets. The printer does not show SES.
- `@N` is the node root or edge source operator index. A dummy edge prints `true`.

## Tests

The [builder tests](../optd/core/src/hypergraph.rs) include `selection_between_joins_is_node`,
`cross_product_two_nodes_one_dummy_edge`, `inner_join_conjuncts_get_independent_hyperedge_endpoints`,
and `pretty_print_two_table_join`.

## Paper results and scope

The paper reports that CD-E finds 96.3% of plans with decomposable predicates versus 81.3% for
CD-A (Table 5). These are paper results, not measurements of optd. The paper cites Fent, Birler,
and Neumann (2022) for integrating group-by into the graph. In optd, aggregation remains a group
boundary.
