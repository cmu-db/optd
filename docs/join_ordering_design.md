# Join Ordering Pass Design

## References

- Moerkotte & Neumann, "Dynamic Programming Strikes Back" (DPhyp), SIGMOD 2008.
- Moerkotte & Neumann, "Analysis of Two Existing and One New DP Algorithm for Bushy Join Trees" (DPccp), VLDB 2006.
- Neumann & Radke, "Adaptive Optimization of Very Large Join Queries", SIGMOD 2018.
- Birler & Neumann, "Efficient Enumeration of the Complete Join Search Space" (CD-A/CD-E), DBPL 2025.

---

## Goal

[`JoinOrdering`](../optd/core/src/optimize/join_ordering.rs) searches for a low-cost bushy
logical join tree for each join group. It does not select physical join methods. The optional
[PostgreSQL search](optimizer.md#postgresql-fixed-tree-search) preserves the chosen join order
and input sides.

## Multi-Group Queries

A join group is a maximal contiguous subtree of `Join` and `CrossProduct` operators. A non-join
operator such as an aggregation separates groups, even if it has joins both above and below it.

### Identifying Join Groups

`collect_join_group_roots` visits children first. It records a `Join` or `CrossProduct` if it
has no parent or its parent is neither operator. Traversal continues through unary operators
so it finds nested groups.

### Processing Order

`JoinOrdering::run` clears the analysis caches and collects group roots bottom-up. It calls
[`build_hypergraph`](query_hypergraph.md#hypergraph-construction) directly for each root and
keeps groups with at least two nodes. It builds **all** graphs before solving any group and
collects winners before applying replacements. An outer group therefore sees the original inner
subtree during costing, not the newly chosen inner plan.

## Algorithm Selection

The pass uses DPhyp regardless of group size. Neumann and Radke (2018) describe a different,
adaptive strategy that counts connected subgraphs to estimate search effort. Alternatives in
the paper include linearized dynamic programming over an IKKBZ order and GOO-DP, which starts
with a greedy tree and optimizes subtrees.

## DPhyp (Moerkotte & Neumann 2008)

DPhyp enumerates pairs of disjoint connected subgraphs linked by a hyperedge (csg-cmp pairs).
Either input can itself be a join, which permits bushy trees.

### Data Structures

`NodeSet` is a `u64` bitmask. The [graph builder](../optd/core/src/hypergraph.rs) asserts that
each node index is less than 64. `DPhyp::solve` separately returns a pass error for a graph with
more than 64 nodes. The solver test for 65 nodes constructs its graph by hand.

The dynamic programming table maps each `NodeSet` to a `PlanState` containing the best known
operator handle and its cost. Only tests store a separate `JoinTree` to inspect the tree shape.

### Algorithm

1. Seed each singleton with the node's existing root and the total cost of that subtree.
2. Visit nodes in descending index order. Grow connected sets by enumerating nonempty subsets
   of their neighborhoods. An exclusion set prevents revisiting earlier choices.
3. For each connected set, grow a disjoint complement. `emit_csg_cmp` needs table entries for
   both inputs and at least one connecting edge. An edge connects the inputs when its two
   endpoints fit wholly on opposite sides, in either orientation.
4. Append a candidate for the pair, combine its local cost with both stored child costs, and
   keep it if the union has no entry or `CostModel::is_better` prefers it.
5. Return the entry for the full node set. If there is none, the pass leaves the group alone.

### Repeated complements

Each neighbor of a connected set starts a separate complement search with the same exclusion
set. In a triangle, for example, both B and C grow the complement BC of A. Removing the second
visit would shift operator and expression handles in the append-only arena.

`JoinOrdering::new().release_losing_estimates()` still appends every candidate. With a
`MemoryCatalog`, the pass costs the group against a private snapshot of its metadata. If all
edge endpoints are singletons, it skips costing a complement that contains a previously
visited seed for the same connected set. Every connected complement can grow from any of its
seeds in such a graph. During this search, only strict supersets of the connected set can
change in the DP table. Both input plans therefore stay fixed. The ordered cut selects the
same join type and predicates, and the default cost cannot beat the incumbent twice.

Composite endpoints, custom catalogs and custom cost models retain every costing call.

### Neighborhood

```
neighborhood(S, X, hg) -> NodeSet:
    result = {}
    for each edge e in hg.edges:
        if e.left ⊆ S and e.right ∩ S = {} and e.right ∩ X = {}:
            result |= min(e.right)   // canonical representative of the right hypernode
        if e.right ⊆ S and e.left ∩ S = {} and e.left ∩ X = {}:
            result |= min(e.left)
    return result
```

`min(hypernode)` is the lowest-indexed node in the hypernode (canonical representative
for hyperedge traversal, per §2.3 of DPhyp).

---

## Cost Model

The classical `C_out` model minimizes the sum of intermediate cardinalities. It charges zero
for a leaf and adds the join's output cardinality to its child costs.

`JoinOrdering::new()` instead uses [`DefaultCostModel`](../optd/core/src/cost.rs), which costs
logical operators using cached [cardinality profiles](cardinality_estimation_v1.md#joinordering-integration)
from `CardinalityEstimationV1`.
A column-to-column `=` or `IS NOT DISTINCT FROM` conjunct makes a join `HashLike`, even with
residual predicates. The cost includes input and output rows weighted by column count and a
sublinear term in the input row-count product. Other joins and cross products are
`NestedLoopLike` and cost the input row-count product plus output rows.

Use `JoinOrdering::with_cost_model` to supply a different logical `CostModel`. The model defines
how to combine and compare costs as well as how to price each operator.

## Plan Reconstruction

`materialize_candidate_join` appends logical IR **before** costing. The first connecting edge's
source operator supplies the join type. This preserves information such as a `LeftMark` marker
that the hypergraph's compatibility class does not encode. The candidate combines the connecting
predicates with `AND`. With no predicates, an inner join becomes a `CrossProduct` and other join
types use a literal `true` condition. The winning handle already refers to the complete plan.

## Pass Integration

The pass records group replacements in the rewrite map, rebuilds reachable parents, and reports
`Changed` if it found replacements. The [pass manager](optimizer.md#pass-manager) resolves the
root and invokes the pass again. A guard keyed by query context and optimizer run returns
`Unchanged` without repeating the search. A run with no eligible groups does not set this guard.

## Multi-Group Example

```sql
SELECT sub.x, c.z
FROM (
    SELECT a.x, SUM(b.y) AS total
    FROM a JOIN b ON a.id = b.id
    GROUP BY a.x
) sub
JOIN c ON sub.x = c.z
```

IR tree (simplified):

```
Projection
└── Join(sub ⋈ c)          ← group root 1
    ├── Aggregation
    │   └── Join(a ⋈ b)    ← group root 2
    └── Scan(c)
```

`collect_join_group_roots` returns `[Join(a ⋈ b), Join(sub ⋈ c)]` in bottom-up order.
The outer graph treats the aggregation as one node.
