use super::*;
use crate::{CatalogResult, Hyperedge, HyperedgeJoinType, TableId, TableMetadata};
use std::sync::atomic::{AtomicUsize, Ordering};

fn graph(n: usize, mask: usize) -> (QueryContext, QueryHypergraph) {
    let mut ctx = QueryContext::new();
    let nodes = (0..n)
        .map(|i| {
            let label = format!("t{i}");
            let column = ColumnData::new("id", DataType::Int64).add(&mut ctx);
            let root = ctx.add_scan(TableRef::bare(label.clone()), vec![column]);
            HypergraphNode {
                root,
                label,
                available: vec![column],
            }
        })
        .collect::<Vec<_>>();
    let mut edges = Vec::new();
    let mut bit = 1;
    for i in 0..n {
        for j in i + 1..n {
            if mask & bit != 0 {
                let on = binary_predicate(
                    &mut ctx,
                    BinaryOp::Eq,
                    nodes[i].available[0],
                    nodes[j].available[0],
                );
                let source = OperatorData::Join(Join {
                    execution: crate::Execution::Logical,
                    join_type: JoinType::Inner,
                    outer: nodes[i].root,
                    inner: nodes[j].root,
                    on,
                })
                .add(&mut ctx);
                edges.push(Hyperedge {
                    left: 1 << i,
                    right: 1 << j,
                    source,
                    predicate: Some(on),
                    join_type: HyperedgeJoinType::Inner,
                });
            }
            bit <<= 1;
        }
    }
    (ctx, QueryHypergraph { nodes, edges })
}

fn triangle() -> QueryContext {
    let (mut ctx, hg) = graph(3, 7);
    let on = ExprData::Nary {
        op: NaryOp::And,
        exprs: hg.edges[1..].iter().map(|e| e.predicate.unwrap()).collect(),
    }
    .add(&mut ctx);
    let root = OperatorData::Join(Join {
        execution: crate::Execution::Logical,
        join_type: JoinType::Inner,
        outer: hg.edges[0].source,
        inner: hg.nodes[2].root,
        on,
    })
    .add(&mut ctx);
    ctx.set_root(root);
    ctx
}

#[test]
fn custom_catalog_observes_every_lookup_even_if_it_reports_memory_kind() {
    struct CountingCatalog {
        inner: Arc<dyn Catalog>,
        reads: AtomicUsize,
    }
    impl Catalog for CountingCatalog {
        fn kind(&self) -> &str {
            self.inner.kind()
        }
        fn create_table(
            &self,
            table: TableRef,
            schema: Arc<Schema>,
            definition: Option<String>,
        ) -> CatalogResult<TableId> {
            self.inner.create_table(table, schema, definition)
        }
        fn table(&self, id: TableId) -> CatalogResult<TableMetadata> {
            self.inner.table(id)
        }
        fn table_by_ref(&self, table: &TableRef) -> CatalogResult<TableMetadata> {
            self.inner.table_by_ref(table)
        }
        fn table_by_ref_shared(&self, table: &TableRef) -> CatalogResult<Arc<TableMetadata>> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.inner.table_by_ref_shared(table)
        }
        fn drop_table(&self, table: TableRef) -> CatalogResult<()> {
            self.inner.drop_table(table)
        }
        fn set_table_statistics(
            &self,
            table: TableRef,
            statistics: TableStatistics,
        ) -> CatalogResult<()> {
            self.inner.set_table_statistics(table, statistics)
        }
    }
    let run = |mut pass: JoinOrdering| {
        let ctx = triangle();
        let catalog = Arc::new(CountingCatalog {
            inner: crate::test_catalog(&ctx),
            reads: AtomicUsize::new(0),
        });
        for table in ["t0", "t1", "t2"] {
            catalog
                .set_table_statistics(TableRef::bare(table), table_stats("id", 100, 10))
                .unwrap();
        }
        let mut opt = OptimizerContext::new(ctx, catalog.clone());
        pass.run(&mut opt).unwrap();
        (
            catalog.reads.load(Ordering::Relaxed),
            opt.query.root(),
            opt.query.operators,
            opt.query.exprs,
        )
    };
    let normal = run(JoinOrdering::new());
    assert!(normal.0 > 0);
    assert_eq!(normal, run(JoinOrdering::new().release_losing_estimates()));
}

#[test]
fn custom_model_can_stop_on_a_repeated_cut() {
    use std::{collections::HashSet, sync::Mutex};
    #[derive(Default)]
    struct Budget(Mutex<HashSet<(Operator, Operator)>>);
    impl CostModel for Budget {
        type Cost = ();
        fn zero(&self) {}
        fn add(&self, _: (), _: ()) {}
        fn is_better(&self, _: &(), _: &()) -> bool {
            false
        }
        fn operator_cost(
            &self,
            op: Operator,
            ctx: &QueryContext,
            _: &mut AnalysisContext,
        ) -> OptimizeResult<()> {
            if let OperatorData::Join(join) = op.get(ctx)
                && !self.0.lock().unwrap().insert((join.outer, join.inner))
            {
                return Err(OptimizeError::PassError {
                    pass: "Budget",
                    message: "repeated cut".into(),
                });
            }
            Ok(())
        }
    }
    let mut opt = crate::test_optimizer_context(triangle());
    assert!(matches!(
        JoinOrdering::with_cost_model(Budget::default()).run(&mut opt),
        Err(OptimizeError::PassError { pass: "Budget", .. })
    ));
}

fn assert_parity(ctx: QueryContext, hg: QueryHypergraph) {
    let run = |mut query: QueryContext, reuse| {
        let mut analyses = crate::test_analyses(&query);
        let mut solver = DPhyp::new(&mut query, &mut analyses, &hg, &DefaultCostModel);
        solver.release_losers = true;
        solver.reuse = reuse;
        let plan = solver.solve().unwrap().map(|p| p.root);
        let entries = solver
            .dp
            .into_iter()
            .map(|(set, p)| (set, (p.root, p.cost.to_bits())))
            .collect::<HashMap<_, _>>();
        (plan, entries, query.operators, query.exprs)
    };
    assert_eq!(run(ctx.clone(), false), run(ctx, true));
}

#[test]
fn all_graphs_through_five_nodes_keep_every_winner_and_arena_handle() {
    for n in 2..=5 {
        for mask in 0..1 << (n * (n - 1) / 2) {
            let (ctx, hg) = graph(n, mask);
            assert_parity(ctx, hg);
        }
    }
}

#[test]
fn parallel_predicates_cross_products_and_composite_edges_keep_the_same_arena() {
    for composite in [false, true] {
        let (ctx, mut hg) = graph(5, 1023);
        for edge in &mut hg.edges[..3] {
            edge.predicate = None;
        }
        let edge = &hg.edges[5];
        let parallel = Hyperedge {
            left: edge.left | u64::from(composite),
            right: edge.right,
            predicate: edge.predicate,
            source: edge.source,
            join_type: edge.join_type,
        };
        hg.edges.insert(0, parallel);
        assert_parity(ctx, hg);
    }
}
