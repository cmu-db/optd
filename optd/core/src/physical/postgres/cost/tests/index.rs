use super::*;
use crate::physical::{
    BTreeScan, IndexBound, IndexKey, IndexRef, ScanDirection, postgres::PgUniqueBTree,
};
use crate::{NullOrdering, SortDirection, SortKey};

#[test]
fn unique_probe_requires_height_and_charges_only_residual_checks() {
    let mut query = QueryContext::new();
    let table = TableRef::bare("items");
    let id = ColumnData::new("id", DataType::Int32).add(&mut query);
    let key = ExprData::ColumnRef(id).add(&mut query);
    let literal = ExprData::Literal(ScalarValue::Int32(42)).add(&mut query);
    let equality = ExprData::Binary {
        op: BinaryOp::Eq,
        left: key,
        right: literal,
    }
    .add(&mut query);
    let residual = ExprData::Binary {
        op: BinaryOp::GtEq,
        left: key,
        right: literal,
    }
    .add(&mut query);
    let predicate = ExprData::Nary {
        op: NaryOp::And,
        exprs: vec![equality, residual],
    }
    .add(&mut query);
    let mut probe = |recheck| {
        OperatorData::Scan(Scan {
            table: table.clone(),
            columns: vec![id],
            execution: Execution::Physical {
                method: ScanMethod::BTree(Box::new(BTreeScan {
                    index: IndexRef {
                        name: "items_pkey".into(),
                        keys: vec![IndexKey {
                            order: SortKey {
                                expr: key,
                                direction: SortDirection::Asc,
                                nulls: NullOrdering::Last,
                            },
                            collation: None,
                        }],
                    },
                    direction: ScanDirection::Forward,
                    index_only: false,
                    parallel_aware: false,
                    bounds: vec![IndexBound {
                        key: 0,
                        predicate: equality,
                        recheck,
                    }],
                })),
                parallelism: NonZeroUsize::MIN,
            },
        })
        .add(&mut query)
    };
    let exact = probe(false);
    let lossy = probe(true);
    let catalog = MemoryCatalog::new("memory", "public");
    let context = CostContext::new(&query, &catalog);
    let mut metadata = PgPlanningMetadata::default();
    metadata.relations.insert(
        table.clone(),
        PgRelationStats {
            pages: 64.0,
            rows: 1024.0,
        },
    );
    let index = PgUniqueBTree {
        column: "id".into(),
        pages: 16.0,
        rows: 1024.0,
        tree_height: None,
    };
    metadata
        .unique_btrees
        .insert(table.clone(), [("items_pkey".to_owned(), index)].into());
    let full = CardinalityProfile::unknown_for_columns(1024.0, [id]);
    let price = |metadata: &PgPlanningMetadata, context: &CostContext<'_>| {
        PostgresCostModel::new(metadata)?.estimate(exact.get(&query), &[], &full, context)
    };
    assert!(matches!(
        price(&metadata, &context),
        Err(CostError::InvalidContext(_))
    ));
    let estimate = |metadata: &PgPlanningMetadata, context: &CostContext<'_>| {
        PostgresCostModel::new(metadata)?
            .with_estimated_heights()
            .estimate(exact.get(&query), &[], &full, context)
    };
    let mut unknown = metadata.clone();
    assert_cost(
        estimate(&unknown, &context).unwrap().cost.first,
        0.275,
        8.2925,
    );
    metadata
        .unique_btrees
        .get_mut(&table)
        .unwrap()
        .get_mut("items_pkey")
        .unwrap()
        .tree_height = Some(1);
    let single = price(&metadata, &context).unwrap();
    assert_eq!(single.rows, 1.0);
    assert_cost(single.cost.first, 0.275, 8.2925);
    let repeated = CostContext {
        expected_loops: 1000.0,
        ..context
    };
    assert!(matches!(
        price(&metadata, &repeated),
        Err(CostError::InvalidContext(_))
    ));
    metadata.total_table_pages = Some(64.0);
    let cached = price(&metadata, &repeated).unwrap();
    assert!(estimate(&unknown, &repeated).is_err());
    unknown.total_table_pages = metadata.total_table_pages;
    assert_eq!(estimate(&unknown, &repeated).unwrap().cost, cached.cost);
    assert!(price(&unknown, &repeated).is_err());
    assert_cost(cached.cost.first, 0.275, 0.6125);
    assert_eq!(cached.cost.first, cached.cost.rescan);
    let model = PostgresCostModel::new(&metadata).unwrap();
    for (input, checks) in [(exact, 1.0), (lossy, 2.0)] {
        let scan = model
            .estimate(input.get(&query), &[], &full, &context)
            .unwrap();
        let filter = OperatorData::Selection(Selection {
            execution: Execution::Physical {
                method: (),
                parallelism: NonZeroUsize::MIN,
            },
            input,
            predicate,
        });
        let result = model
            .estimate(&filter, &[scan.as_input(&full)], &full, &context)
            .unwrap();
        assert_eq!(result.rows, 1.0);
        assert!((result.cost.first.total - 8.2925 - checks * 0.0025).abs() < 1e-9);
    }
}
