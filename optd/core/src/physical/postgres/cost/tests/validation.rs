use super::*;
use crate::physical::postgres::PgUniqueBTree;

#[test]
fn rejects_invalid_snapshot_before_costing() {
    let table = TableRef::bare("items");
    let index = PgUniqueBTree {
        column: "id".into(),
        pages: f64::NAN,
        rows: 100.0,
        tree_height: Some(1),
    };
    for metadata in [
        PgPlanningMetadata {
            seq_page_cost: f64::NAN,
            ..Default::default()
        },
        PgPlanningMetadata {
            cpu_tuple_cost: -1.0,
            ..Default::default()
        },
        PgPlanningMetadata {
            parallel_tuple_cost: f64::INFINITY,
            ..Default::default()
        },
        PgPlanningMetadata {
            hash_mem_multiplier: f64::NAN,
            ..Default::default()
        },
        PgPlanningMetadata {
            block_size_bytes: 0,
            ..Default::default()
        },
        PgPlanningMetadata {
            effective_cache_bytes: 0,
            ..Default::default()
        },
        PgPlanningMetadata {
            work_mem_bytes: 0,
            ..Default::default()
        },
        PgPlanningMetadata {
            max_parallel_workers_per_gather: usize::MAX,
            ..Default::default()
        },
        PgPlanningMetadata {
            total_table_pages: Some(-1.0),
            ..Default::default()
        },
        PgPlanningMetadata {
            relations: [(
                table.clone(),
                PgRelationStats {
                    pages: 1.0,
                    rows: f64::INFINITY,
                },
            )]
            .into(),
            ..Default::default()
        },
        PgPlanningMetadata {
            unique_btrees: [(table, [("pkey".to_owned(), index)].into())].into(),
            ..Default::default()
        },
    ] {
        assert!(
            matches!(
                PostgresCostModel::new(&metadata),
                Err(CostError::InvalidContext(_))
            ),
            "{metadata:?}"
        );
    }
}

#[test]
fn rejects_invalid_rows_and_overflow_instead_of_returning_a_price() {
    let query = QueryContext::new();
    let catalog = MemoryCatalog::new("memory", "public");
    let context = CostContext::new(&query, &catalog);
    let table = TableRef::bare("items");
    let scan = OperatorData::Scan(Scan {
        table: table.clone(),
        columns: vec![],
        execution: Execution::Physical {
            method: ScanMethod::Sequential {
                parallel_aware: false,
            },
            parallelism: NonZeroUsize::MIN,
        },
    });
    for (rows, seq_page_cost) in [(f64::NAN, 1.0), (-1.0, 1.0), (10.0, f64::MAX)] {
        let metadata = PgPlanningMetadata {
            seq_page_cost,
            relations: [(
                table.clone(),
                PgRelationStats {
                    pages: 2.0,
                    rows: 10.0,
                },
            )]
            .into(),
            ..Default::default()
        };
        let output = CardinalityProfile::unknown_for_columns(rows, []);
        let model = PostgresCostModel::new(&metadata).unwrap();
        assert!(matches!(
            model.estimate(&scan, &[], &output, &context),
            Err(CostError::InvalidContext(_))
        ));
    }
}
