//! Run `cargo run -p optd-core --example fixed_search` without a database.

use arrow_schema::{DataType, Field, Schema};
use optd_core::physical::postgres::search::{PostgresPhysicalPlanning, RequiredProperties};
use optd_core::physical::postgres::{PgPlanningMetadata, PgRelationStats};
use optd_core::{
    BinaryOp, BoxDrawingRenderer, Catalog, ColumnData, ColumnStatistics, Execution, ExprData, Join,
    JoinType, MemoryCatalog, OperatorData, OptimizerContext, PassManager, PhysicalDecision,
    QueryContext, QueryFormatter, ScalarValue, Selection, TableRef, TableStatistics,
};
use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::Arc;

fn main() -> Result<(), Box<dyn Error>> {
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    let mut metadata = PgPlanningMetadata::default();
    for (name, key, rows, pages) in [
        ("orders", "customer_id", 240_000, 1_298),
        ("customers", "id", 4_096, 19),
    ] {
        let table = TableRef::bare(name);
        let schema = Schema::new(vec![Field::new(key, DataType::Int32, false)]);
        catalog.create_table(table.clone(), Arc::new(schema), None)?;
        let stats = ColumnStatistics {
            lower_bound: Some(ScalarValue::Int32(1)),
            upper_bound: Some(ScalarValue::Int32(4_096)),
            frequency: Some(rows),
            distinct: Some(4_096),
            distribution: None,
            sketches: None,
        };
        catalog.set_table_statistics(
            table.clone(),
            TableStatistics {
                row_count: Some(rows),
                size_bytes: Some(pages * 8192),
                column_statistics: [(key.into(), stats)].into(),
                constraints: Default::default(),
            },
        )?;
        metadata.relations.insert(
            table,
            PgRelationStats {
                rows: rows as f64,
                pages: pages as f64,
            },
        );
    }

    let mut query = QueryContext::new();
    let customer_id = ColumnData::new("customer_id", DataType::Int32).add(&mut query);
    let orders = query.add_scan(TableRef::bare("orders"), vec![customer_id]);
    let key = ExprData::ColumnRef(customer_id).add(&mut query);
    let predicate = ExprData::Binary {
        op: BinaryOp::Eq,
        left: key,
        right: ExprData::Literal(ScalarValue::Int32(42)).add(&mut query),
    }
    .add(&mut query);
    let filtered = OperatorData::Selection(Selection {
        execution: Execution::Logical,
        input: orders,
        predicate,
    })
    .add(&mut query);
    let id = ColumnData::new("id", DataType::Int32).add(&mut query);
    let customers = query.add_scan(TableRef::bare("customers"), vec![id]);
    let on = ExprData::Binary {
        op: BinaryOp::Eq,
        left: key,
        right: ExprData::ColumnRef(id).add(&mut query),
    }
    .add(&mut query);
    let join = OperatorData::Join(Join {
        execution: Execution::Logical,
        join_type: JoinType::Inner,
        outer: filtered,
        inner: customers,
        on,
    })
    .add(&mut query);
    query.set_root(join);

    let mut ctx = OptimizerContext::new(query, catalog);
    let mut passes = PassManager::new();
    passes.add_physical_planner(PostgresPhysicalPlanning {
        metadata,
        required: RequiredProperties {
            workers_planned: NonZeroUsize::new(2),
            ..Default::default()
        },
    });
    passes.run(&mut ctx)?;
    let result = ctx.physical_planning().ok_or("missing planning result")?;
    match &result.decision {
        PhysicalDecision::Selected { cost, comparisons } => {
            println!(
                "{comparisons} comparisons for logical root {}",
                result.logical_root
            );
            let tree = QueryFormatter::new(&ctx.query).format_root(cost.root(), Some(cost))?;
            println!("{}", BoxDrawingRenderer::default().render(&tree));
        }
        PhysicalDecision::SelectedJoinSubtree { .. } => {
            return Err("unexpected join-subtree advice".into());
        }
        PhysicalDecision::Skipped(reason) => return Err(format!("skipped: {reason:?}").into()),
    }
    Ok(())
}
