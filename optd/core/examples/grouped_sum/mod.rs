//! Hand-built alternatives for SELECT region, SUM(amount) FROM orders
//! WHERE amount > 100 GROUP BY region. No optimizer or backend is involved.

use arrow_schema::{DataType, Field, Schema};
use optd_core::physical::{
    AggregateMethod, AggregateStage, AggregateState, AggregateStrategy, ScanMethod,
};
use optd_core::{
    AggregateExpr, AggregateFunction, Aggregation, BinaryOp, Catalog, ColumnData, Execution,
    ExprData, Gather, MemoryCatalog, Operator, OperatorData, PlannedQuery, QueryContext,
    ScalarValue, Scan, Selection, TableRef,
};
use std::num::NonZeroUsize;
use std::sync::Arc;

pub struct GroupedSum {
    pub plan: PlannedQuery,
    pub serial: Operator,
    pub parallel: Operator,
    pub worker_only: Operator,
}

pub fn grouped_sum() -> Result<GroupedSum, Box<dyn std::error::Error>> {
    let mut ctx = QueryContext::new();
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    let table = TableRef::bare("orders");
    catalog.create_table(
        table.clone(),
        Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, false),
            Field::new("amount", DataType::Int32, true),
        ])),
        None,
    )?;
    let region = ColumnData::new("region", DataType::Utf8).add(&mut ctx);
    let amount = ColumnData::new("amount", DataType::Int32).add(&mut ctx);
    let total = ColumnData::new("total", DataType::Int64).add(&mut ctx);
    let key = ExprData::ColumnRef(region).add(&mut ctx);
    let arg = ExprData::ColumnRef(amount).add(&mut ctx);
    let threshold = ExprData::Literal(ScalarValue::Int32(100)).add(&mut ctx);
    let predicate = ExprData::Binary {
        op: BinaryOp::Gt,
        left: arg,
        right: threshold,
    }
    .add(&mut ctx);
    let sum = AggregateExpr::Func {
        func: AggregateFunction::Sum,
        arg,
        distinct: false,
    };
    let scan = Scan {
        execution: Execution::Logical,
        table,
        columns: vec![region, amount],
    };
    let filter = Selection {
        execution: Execution::Logical,
        input: OperatorData::Scan(scan.clone()).add(&mut ctx),
        predicate,
    };
    let logical = Aggregation {
        execution: Execution::Logical,
        input: OperatorData::Selection(filter.clone()).add(&mut ctx),
        keys: vec![key],
        aggregates: vec![(total, sum.clone())],
    };
    let root = OperatorData::Aggregation(logical.clone()).add(&mut ctx);
    ctx.set_root(root);
    let original = ctx.pretty();

    let one = NonZeroUsize::MIN;
    let aggregate = |stage, parallelism| Execution::Physical {
        method: AggregateMethod {
            strategy: AggregateStrategy::Hash,
            stage,
        },
        parallelism,
    };
    let mut alternative = |workers: Option<NonZeroUsize>,
                           leader: bool|
     -> Result<Operator, Box<dyn std::error::Error>> {
        let parallelism = match workers {
            None => one,
            Some(n) => NonZeroUsize::new(n.get() + usize::from(leader)).unwrap(),
        };
        let input = OperatorData::Scan(Scan {
            execution: Execution::Physical {
                method: ScanMethod::Sequential {
                    parallel_aware: workers.is_some(),
                },
                parallelism,
            },
            ..scan.clone()
        })
        .add(&mut ctx);
        let input = OperatorData::Selection(Selection {
            input,
            execution: Execution::Physical {
                method: (),
                parallelism,
            },
            ..filter
        })
        .add(&mut ctx);
        let Some(workers_planned) = workers else {
            return Ok(OperatorData::Aggregation(Aggregation {
                input,
                execution: aggregate(AggregateStage::Single, one),
                ..logical.clone()
            })
            .add(&mut ctx));
        };
        let state = AggregateState::new(&mut ctx, total, sum.clone(), DataType::Int64)?;
        let partial = Aggregation {
            execution: aggregate(AggregateStage::Partial, parallelism),
            keys: vec![key],
            aggregates: vec![state.partial()],
            input,
        };
        let input = OperatorData::Aggregation(partial).add(&mut ctx);
        let input = OperatorData::Gather(Gather {
            input,
            workers_planned,
        })
        .add(&mut ctx);
        let final_stage = Aggregation {
            execution: aggregate(AggregateStage::Final, one),
            keys: vec![key],
            aggregates: vec![state.finalize()],
            input,
        };
        final_stage.validate_states(&ctx)?;
        Ok(OperatorData::Aggregation(final_stage).add(&mut ctx))
    };
    let serial = alternative(None, false)?;
    let parallel = alternative(NonZeroUsize::new(2), true)?;
    let worker_only = alternative(Some(one), false)?;
    assert_eq!(ctx.root(), Some(root));
    assert_eq!(ctx.pretty(), original);
    Ok(GroupedSum {
        plan: PlannedQuery::new(ctx, catalog),
        serial,
        parallel,
        worker_only,
    })
}
