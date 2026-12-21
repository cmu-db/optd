use super::*;
use crate::{
    AvailableColumns, Execution::Logical, FreeColumns, NaryOp, PassResult, ScalarValue, Selection,
    TableRef, optimize::QueryPass,
};

fn mixed_scope(grouped: bool) -> OptimizerContext {
    let mut q = QueryContext::new();
    let [l, t, b, u, v, count, total] = ["l", "t", "b", "u", "v", "count", "total"]
        .map(|name| ColumnData::new(name, DataType::Int64).add(&mut q));
    let outer = q.add_repeatable_scan(TableRef::bare("l"), vec![l]);
    let middle = q.add_repeatable_scan(TableRef::bare("t"), vec![t, b]);
    let inner = q.add_repeatable_scan(TableRef::bare("u"), vec![u, v]);
    let mut eq = |left, right| {
        ExprData::Binary {
            op: BinaryOp::Eq,
            left: ExprData::ColumnRef(left).add(&mut q),
            right: ExprData::ColumnRef(right).add(&mut q),
        }
        .add(&mut q)
    };
    let left_filter = eq(t, l);
    let exprs = vec![eq(u, l), eq(v, b)];
    let middle = OperatorData::Selection(Selection {
        execution: Logical,
        input: middle,
        predicate: left_filter,
    })
    .add(&mut q);
    let inner = OperatorData::Selection(Selection {
        execution: Logical,
        input: inner,
        predicate: ExprData::Nary {
            op: NaryOp::And,
            exprs,
        }
        .add(&mut q),
    })
    .add(&mut q);
    let inner = OperatorData::Aggregation(Aggregation {
        execution: Logical,
        input: inner,
        keys: if grouped {
            key_exprs(&[u], &mut q)
        } else {
            vec![]
        },
        aggregates: vec![(count, AggregateExpr::CountStar)],
    })
    .add(&mut q);
    let inner = OperatorData::Projection(Projection {
        execution: Logical,
        input: inner,
        columns: vec![count],
    })
    .add(&mut q);
    let on = ExprData::Literal(ScalarValue::Boolean(true)).add(&mut q);
    let joined = OperatorData::Join(Join {
        execution: Logical,
        join_type: JoinType::Single,
        outer: middle,
        inner,
        on,
    })
    .add(&mut q);
    let input = OperatorData::Selection(Selection {
        execution: Logical,
        input: joined,
        predicate: ExprData::Binary {
            op: BinaryOp::Gt,
            left: ExprData::ColumnRef(count).add(&mut q),
            right: ExprData::Literal(ScalarValue::Int64(0)).add(&mut q),
        }
        .add(&mut q),
    })
    .add(&mut q);
    let inner = OperatorData::Aggregation(Aggregation {
        execution: Logical,
        input,
        keys: vec![],
        aggregates: vec![(total, AggregateExpr::CountStar)],
    })
    .add(&mut q);
    let root = OperatorData::Join(Join {
        execution: Logical,
        join_type: JoinType::Single,
        outer,
        inner,
        on,
    })
    .add(&mut q);
    q.set_root(root);
    crate::test_optimizer_context(q)
}

#[test]
fn rebases_nested_left_before_partitioning_and_closes_every_input() {
    let mut ctx = mixed_scope(false);
    let original = ctx.query.root().unwrap();
    let visible = ctx
        .analyses
        .get::<AvailableColumns>(&ctx.query, original)
        .unwrap();
    let mut pass = super::super::HolisticUnnesting;
    assert_eq!(pass.run(&mut ctx).unwrap(), PassResult::Changed);
    let root = ctx.query.root().unwrap();
    assert_eq!(
        ctx.analyses
            .get::<AvailableColumns>(&ctx.query, root)
            .unwrap(),
        visible
    );
    let mut inputs = vec![root];
    while let Some(input) = inputs.pop() {
        assert!(
            ctx.analyses
                .get::<FreeColumns>(&ctx.query, input)
                .unwrap()
                .is_empty()
        );
        inputs.extend(input.get(&ctx.query).inputs());
    }
    assert_eq!(pass.run(&mut ctx).unwrap(), PassResult::Unchanged);
    assert_eq!(ctx.query.root(), Some(root));
}

#[test]
fn does_not_publish_a_partial_rewrite_for_a_grouped_nested_scalar() {
    let mut ctx = mixed_scope(true);
    let original = ctx.query.root();
    assert_eq!(
        super::super::HolisticUnnesting.run(&mut ctx).unwrap(),
        PassResult::Unchanged
    );
    assert_eq!(ctx.query.root(), original);
}
