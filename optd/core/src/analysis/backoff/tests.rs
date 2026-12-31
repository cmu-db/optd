use crate::*;
use arrow_schema::{DataType, Field, Schema};
use std::sync::Arc;

fn fixture(unique: bool) -> (OptimizerContext, Operator, [Column; 3]) {
    with_ndvs(unique, [256, 64, 8])
}

fn with_ndvs(unique: bool, ndvs: [usize; 3]) -> (OptimizerContext, Operator, [Column; 3]) {
    let mut ctx = QueryContext::new();
    let table = TableRef::bare("t");
    let names = ["a", "b", "c"];
    let columns = names.map(|name| ColumnData::new(name, DataType::Int64).add(&mut ctx));
    let scan = ctx.add_scan(table.clone(), columns.to_vec());
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    let schema = Schema::new(
        names
            .map(|name| Field::new(name, DataType::Int64, true))
            .to_vec(),
    );
    catalog
        .create_table(table.clone(), Arc::new(schema), None)
        .unwrap();
    let mut constraints = TableConstraints::default();
    if unique {
        constraints.unique_keys = BoundedVec::try_new(vec![
            UniqueKey::try_new(vec!["a".into(), "b".into()]).unwrap(),
        ])
        .unwrap();
    }
    let skew = ColumnDistributionStatistics {
        most_common_values: Some(
            MostCommonValues::try_new(
                vec![
                    MostCommonValue {
                        value: ScalarValue::Int64(3),
                        frequency: 16384,
                    },
                    MostCommonValue {
                        value: ScalarValue::Int64(1),
                        frequency: 4096,
                    },
                ],
                StatisticsCompleteness::Partial,
                StatisticsProvenance::Synthetic,
            )
            .unwrap(),
        ),
        ..Default::default()
    };
    catalog
        .set_table_statistics(
            table,
            TableStatistics {
                row_count: Some(65536),
                size_bytes: None,
                constraints,
                column_statistics: names
                    .into_iter()
                    .zip(ndvs)
                    .map(|(name, ndv)| {
                        (
                            name.to_owned(),
                            ColumnStatistics {
                                frequency: Some(if name == "c" { 32768 } else { 65536 }),
                                distinct: Some(ndv),
                                lower_bound: Some(ScalarValue::Int64(0)),
                                upper_bound: Some(ScalarValue::Int64(131072)),
                                distribution: (name == "c").then(|| skew.clone()),
                                sketches: None,
                            },
                        )
                    })
                    .collect(),
            },
        )
        .unwrap();
    (OptimizerContext::new(ctx, catalog), scan, columns)
}

fn eq(ctx: &mut QueryContext, column: Column, n: i64) -> Expr {
    let left = ExprData::ColumnRef(column).add(ctx);
    let right = ExprData::Literal(ScalarValue::Int64(n)).add(ctx);
    ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    }
    .add(ctx)
}

fn filter(ctx: &mut QueryContext, input: Operator, exprs: Vec<Expr>) -> Operator {
    let predicate = ExprData::Nary {
        op: NaryOp::And,
        exprs,
    }
    .add(ctx);
    OperatorData::Selection(Selection {
        execution: Execution::Logical,
        input,
        predicate,
    })
    .add(ctx)
}

#[test]
fn ranks_three_fresh_marginals_and_preserves_policy_across_caches() {
    let (mut opt, scan, columns) = fixture(false);
    let [a, b, c] = columns.map(|column| eq(&mut opt.query, column, 1));
    let selection = filter(&mut opt.query, scan, vec![a, b, c]);
    let original = opt
        .analyses
        .get::<CardinalityEstimationV1>(&opt.query, selection)
        .unwrap();
    opt.analyses
        .set_base_filter_policy(BaseFilterPolicy::ExponentialBackoff);
    for terms in [vec![a, b, c], vec![c, b, a], vec![b, a, c, c]] {
        let op = filter(&mut opt.query, scan, terms);
        let profile = opt
            .analyses
            .get::<CardinalityEstimationV1>(&opt.query, op)
            .unwrap();
        // 65536 / (256 * sqrt(64) * fourth_root(16))
        assert_eq!(profile.rows.value, 16.0);
        for column in columns {
            assert_eq!(profile.columns[&column].frequency.value, 16.0);
            assert_eq!(
                profile.columns[&column].lower_bound,
                Some(ScalarValue::Int64(1))
            );
        }
    }
    let mut fork = opt.analyses.fork();
    fork.set_base_filter_policy(BaseFilterPolicy::Independence);
    assert_eq!(
        fork.get::<CardinalityEstimationV1>(&opt.query, selection)
            .unwrap(),
        original
    );
    assert_ne!(original.rows.value, 16.0);
    assert_eq!(
        opt.analyses
            .get::<CardinalityEstimationV1>(&opt.query, selection)
            .unwrap()
            .rows
            .value,
        16.0
    );
    let planned = opt.into_planned_query();
    assert_eq!(
        planned
            .analyze()
            .get::<CardinalityEstimationV1>(&planned.query, selection)
            .unwrap()
            .rows
            .value,
        16.0
    );
}

#[test]
fn default_keeps_residual_order_but_backoff_reads_fresh_distributions() {
    let (mut opt, scan, [_, b, c]) = fixture(false);
    let x = eq(&mut opt.query, b, 1);
    let skewed = eq(&mut opt.query, c, 3);
    let mut backoff = opt.analyses.fork();
    backoff.set_base_filter_policy(BaseFilterPolicy::ExponentialBackoff);
    let mut original = Vec::new();
    for terms in [vec![x, skewed], vec![skewed, x]] {
        let op = filter(&mut opt.query, scan, terms);
        original.push(
            opt.analyses
                .get::<CardinalityEstimationV1>(&opt.query, op)
                .unwrap()
                .rows
                .value,
        );
        let result = backoff
            .get::<CardinalityEstimationV1>(&opt.query, op)
            .unwrap();
        assert_eq!(result.rows.value, 512.0);
    }
    assert_eq!(original, [64.0, 256.0]);
}

#[test]
fn null_checks_contradictions_and_identity_do_not_create_extra_groups() {
    let (mut opt, scan, [a, b, c]) = fixture(false);
    opt.analyses
        .set_base_filter_policy(BaseFilterPolicy::ExponentialBackoff);
    let x = eq(&mut opt.query, a, 1);
    let y = eq(&mut opt.query, c, 1);
    let z = eq(&mut opt.query, c, 2);
    let mut check = |column, op| {
        let expr = ExprData::ColumnRef(column).add(&mut opt.query);
        ExprData::Unary { op, expr }.add(&mut opt.query)
    };
    let not_null = check(c, UnaryOp::IsNotNull);
    let null = check(c, UnaryOp::IsNull);
    let identity = check(b, UnaryOp::IsNotNull);
    for (terms, expected) in [
        (vec![x, identity], 256.0),
        (vec![x, y, identity], 64.0),
        (vec![not_null, x, y], 64.0),
        (vec![null, x, y], 0.0),
        (vec![null, x, not_null], 0.0),
        (vec![not_null, null, x], 0.0),
        (vec![x, y, z], 0.0),
    ] {
        let op = filter(&mut opt.query, scan, terms);
        let output = opt
            .analyses
            .get::<CardinalityEstimationV1>(&opt.query, op)
            .unwrap();
        assert_eq!(output.rows.value, expected);
        assert!(
            output
                .columns
                .values()
                .all(|p| p.distinct.value <= p.frequency.value && p.frequency.value <= expected)
        );
    }
}

#[test]
fn fractional_marginal_rejects_null_without_charging_not_null_again() {
    let (mut opt, scan, [a, b, _]) = with_ndvs(false, [13, 3, 8]);
    opt.analyses
        .set_base_filter_policy(BaseFilterPolicy::ExponentialBackoff);
    let ctx = &mut opt.query;
    let left = ExprData::ColumnRef(a).add(ctx);
    let right = ExprData::Literal(ScalarValue::Int64(1)).add(ctx);
    let lt = ExprData::Binary {
        op: BinaryOp::Lt,
        left,
        right,
    }
    .add(ctx);
    let x = eq(ctx, b, 1);
    for (op, expected) in [
        (UnaryOp::IsNull, 0.0),
        (UnaryOp::IsNotNull, 0.5 * (1.0_f64 / 3.0).sqrt()),
    ] {
        let check = ExprData::Unary { op, expr: left }.add(ctx);
        for terms in [vec![check, lt, x], vec![x, lt, check]] {
            let sel = filter(ctx, scan, terms);
            let v = opt
                .analyses
                .get::<CardinalityEstimationV1>(ctx, sel)
                .unwrap();
            assert_eq!(v.rows.value, expected);
        }
    }
}

#[test]
fn thinning_cannot_round_non_null_counts_above_output_rows() {
    let (mut opt, scan, [a, b, _]) = with_ndvs(false, [13, 3, 8]);
    opt.analyses
        .set_base_filter_policy(BaseFilterPolicy::ExponentialBackoff);
    let ctx = &mut opt.query;
    let terms = [a, b].map(|column| eq(ctx, column, 1));
    let sel = filter(ctx, scan, terms.to_vec());
    let v = opt
        .analyses
        .get::<CardinalityEstimationV1>(ctx, sel)
        .unwrap();
    assert!(
        v.columns
            .values()
            .all(|p| p.distinct.value <= p.frequency.value && p.frequency.value <= v.rows.value)
    );
}

#[test]
fn unique_keys_mixed_terms_or_and_stacked_filters_keep_ordered_estimates() {
    for unique in [false, true] {
        let (mut opt, scan, [a, b, c]) = fixture(unique);
        let ctx = &mut opt.query;
        let x = eq(ctx, a, 1);
        let y = eq(ctx, b, 1);
        let z = eq(ctx, c, 1);
        let either = ExprData::Nary {
            op: NaryOp::Or,
            exprs: vec![x, y],
        }
        .add(ctx);
        let left = ExprData::ColumnRef(a).add(ctx);
        let right = ExprData::ColumnRef(b).add(ctx);
        let linked = ExprData::Binary {
            op: BinaryOp::Eq,
            left,
            right,
        }
        .add(ctx);
        let first = filter(ctx, scan, vec![x]);
        let other = ColumnData::new("a", DataType::Int64).add(ctx);
        let inner = ctx.add_scan(TableRef::bare("t"), vec![other]);
        let on = ExprData::Literal(ScalarValue::Boolean(true)).add(ctx);
        let join = OperatorData::Join(Join {
            execution: Execution::Logical,
            join_type: JoinType::Inner,
            on,
            outer: scan,
            inner,
        })
        .add(ctx);
        let mut ops = vec![
            filter(ctx, scan, vec![either]),
            filter(ctx, scan, vec![either, z]),
            filter(ctx, scan, vec![linked, x, y]),
            filter(ctx, first, vec![y, z]),
            filter(ctx, join, vec![x, y]),
        ];
        if unique {
            ops.push(filter(ctx, scan, vec![x, y]));
        }
        let mut backoff = opt.analyses.fork();
        backoff.set_base_filter_policy(BaseFilterPolicy::ExponentialBackoff);
        for op in ops {
            assert_eq!(
                opt.analyses
                    .get::<CardinalityEstimationV1>(ctx, op)
                    .unwrap(),
                backoff.get::<CardinalityEstimationV1>(ctx, op).unwrap()
            );
        }
    }
}
