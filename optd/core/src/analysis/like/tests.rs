use super::*;
use crate::{
    ColumnData, ColumnDistributionStatistics, Estimate, MostCommonValue, MostCommonValues,
    StatisticsCompleteness, StatisticsProvenance,
};
use std::sync::Arc;

fn like(ctx: &mut QueryContext, column: Column, text: &str, negated: bool) -> Expr {
    let expr = ExprData::ColumnRef(column).add(ctx);
    let pattern = ExprData::Literal(ScalarValue::Utf8(text.into())).add(ctx);
    ExprData::Like {
        negated,
        expr,
        pattern,
        case_insensitive: false,
    }
    .add(ctx)
}

fn input(column: Column, non_null: f64) -> CardinalityProfile {
    let mut base = CardinalityProfile::unknown_for_columns(100., [column]);
    let stats = base.columns.get_mut(&column).unwrap();
    stats.frequency = Estimate::exact(non_null);
    stats.distinct = Estimate::exact(5.);
    let entries = [("ab", 40), ("ax", 20), ("cb", 10)]
        .into_iter()
        .map(|(value, frequency)| MostCommonValue {
            value: ScalarValue::Utf8(value.into()),
            frequency,
        })
        .collect();
    stats.distribution = Some(Arc::new(ColumnDistributionStatistics {
        most_common_values: Some(
            MostCommonValues::try_new(
                entries,
                StatisticsCompleteness::Partial,
                StatisticsProvenance::Synthetic,
            )
            .unwrap(),
        ),
        ..Default::default()
    }));
    base
}

fn estimate(ctx: &QueryContext, base: CardinalityProfile, predicate: Expr) -> CardinalityProfile {
    super::super::apply_conjuncts(
        base,
        LogicalFacts::default(),
        &super::super::conjuncts(predicate, ctx),
        ctx,
        &Default::default(),
    )
}

#[test]
fn overlapping_alternatives_and_exclusion_charge_each_value_once() {
    let mut ctx = QueryContext::new();
    let column = ColumnData::new("s", DataType::Utf8).add(&mut ctx);
    let prefix = like(&mut ctx, column, "a%", false);
    let suffix = like(&mut ctx, column, "%b", false);
    let either = ExprData::Nary {
        op: NaryOp::Or,
        exprs: vec![prefix, suffix, prefix],
    }
    .add(&mut ctx);
    let exclude = like(&mut ctx, column, "ax", true);
    for exprs in [vec![either, exclude], vec![exclude, either, exclude]] {
        let predicate = ExprData::Nary {
            op: NaryOp::And,
            exprs,
        }
        .add(&mut ctx);
        let out = estimate(&ctx, input(column, 70.), predicate);
        assert_eq!(out.rows.value, 50.);
        assert_eq!(out.columns[&column].frequency.value, 50.);
        assert!(out.columns[&column].distribution.is_none());
    }
    let not = ExprData::Unary {
        op: UnaryOp::Not,
        expr: either,
    }
    .add(&mut ctx);
    assert_eq!(estimate(&ctx, input(column, 70.), not).rows.value, 0.);
}

#[test]
fn residual_counts_only_untracked_non_null_rows() {
    let mut ctx = QueryContext::new();
    let column = ColumnData::new("s", DataType::Utf8).add(&mut ctx);
    for (pattern, expected) in [
        ("a%", 61.),
        ("ab%", 40.5),
        ("ab", 40.),
        ("unseen", 5.),
        ("%", 80.),
    ] {
        for negated in [false, true] {
            let predicate = like(&mut ctx, column, pattern, negated);
            let out = estimate(&ctx, input(column, 80.), predicate);
            let expected = if negated { 80. - expected } else { expected };
            assert!((out.rows.value - expected).abs() < 1e-9, "{pattern}");
        }
    }
    let yes = like(&mut ctx, column, "a%", false);
    let no = like(&mut ctx, column, "a%", true);
    for (op, expected) in [(NaryOp::And, 0.), (NaryOp::Or, 80.)] {
        let expr = ExprData::Nary {
            op,
            exprs: vec![yes, no],
        }
        .add(&mut ctx);
        assert_eq!(
            estimate(&ctx, input(column, 80.), expr).rows.value,
            expected
        );
    }
}

#[test]
fn residual_overlap_is_bounded_and_negation_is_its_dual() {
    let mut ctx = QueryContext::new();
    let column = ColumnData::new("s", DataType::Utf8).add(&mut ctx);
    let prefix = like(&mut ctx, column, "a%", false);
    let suffix = like(&mut ctx, column, "%b", false);
    for (op, expected) in [(NaryOp::And, 40.5), (NaryOp::Or, 71.5)] {
        let expr = ExprData::Nary {
            op,
            exprs: vec![prefix, suffix, prefix],
        }
        .add(&mut ctx);
        let inverse = ExprData::Unary {
            op: UnaryOp::Not,
            expr,
        }
        .add(&mut ctx);
        let rows = estimate(&ctx, input(column, 80.), expr).rows.value;
        let negated = estimate(&ctx, input(column, 80.), inverse).rows.value;
        assert!((rows - expected).abs() < 1e-9);
        assert!((rows + negated - 80.).abs() < 1e-9);
    }
}

#[test]
fn filters_use_each_columns_original_distribution_and_skip_repeated_facts() {
    let mut ctx = QueryContext::new();
    let x = ColumnData::new("x", DataType::Utf8).add(&mut ctx);
    let y = ColumnData::new("y", DataType::Utf8).add(&mut ctx);
    let mut base = input(x, 70.);
    base.columns.extend(input(y, 70.).columns);
    let a = like(&mut ctx, x, "a%", false);
    let b = like(&mut ctx, y, "ax", false);
    let both = ExprData::Nary {
        op: NaryOp::And,
        exprs: vec![a, b],
    }
    .add(&mut ctx);
    let out = estimate(&ctx, base, both);
    assert_eq!(out.rows.value, 12.);
    let mut facts = LogicalFacts::default();
    facts.apply_predicate(both, &ctx);
    let repeated = super::super::apply_conjuncts(
        out,
        facts,
        &super::super::conjuncts(both, &ctx),
        &ctx,
        &Default::default(),
    );
    assert_eq!(repeated.rows.value, 12.);
}

#[test]
fn unrelated_skewed_equality_keeps_its_mcv_in_both_orders() {
    let mut ctx = QueryContext::new();
    let x = ColumnData::new("x", DataType::Utf8).add(&mut ctx);
    let y = ColumnData::new("y", DataType::Utf8).add(&mut ctx);
    let mut base = input(x, 70.);
    base.columns.extend(input(y, 70.).columns);
    let pattern = like(&mut ctx, x, "a%", false);
    let left = ExprData::ColumnRef(y).add(&mut ctx);
    let right = ExprData::Literal(ScalarValue::Utf8("ab".into())).add(&mut ctx);
    let equality = ExprData::Binary {
        op: crate::BinaryOp::Eq,
        left,
        right,
    }
    .add(&mut ctx);
    for exprs in [vec![pattern, equality], vec![equality, pattern]] {
        let expr = ExprData::Nary {
            op: NaryOp::And,
            exprs,
        }
        .add(&mut ctx);
        // 60% prefix matches and 40% equality matches, not uniform 70% / 5.
        assert_eq!(estimate(&ctx, base.clone(), expr).rows.value, 24.);
    }
}

fn binary(ctx: &mut QueryContext, op: NaryOp, a: Expr, b: Expr) -> Expr {
    ExprData::Nary {
        op,
        exprs: vec![a, b],
    }
    .add(ctx)
}

#[test]
fn binary_shaped_or_is_independent_of_grouping_and_order() {
    let mut ctx = QueryContext::new();
    let x = ColumnData::new("x", DataType::Utf8).add(&mut ctx);
    let a = like(&mut ctx, x, "a%", false);
    let b = like(&mut ctx, x, "b%", false);
    let not_a = like(&mut ctx, x, "a%", true);
    let either = binary(&mut ctx, NaryOp::Or, a, b);
    let pair_rows = estimate(&ctx, input(x, 80.), either).rows.value;
    for (last, expected) in [(not_a, 80.), (a, pair_rows)] {
        for [u, v, w] in [
            [a, b, last],
            [a, last, b],
            [b, a, last],
            [b, last, a],
            [last, a, b],
            [last, b, a],
        ] {
            let uv = binary(&mut ctx, NaryOp::Or, u, v);
            let vw = binary(&mut ctx, NaryOp::Or, v, w);
            let left = binary(&mut ctx, NaryOp::Or, uv, w);
            let right = binary(&mut ctx, NaryOp::Or, u, vw);
            for expr in [left, right] {
                assert_eq!(estimate(&ctx, input(x, 80.), expr).rows.value, expected);
            }
        }
    }
}

#[test]
fn de_morgan_flattens_nested_intersections_before_estimating_overlap() {
    let mut ctx = QueryContext::new();
    let x = ColumnData::new("x", DataType::Utf8).add(&mut ctx);
    let [a, b, c] = ["a%", "b%", "c%"].map(|p| like(&mut ctx, x, p, true));
    let ab = binary(&mut ctx, NaryOp::Or, a, b);
    let abc = binary(&mut ctx, NaryOp::Or, ab, c);
    let expr = ExprData::Unary {
        op: UnaryOp::Not,
        expr: abc,
    }
    .add(&mut ctx);
    // Ten untracked rows, each leaf prior 0.1: the intersection midpoint is 0.05.
    assert_eq!(estimate(&ctx, input(x, 80.), expr).rows.value, 0.5);
}

#[test]
fn evaluate_patterns_on_the_equality_literal_in_either_order() {
    let mut ctx = QueryContext::new();
    let x = ColumnData::new("x", DataType::Utf8).add(&mut ctx);
    let col = ExprData::ColumnRef(x).add(&mut ctx);
    let value = ExprData::Literal(ScalarValue::Utf8("ab".into())).add(&mut ctx);
    for (left, right) in [(col, value), (value, col)] {
        let eq = ExprData::Binary {
            op: crate::BinaryOp::Eq,
            left,
            right,
        }
        .add(&mut ctx);
        for (pattern, negated, expected) in [
            ("%", false, 40.),
            ("ab", false, 40.),
            ("ab", true, 0.),
            ("a_", false, 40.),
            ("x%", true, 40.),
        ] {
            let term = like(&mut ctx, x, pattern, negated);
            for (u, v) in [(eq, term), (term, eq)] {
                let expr = binary(&mut ctx, NaryOp::And, u, v);
                assert_eq!(estimate(&ctx, input(x, 80.), expr).rows.value, expected);
            }
        }
    }
}

#[test]
fn comparisons_and_like_reject_null_only_once() {
    let mut ctx = QueryContext::new();
    let x = ColumnData::new("x", DataType::Utf8).add(&mut ctx);
    let left = ExprData::ColumnRef(x).add(&mut ctx);
    let right = ExprData::Literal(ScalarValue::Utf8("ab".into())).add(&mut ctx);
    let pattern = like(&mut ctx, x, "%", false);
    for op in [
        crate::BinaryOp::NotEq,
        crate::BinaryOp::Lt,
        crate::BinaryOp::GtEq,
    ] {
        let cmp = ExprData::Binary { op, left, right }.add(&mut ctx);
        let expected = estimate(&ctx, input(x, 80.), cmp).rows.value;
        let expr = binary(&mut ctx, NaryOp::And, pattern, cmp);
        assert_eq!(estimate(&ctx, input(x, 80.), expr).rows.value, expected);
    }
}

#[test]
fn excessive_terms_or_pattern_bytes_leave_all_conjuncts_uncharged() {
    let mut ctx = QueryContext::new();
    let x = ColumnData::new("x", DataType::Utf8).add(&mut ctx);
    let term = like(&mut ctx, x, "a%", false);
    let many = ExprData::Nary {
        op: NaryOp::Or,
        exprs: vec![term; 256],
    }
    .add(&mut ctx);
    let long = like(&mut ctx, x, &"_".repeat(20_000), false);
    for other in [many, long] {
        let (filters, charged) = prepare(
            &input(x, 80.),
            &LogicalFacts::default(),
            &[term, other],
            &ctx,
            &Default::default(),
        );
        assert!(filters.is_empty() && charged.is_empty());
    }
}

#[test]
fn expensive_matching_falls_back_for_the_whole_group() {
    let mut ctx = QueryContext::new();
    let x = ColumnData::new("x", DataType::Utf8).add(&mut ctx);
    let mut base = input(x, 80.);
    let stats = base.columns.get_mut(&x).unwrap();
    let dist = Arc::make_mut(stats.distribution.as_mut().unwrap());
    dist.most_common_values = Some(
        MostCommonValues::try_new(
            vec![MostCommonValue {
                value: ScalarValue::Utf8("a".repeat(4096)),
                frequency: 70,
            }],
            StatisticsCompleteness::Partial,
            StatisticsProvenance::Synthetic,
        )
        .unwrap(),
    );
    let costly = like(&mut ctx, x, &format!("%{}b", "a".repeat(2048)), false);
    let cheap = like(&mut ctx, x, "a%", false);
    let both = binary(&mut ctx, NaryOp::And, cheap, costly);
    assert_eq!(estimate(&ctx, base, both).rows.value, 1.);
}

#[test]
fn explicit_null_checks_do_not_charge_null_mass_again() {
    let mut ctx = QueryContext::new();
    let column = ColumnData::new("s", DataType::Utf8).add(&mut ctx);
    let expr = ExprData::ColumnRef(column).add(&mut ctx);
    let pattern = like(&mut ctx, column, "a%", false);
    for (op, expected) in [(UnaryOp::IsNull, 0.), (UnaryOp::IsNotNull, 60.)] {
        let check = ExprData::Unary { op, expr }.add(&mut ctx);
        let predicate = ExprData::Nary {
            op: NaryOp::And,
            exprs: vec![check, pattern],
        }
        .add(&mut ctx);
        assert_eq!(
            estimate(&ctx, input(column, 70.), predicate).rows.value,
            expected
        );
    }
}

#[test]
fn no_distribution_and_null_patterns() {
    let mut ctx = QueryContext::new();
    let column = ColumnData::new("s", DataType::Utf8).add(&mut ctx);
    let mut base = input(column, 80.);
    base.columns.get_mut(&column).unwrap().distribution = None;
    let not_like = like(&mut ctx, column, "a%", true);
    assert_eq!(estimate(&ctx, base.clone(), not_like).rows.value, 72.);
    let expr = ExprData::ColumnRef(column).add(&mut ctx);
    let pattern = ExprData::Literal(ScalarValue::Null(DataType::Utf8)).add(&mut ctx);
    let null = ExprData::Like {
        expr,
        pattern,
        case_insensitive: false,
        negated: true,
    }
    .add(&mut ctx);
    let not_null_pattern = ExprData::Unary {
        op: UnaryOp::Not,
        expr: null,
    }
    .add(&mut ctx);
    assert_eq!(
        estimate(&ctx, base.clone(), not_null_pattern).rows.value,
        0.
    );
    base.columns.get_mut(&column).unwrap().frequency = Estimate::exact(0.);
    assert_eq!(estimate(&ctx, base, not_like).rows.value, 0.);
}

#[test]
fn unsupported_forms_keep_the_old_fallback() {
    let mut ctx = QueryContext::new();
    let column = ColumnData::new("s", DataType::Utf8).add(&mut ctx);
    let other = ColumnData::new("t", DataType::Utf8).add(&mut ctx);
    let expr = ExprData::ColumnRef(column).add(&mut ctx);
    let pattern = ExprData::Literal(ScalarValue::Utf8("a%".into())).add(&mut ctx);
    let ilike = ExprData::Like {
        expr,
        pattern,
        case_insensitive: true,
        negated: false,
    }
    .add(&mut ctx);
    let dynamic = ExprData::Like {
        expr,
        pattern: expr,
        case_insensitive: false,
        negated: false,
    }
    .add(&mut ctx);
    let ambiguous = like(&mut ctx, column, r"a\x", false);
    for predicate in [ilike, dynamic, ambiguous] {
        assert_eq!(
            estimate(&ctx, input(column, 80.), predicate).rows.value,
            10.
        );
    }
    let a = like(&mut ctx, column, "a%", false);
    let b = like(&mut ctx, other, "b%", false);
    let mixed = ExprData::Nary {
        op: NaryOp::Or,
        exprs: vec![a, b],
    }
    .add(&mut ctx);
    assert!((estimate(&ctx, input(column, 80.), mixed).rows.value - 19.).abs() < 1e-9);
    assert_eq!(estimate(&ctx, input(column, 60.), a).rows.value, 10.);
}
