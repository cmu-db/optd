//! Replay catalog statistics against independently counted fixture rows.
use arrow_schema::{DataType, Field, Schema};
use optd_core::{
    AnalysisContext, BinaryOp, CardinalityEstimationV1, Catalog, Column, ColumnData,
    ColumnDistributionStatistics, ColumnStatistics, ConstScan, Execution, Expr, ExprData,
    Histogram, HistogramBucket, Join, JoinType, MemoryCatalog, MostCommonValue, MostCommonValues,
    NaryOp, NullCountStatistics, Operator, OperatorData, QueryContext, ScalarValue, Scan,
    Selection, StatisticsCompleteness, StatisticsProvenance, TableRef, TableStatistics,
};
use std::{collections::BTreeMap, sync::Arc};

fn distribution(first_bucket: usize) -> ColumnDistributionStatistics {
    let provenance = StatisticsProvenance::Synthetic;
    ColumnDistributionStatistics {
        null_count: Some(NullCountStatistics {
            count: 100,
            completeness: StatisticsCompleteness::Complete,
            provenance: provenance.clone(),
        }),
        most_common_values: Some(
            MostCommonValues::try_new(
                vec![
                    MostCommonValue {
                        value: ScalarValue::Int64(7),
                        frequency: 500,
                    },
                    MostCommonValue {
                        value: ScalarValue::Int64(9),
                        frequency: 1,
                    },
                ],
                StatisticsCompleteness::Partial,
                provenance.clone(),
            )
            .unwrap(),
        ),
        histogram: Some(
            Histogram::try_new(
                vec![
                    HistogramBucket {
                        lower_bound: ScalarValue::Int64(0),
                        upper_bound: ScalarValue::Int64(4),
                        frequency: first_bucket,
                    },
                    HistogramBucket {
                        lower_bound: ScalarValue::Int64(5),
                        upper_bound: ScalarValue::Int64(10),
                        frequency: 199,
                    },
                ],
                StatisticsCompleteness::Partial,
                provenance,
            )
            .unwrap(),
        ),
    }
}

struct Fixture {
    analyses: AnalysisContext,
    query: QueryContext,
    scan: Operator,
    column: Column,
}

impl Fixture {
    fn new(frequency: Option<usize>, distribution: Option<ColumnDistributionStatistics>) -> Self {
        let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
        let table = TableRef::bare("t");
        catalog
            .create_table(
                table.clone(),
                Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)])),
                None,
            )
            .unwrap();
        catalog
            .set_table_statistics(
                table.clone(),
                TableStatistics {
                    row_count: Some(1000),
                    size_bytes: None,
                    column_statistics: BTreeMap::from([(
                        "x".into(),
                        ColumnStatistics {
                            lower_bound: None,
                            upper_bound: None,
                            frequency,
                            distinct: Some(11),
                            distribution,
                            sketches: None,
                        },
                    )]),
                    constraints: Default::default(),
                },
            )
            .unwrap();
        let mut query = QueryContext::new();
        let column = ColumnData::new("x", DataType::Int64).add(&mut query);
        let scan = OperatorData::Scan(Scan {
            execution: Execution::Logical,
            table,
            columns: vec![column],
        })
        .add(&mut query);
        Self {
            analyses: AnalysisContext::new(catalog),
            query,
            scan,
            column,
        }
    }

    fn binary(&mut self, op: BinaryOp, literal: ScalarValue, flipped: bool) -> Expr {
        let column = ExprData::ColumnRef(self.column).add(&mut self.query);
        let literal = ExprData::Literal(literal).add(&mut self.query);
        let (left, right) = if flipped {
            (literal, column)
        } else {
            (column, literal)
        };
        ExprData::Binary { op, left, right }.add(&mut self.query)
    }

    fn compare(&mut self, op: BinaryOp, value: i64) -> Expr {
        self.binary(op, ScalarValue::Int64(value), false)
    }

    fn and(&mut self, exprs: Vec<Expr>) -> Expr {
        ExprData::Nary {
            op: NaryOp::And,
            exprs,
        }
        .add(&mut self.query)
    }

    fn filter(&mut self, input: Operator, predicate: Expr) -> Operator {
        OperatorData::Selection(Selection {
            execution: Execution::Logical,
            input,
            predicate,
        })
        .add(&mut self.query)
    }

    fn estimate(&mut self, op: Operator) -> f64 {
        self.analyses
            .get::<CardinalityEstimationV1>(&self.query, op)
            .unwrap()
            .rows
            .value
    }

    fn estimate_filter(&mut self, predicate: Expr) -> f64 {
        let root = self.filter(self.scan, predicate);
        self.estimate(root)
    }
}

fn assert_rows(estimated: f64, expected: f64) {
    assert!(
        (estimated - expected).abs() < 1e-9,
        "{estimated} != {expected}"
    );
}

#[test]
fn replay_catalog_distributions_and_baseline_against_rows() {
    let mut rows = vec![None; 100];
    for (value, count) in [
        (0, 40),
        (1, 40),
        (2, 40),
        (3, 40),
        (4, 40),
        (5, 50),
        (6, 50),
        (7, 500),
        (8, 50),
        (9, 1),
        (10, 49),
    ] {
        rows.extend(std::iter::repeat_n(Some(value), count));
    }
    assert_eq!(rows.len(), 1_000);
    type Condition = (BinaryOp, i64);
    let cases: &[(&str, &[Condition], usize, f64)] = &[
        ("common equality", &[(BinaryOp::Eq, 7)], 500, 900.0 / 11.0),
        ("rare equality", &[(BinaryOp::Eq, 9)], 1, 900.0 / 11.0),
        (
            "not equal",
            &[(BinaryOp::NotEq, 7)],
            400,
            900.0 - 900.0 / 11.0,
        ),
        ("strict", &[(BinaryOp::Lt, 5)], 200, 297.0),
        ("inclusive", &[(BinaryOp::LtEq, 4)], 200, 297.0),
        (
            "bounded",
            &[(BinaryOp::GtEq, 0), (BinaryOp::LtEq, 3)],
            160,
            98.01,
        ),
        ("broad", &[(BinaryOp::LtEq, 10)], 900, 297.0),
    ];
    for (label, conditions, expected, baseline) in cases {
        let actual = rows
            .iter()
            .filter(|row| {
                row.is_some_and(|value| {
                    conditions.iter().all(|&(op, rhs)| match op {
                        BinaryOp::Eq => value == rhs,
                        BinaryOp::NotEq => value != rhs,
                        BinaryOp::Lt => value < rhs,
                        BinaryOp::LtEq => value <= rhs,
                        BinaryOp::GtEq => value >= rhs,
                        _ => unreachable!(),
                    })
                })
            })
            .count();
        assert_eq!(actual, *expected);
        let estimate = |distribution| {
            let mut fixture = Fixture::new(Some(900), distribution);
            let predicates: Vec<_> = conditions
                .iter()
                .map(|&(op, value)| fixture.compare(op, value))
                .collect();
            let predicate = if let [predicate] = predicates.as_slice() {
                *predicate
            } else {
                fixture.and(predicates)
            };
            fixture.estimate_filter(predicate)
        };
        let with_distribution = estimate(Some(distribution(200)));
        let without_distribution = estimate(None);
        println!(
            "{label}\tactual={actual}\testimate={with_distribution:.3}\tbaseline={without_distribution:.3}\terror={:.3}\tbaseline_error={:.3}",
            with_distribution - actual as f64,
            without_distribution - actual as f64
        );
        assert_rows(with_distribution, actual as f64);
        assert_rows(without_distribution, *baseline);
    }
}

#[test]
fn known_null_count_supplies_missing_non_null_frequency() {
    let mut fixture = Fixture::new(None, Some(distribution(200)));
    let not_equal = fixture.compare(BinaryOp::NotEq, 7);
    let range = fixture.compare(BinaryOp::LtEq, 10);
    assert_rows(fixture.estimate_filter(not_equal), 400.0);
    assert_rows(fixture.estimate_filter(range), 900.0);
}

#[test]
fn partial_coverage_keeps_unknown_mass_and_inconsistent_totals_fall_back() {
    let mut partial = Fixture::new(Some(900), Some(distribution(100)));
    let predicate = partial.compare(BinaryOp::Lt, 5);
    assert_rows(partial.estimate_filter(predicate), 100.0 + 100.0 * 0.33);
    let mut inconsistent = Fixture::new(Some(900), Some(distribution(201)));
    let predicate = inconsistent.compare(BinaryOp::Lt, 5);
    assert_rows(inconsistent.estimate_filter(predicate), 297.0);

    let mut conflicting_nulls = Fixture::new(Some(800), Some(distribution(200)));
    let predicate = conflicting_nulls.compare(BinaryOp::Eq, 7);
    assert_rows(conflicting_nulls.estimate_filter(predicate), 800.0 / 11.0);
}

#[test]
fn unsupported_literal_conversion_uses_the_baseline() {
    let mut fixture = Fixture::new(Some(900), Some(distribution(200)));
    let equality = fixture.binary(BinaryOp::Eq, ScalarValue::Float64(7.0), false);
    let range = fixture.binary(BinaryOp::Lt, ScalarValue::Float64(5.0), false);
    assert_rows(fixture.estimate_filter(equality), 900.0 / 11.0);
    assert_rows(fixture.estimate_filter(range), 297.0);
}

#[test]
fn repeated_reversed_and_contradictory_bounds() {
    let mut fixture = Fixture::new(Some(900), Some(distribution(200)));
    let lower = fixture.binary(BinaryOp::LtEq, ScalarValue::Int32(0), true);
    let upper = fixture.compare(BinaryOp::Lt, 4);
    let repeated = fixture.and(vec![lower, upper, upper]);
    assert_rows(fixture.estimate_filter(repeated), 160.0);
    let strict = fixture.compare(BinaryOp::Gt, 4);
    let inclusive = fixture.compare(BinaryOp::LtEq, 4);
    let contradiction = fixture.and(vec![strict, inclusive]);
    assert_rows(fixture.estimate_filter(contradiction), 0.0);
    let null = fixture.binary(BinaryOp::Eq, ScalarValue::Null(DataType::Int64), false);
    assert_rows(fixture.estimate_filter(null), 0.0);
}

#[test]
fn later_filters_and_joins_do_not_use_base_population() {
    let mut fixture = Fixture::new(Some(900), Some(distribution(200)));
    let first = fixture.compare(BinaryOp::Lt, 5);
    let second = fixture.compare(BinaryOp::GtEq, 0);
    let selection = fixture.filter(fixture.scan, first);
    let stacked = fixture.filter(selection, second);
    assert_rows(fixture.estimate(selection), 200.0);
    assert_rows(fixture.estimate(stacked), 66.0);

    // Doubling the population does not turn base MCV frequencies into joined counts.
    let other = OperatorData::ConstScan(ConstScan {
        execution: Execution::Logical,
        columns: vec![],
        rows: vec![vec![], vec![]],
    })
    .add(&mut fixture.query);
    let on = ExprData::Literal(ScalarValue::Boolean(true)).add(&mut fixture.query);
    let join = OperatorData::Join(Join {
        execution: Execution::Logical,
        join_type: JoinType::Inner,
        on,
        outer: fixture.scan,
        inner: other,
    })
    .add(&mut fixture.query);
    let eq = fixture.compare(BinaryOp::Eq, 7);
    let selection = fixture.filter(join, eq);
    assert_rows(fixture.estimate(selection), 1800.0 / 11.0);
}

#[cfg(feature = "serde")]
#[test]
fn column_profiles_round_trip_and_read_the_old_shape() {
    use optd_core::ColumnProfile;

    let mut fixture = Fixture::new(Some(900), Some(distribution(200)));
    let scan = fixture
        .analyses
        .get::<CardinalityEstimationV1>(&fixture.query, fixture.scan)
        .unwrap();
    let profile = &scan.columns[&fixture.column];
    assert_eq!(profile.lower_bound, None);
    assert_eq!(profile.upper_bound, None);
    let mut json = serde_json::to_value(profile).unwrap();
    let decoded: ColumnProfile = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded.distribution, profile.distribution);

    json.as_object_mut().unwrap().remove("distribution");
    let old_profile: ColumnProfile = serde_json::from_value(json.clone()).unwrap();
    assert!(old_profile.distribution.is_none());
    assert_eq!(serde_json::to_value(old_profile).unwrap(), json);
}
