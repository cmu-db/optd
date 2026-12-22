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
        Self::typed(DataType::Int64, frequency, distribution)
    }

    fn typed(
        ty: DataType,
        frequency: Option<usize>,
        distribution: Option<ColumnDistributionStatistics>,
    ) -> Self {
        let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
        let table = TableRef::bare("t");
        catalog
            .create_table(
                table.clone(),
                Arc::new(Schema::new(vec![Field::new("x", ty.clone(), true)])),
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
        let column = ColumnData::new("x", ty).add(&mut query);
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
        let literal = ExprData::Literal(literal).add(&mut self.query);
        self.comparison(op, literal, flipped)
    }

    fn comparison(&mut self, op: BinaryOp, literal: Expr, flipped: bool) -> Expr {
        let column = ExprData::ColumnRef(self.column).add(&mut self.query);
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

fn date_distribution() -> ColumnDistributionStatistics {
    let provenance = StatisticsProvenance::Synthetic;
    ColumnDistributionStatistics {
        most_common_values: Some(
            MostCommonValues::try_new(
                vec![MostCommonValue {
                    value: ScalarValue::Date32(11016),
                    frequency: 500,
                }],
                StatisticsCompleteness::Partial,
                provenance.clone(),
            )
            .unwrap(),
        ),
        histogram: Some(
            Histogram::try_new(
                vec![HistogramBucket {
                    lower_bound: ScalarValue::Date32(11012),
                    upper_bound: ScalarValue::Date32(11022),
                    frequency: 400,
                }],
                StatisticsCompleteness::Partial,
                provenance,
            )
            .unwrap(),
        ),
        null_count: None,
    }
}

fn date_fixture() -> Fixture {
    Fixture::typed(DataType::Date32, Some(900), Some(date_distribution()))
}

#[test]
fn mixed_date_pattern_order() {
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    let table = TableRef::bare("mixed");
    let fields = vec![
        Field::new("d", DataType::Date32, true),
        Field::new("s", DataType::Utf8, true),
    ];
    catalog
        .create_table(table.clone(), Arc::new(Schema::new(fields)), None)
        .unwrap();
    let entries = [("ab", 400), ("ax", 200), ("cb", 200)]
        .into_iter()
        .map(|(value, frequency)| MostCommonValue {
            value: ScalarValue::Utf8(value.into()),
            frequency,
        })
        .collect();
    let text = ColumnDistributionStatistics {
        most_common_values: Some(
            MostCommonValues::try_new(
                entries,
                StatisticsCompleteness::Complete,
                StatisticsProvenance::Synthetic,
            )
            .unwrap(),
        ),
        ..Default::default()
    };
    let stats = |frequency, distinct, distribution| ColumnStatistics {
        lower_bound: None,
        upper_bound: None,
        frequency: Some(frequency),
        distinct: Some(distinct),
        distribution: Some(distribution),
        sketches: None,
    };
    catalog
        .set_table_statistics(
            table.clone(),
            TableStatistics {
                row_count: Some(1000),
                size_bytes: None,
                column_statistics: BTreeMap::from([
                    ("d".into(), stats(900, 11, date_distribution())),
                    ("s".into(), stats(800, 3, text)),
                ]),
                constraints: Default::default(),
            },
        )
        .unwrap();
    let mut query = QueryContext::new();
    let column = ColumnData::new("d", DataType::Date32).add(&mut query);
    let s = ColumnData::new("s", DataType::Utf8).add(&mut query);
    let scan = OperatorData::Scan(Scan {
        execution: Execution::Logical,
        table,
        columns: vec![column, s],
    })
    .add(&mut query);
    let mut f = Fixture {
        analyses: AnalysisContext::new(catalog),
        query,
        scan,
        column,
    };
    let iso = ExprData::Literal(ScalarValue::Utf8("2000-02-29".into())).add(&mut f.query);
    let cast = ExprData::Cast {
        expr: iso,
        ty: DataType::Date32,
    }
    .add(&mut f.query);
    let dates = [
        f.comparison(BinaryOp::Lt, cast, false),
        f.comparison(BinaryOp::Gt, cast, true),
        f.binary(BinaryOp::Lt, ScalarValue::Date32(11016), false),
    ];
    let expr = ExprData::ColumnRef(s).add(&mut f.query);
    let pattern = ExprData::Literal(ScalarValue::Utf8("a%".into())).add(&mut f.query);
    let value = ExprData::Literal(ScalarValue::Utf8("ab".into())).add(&mut f.query);
    let equality = ExprData::Binary {
        op: BinaryOp::Eq,
        left: expr,
        right: value,
    }
    .add(&mut f.query);
    for (negated, standalone, mixed, fixed) in [(false, 600., 96., 400.), (true, 200., 32., 0.)] {
        let like = ExprData::Like {
            negated,
            expr,
            pattern,
            case_insensitive: false,
        }
        .add(&mut f.query);
        assert_rows(f.estimate_filter(like), standalone);
        for date in dates {
            assert_rows(f.estimate_filter(date), 160.);
            for terms in [vec![date, like], vec![like, date]] {
                let predicate = f.and(terms);
                assert_rows(f.estimate_filter(predicate), mixed);
            }
        }
        for terms in [vec![equality, like], vec![like, equality]] {
            let predicate = f.and(terms);
            assert_rows(f.estimate_filter(predicate), fixed);
        }
    }
}

#[test]
fn date_cast_matches_typed_comparisons_and_intersected_bounds() {
    let mut f = date_fixture();
    let expr = ExprData::Literal(ScalarValue::Utf8("2000-02-29".into())).add(&mut f.query);
    let cast = ExprData::Cast {
        expr,
        ty: DataType::Date32,
    }
    .add(&mut f.query);
    for (op, direct, reversed) in [
        (BinaryOp::Eq, 500., 500.),
        (BinaryOp::NotEq, 400., 400.),
        (BinaryOp::Lt, 160., 240.),
        (BinaryOp::LtEq, 660., 740.),
        (BinaryOp::Gt, 240., 160.),
        (BinaryOp::GtEq, 740., 660.),
    ] {
        for (flipped, expected) in [(false, direct), (true, reversed)] {
            let typed = f.binary(op, ScalarValue::Date32(11016), flipped);
            let converted = f.comparison(op, cast, flipped);
            assert_rows(f.estimate_filter(typed), expected);
            assert_rows(f.estimate_filter(converted), expected);
        }
    }
    let lower = f.comparison(BinaryOp::LtEq, cast, true);
    let upper = f.binary(BinaryOp::Lt, ScalarValue::Date32(11018), false);
    let predicate = f.and(vec![lower, upper]);
    assert_rows(f.estimate_filter(predicate), 540.);
}

#[test]
fn unsupported_date_casts_keep_the_predicate_fallback() {
    let mut f = date_fixture();
    let null = f.binary(BinaryOp::Lt, ScalarValue::Null(DataType::Date32), false);
    assert_rows(f.estimate_filter(null), 0.);
    let column = ExprData::ColumnRef(f.column).add(&mut f.query);
    let iso = ExprData::Literal(ScalarValue::Utf8("2000-02-29".into())).add(&mut f.query);
    let null_text = ExprData::Literal(ScalarValue::Null(DataType::Utf8)).add(&mut f.query);
    for (expr, ty) in [
        (column, DataType::Date32),
        (iso, DataType::Date64),
        (null_text, DataType::Date32),
    ] {
        let cast = ExprData::Cast { expr, ty }.add(&mut f.query);
        let predicate = f.comparison(BinaryOp::Lt, cast, false);
        assert_rows(f.estimate_filter(predicate), 250.);
    }
    for text in [
        "1900-02-29",
        "2000-02-30",
        "2000-2-29",
        " 2000-02-29",
        "2000-02-29T00:00:00",
        "0000-01-01",
        "é000-01-01",
    ] {
        let expr = ExprData::Literal(ScalarValue::Utf8(text.into())).add(&mut f.query);
        let cast = ExprData::Cast {
            expr,
            ty: DataType::Date32,
        }
        .add(&mut f.query);
        let predicate = f.comparison(BinaryOp::Lt, cast, false);
        assert_rows(f.estimate_filter(predicate), 250.);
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

#[test]
fn residual_buckets_exclude_rare_mcv_slots() {
    let mut f = Fixture::new(Some(900), Some(distribution(200)));
    let eq = f.compare(BinaryOp::Eq, 9);
    let lt = f.compare(BinaryOp::Lt, 9);
    let le = f.compare(BinaryOp::LtEq, 9);
    let ge = f.compare(BinaryOp::GtEq, 9);
    let same = f.and(vec![ge, le]);
    let eq_rows = f.estimate_filter(eq);
    let lt_rows = f.estimate_filter(lt);
    let le_rows = f.estimate_filter(le);
    let same_rows = f.estimate_filter(same);
    println!("x = 9: {eq_rows}; x < 9: {lt_rows}; x <= 9: {le_rows}; [9,9]: {same_rows}");
    assert_rows(eq_rows, 1.0);
    assert_rows(lt_rows, 700.0 + 199.0 * 3.0 / 4.0);
    assert_rows(same_rows, eq_rows);
    assert_rows(le_rows - lt_rows, eq_rows);
}

#[test]
fn unrelated_conjunct_does_not_disable_bound_intersection() {
    let d = ColumnDistributionStatistics {
        null_count: Some(NullCountStatistics {
            count: 0,
            completeness: StatisticsCompleteness::Complete,
            provenance: StatisticsProvenance::Synthetic,
        }),
        histogram: Some(
            Histogram::try_new(
                vec![HistogramBucket {
                    lower_bound: ScalarValue::Int64(0),
                    upper_bound: ScalarValue::Int64(9),
                    frequency: 1000,
                }],
                StatisticsCompleteness::Complete,
                StatisticsProvenance::Synthetic,
            )
            .unwrap(),
        ),
        ..Default::default()
    };
    let mut f = Fixture::new(Some(1000), Some(d));
    let lower = f.compare(BinaryOp::GtEq, 2);
    let upper = f.compare(BinaryOp::LtEq, 7);
    let not_equal = f.compare(BinaryOp::NotEq, 10);
    let pair = f.and(vec![lower, upper]);
    let triple = f.and(vec![lower, upper, not_equal]);
    let reverse = f.and(vec![not_equal, upper, lower]);
    let pair_rows = f.estimate_filter(pair);
    let triple_rows = f.estimate_filter(triple);
    let reverse_rows = f.estimate_filter(reverse);
    println!(
        "pair: {pair_rows}; pair AND x <> 10: {triple_rows}; reversed pair AND x <> 10: {reverse_rows}"
    );
    assert_rows(
        pair_rows,
        (0..1000)
            .filter(|row| (2..=7).contains(&(row % 10)))
            .count() as f64,
    );
    assert_rows(triple_rows, reverse_rows);
    assert!(
        triple_rows > 500.0,
        "expected the 600-row range estimate before estimating the remaining clause, got {triple_rows}"
    );
}

#[test]
fn complete_mcv_only_has_no_unknown_range_mass() {
    let complete_mcv = ColumnDistributionStatistics {
        null_count: Some(NullCountStatistics {
            count: 100,
            completeness: StatisticsCompleteness::Complete,
            provenance: StatisticsProvenance::Synthetic,
        }),
        most_common_values: Some(
            MostCommonValues::try_new(
                vec![
                    MostCommonValue {
                        value: ScalarValue::Int64(7),
                        frequency: 899,
                    },
                    MostCommonValue {
                        value: ScalarValue::Int64(9),
                        frequency: 1,
                    },
                ],
                StatisticsCompleteness::Complete,
                StatisticsProvenance::Synthetic,
            )
            .unwrap(),
        ),
        histogram: None,
    };
    let mut f = Fixture::new(None, Some(complete_mcv));
    let lt = f.compare(BinaryOp::Lt, 8);
    let rows = f.estimate_filter(lt);
    println!("complete MCV-only x < 8: {rows}");
    assert_rows(rows, 899.0);

    let mut partial_mcv = distribution(200);
    partial_mcv.histogram = None;
    let mut f = Fixture::new(None, Some(partial_mcv));
    let lt = f.compare(BinaryOp::Lt, 8);
    assert_rows(f.estimate_filter(lt), 500.0 + 399.0 * 0.33);
}

#[test]
fn incomplete_null_count_cannot_be_residual_non_null_mass() {
    let mut d = distribution(200);
    d.null_count.as_mut().unwrap().completeness = StatisticsCompleteness::Partial;
    let mut f = Fixture::new(None, Some(d));
    let ne = f.compare(BinaryOp::NotEq, 7);
    let le = f.compare(BinaryOp::LtEq, 10);
    let ne = f.estimate_filter(ne);
    let le = f.estimate_filter(le);
    println!("100 known nulls, frequency absent: x <> 7: {ne}; x <= 10: {le}");
    assert!(
        ne <= 400.0 && le <= 900.0,
        "at least 100 known nulls must not enter ordinary comparisons"
    );
}

#[test]
fn no_row_count_ignores_distribution() {
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    let table = TableRef::bare("t");
    catalog
        .create_table(
            table.clone(),
            Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)])),
            None,
        )
        .unwrap();
    let evaluate = |d| {
        catalog
            .set_table_statistics(
                table.clone(),
                TableStatistics {
                    row_count: None,
                    size_bytes: None,
                    column_statistics: BTreeMap::from([(
                        "x".into(),
                        ColumnStatistics {
                            lower_bound: None,
                            upper_bound: None,
                            frequency: None,
                            distinct: Some(11),
                            distribution: d,
                            sketches: None,
                        },
                    )]),
                    constraints: Default::default(),
                },
            )
            .unwrap();
        let mut f = Fixture::new(None, None);
        f.analyses = AnalysisContext::new(catalog.clone());
        let eq = f.compare(BinaryOp::Eq, 7);
        f.estimate_filter(eq)
    };
    let observed = evaluate(Some(distribution(200)));
    let baseline = evaluate(None);
    println!("no row count: estimate={observed}, baseline={baseline}");
    assert_rows(observed, baseline);
}

#[test]
fn empty_mcv_preserves_spacesaving_fallback() {
    let eval = |distribution, with_bounds| {
        let mut fixture = Fixture::new(Some(900), distribution);
        let mut sketches = optd_core::ColumnSketches::new(1000)
            .space_saving(11)
            .unwrap();
        for (value, frequency) in [(7, 500), (9, 1), (0, 399)] {
            for _ in 0..frequency {
                sketches.observe(&ScalarValue::Int64(value));
            }
        }
        fixture
            .analyses
            .set_column_sketches(TableRef::bare("t"), "x", sketches)
            .unwrap();
        let eq = fixture.compare(BinaryOp::Eq, 7);
        let predicate = if with_bounds {
            let lower = fixture.compare(BinaryOp::GtEq, 0);
            let upper = fixture.compare(BinaryOp::LtEq, 10);
            fixture.and(vec![lower, upper, eq])
        } else {
            eq
        };
        fixture.estimate_filter(predicate)
    };
    let d = ColumnDistributionStatistics {
        most_common_values: Some(MostCommonValues::default()),
        ..Default::default()
    };
    let baseline = eval(None, false);
    let empty_mcv = eval(Some(d.clone()), false);
    println!("x = 7 with query-local SpaceSaving: absent MCV {baseline}; empty MCV {empty_mcv}");
    assert_rows(baseline, 500.0);
    assert_rows(empty_mcv, baseline);
    assert_rows(eval(Some(d), true), baseline);
}

#[test]
fn histogram_only_preserves_the_uniform_equality_fallback() {
    let mut d = distribution(200);
    d.most_common_values = None;
    let mut f = Fixture::new(Some(900), Some(d));
    let eq = f.compare(BinaryOp::Eq, 7);
    let lower = f.compare(BinaryOp::GtEq, 0);
    let upper = f.compare(BinaryOp::LtEq, 10);
    let predicate = f.and(vec![lower, upper, eq]);
    assert_rows(f.estimate_filter(eq), 900.0 / 11.0);
    assert_rows(f.estimate_filter(predicate), 900.0 / 11.0);
}

#[test]
fn mcv_equality_and_redundant_bounds_estimate_once_in_all_orders() {
    let mut f = Fixture::new(Some(900), Some(distribution(200)));
    for (literal, expected) in [(7, 500.0), (9, 1.0)] {
        let eq = f.compare(BinaryOp::Eq, literal);
        let lower = f.compare(BinaryOp::GtEq, 0);
        let upper = f.compare(BinaryOp::LtEq, 10);
        assert_rows(f.estimate_filter(eq), expected);
        for (permutation, order) in [
            [eq, lower, upper],
            [eq, upper, lower],
            [lower, eq, upper],
            [lower, upper, eq],
            [upper, eq, lower],
            [upper, lower, eq],
        ]
        .into_iter()
        .enumerate()
        {
            let predicate = f.and(order.to_vec());
            let observed = f.estimate_filter(predicate);
            println!(
                "x={literal} with bounds, permutation {permutation}: {observed} (equality alone: {expected})"
            );
            assert_rows(observed, expected);
        }
        let reversed_eq = f.binary(BinaryOp::Eq, ScalarValue::Int64(literal), true);
        let weaker_lower = f.compare(BinaryOp::Gt, -1);
        let repeated = f.and(vec![lower, reversed_eq, weaker_lower, upper, eq, upper]);
        assert_rows(f.estimate_filter(repeated), expected);
    }
}

#[test]
fn incompatible_bounds_or_equalities_cannot_admit_an_mcv() {
    let mut f = Fixture::new(Some(900), Some(distribution(200)));
    let eq = f.compare(BinaryOp::Eq, 9);
    let other = f.compare(BinaryOp::Eq, 7);
    let strict = f.compare(BinaryOp::Lt, 9);
    let inclusive = f.compare(BinaryOp::LtEq, 9);
    let contradictory = f.compare(BinaryOp::Gt, 9);
    let lower = f.compare(BinaryOp::GtEq, 0);
    let null = f.binary(BinaryOp::Eq, ScalarValue::Null(DataType::Int64), false);
    for predicates in [
        vec![eq, strict],
        vec![strict, eq],
        vec![contradictory, eq, inclusive],
        vec![eq, lower, other],
        vec![lower, null, inclusive],
    ] {
        let predicate = f.and(predicates);
        assert_rows(f.estimate_filter(predicate), 0.0);
    }
    for predicates in [vec![eq, inclusive], vec![inclusive, eq]] {
        let predicate = f.and(predicates);
        assert_rows(f.estimate_filter(predicate), 1.0);
    }
}

#[test]
fn partial_null_count_caps_frequency_without_claiming_a_lower_bound() {
    let mut d = distribution(200);
    d.null_count.as_mut().unwrap().completeness = StatisticsCompleteness::Partial;
    let mut f = Fixture::new(None, Some(d));
    let profile = f
        .analyses
        .get::<CardinalityEstimationV1>(&f.query, f.scan)
        .unwrap();
    let frequency = &profile.columns[&f.column].frequency;
    assert_rows(frequency.value, 900.0);
    assert_eq!(frequency.upper, Some(900.0));
    assert_eq!(frequency.lower, Some(0.0));
}
