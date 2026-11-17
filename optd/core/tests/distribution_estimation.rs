//! Catalog distributions are estimates, not semantic facts or actual measurements.
use arrow_schema::{DataType, Field, Schema};
use optd_core::{
    AnalysisContext, BinaryOp, CardinalityEstimationV1, Catalog, ColumnData,
    ColumnDistributionStatistics, ColumnStatistics, ExprData, Histogram, HistogramBucket,
    MemoryCatalog, MostCommonValue, MostCommonValues, NullCountStatistics, OperatorData,
    QueryContext, ScalarValue, Scan, Selection, StatisticsCompleteness, StatisticsProvenance,
    TableRef, TableStatistics,
};
use std::{collections::BTreeMap, sync::Arc};

fn estimate(op: BinaryOp, literal: i64) -> f64 {
    estimate_bounded(op, literal, None)
}
fn estimate_bounded(op: BinaryOp, literal: i64, upper: Option<i64>) -> f64 {
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    catalog
        .create_table(
            TableRef::bare("t"),
            Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)])),
            None,
        )
        .unwrap();
    let provenance = StatisticsProvenance::Synthetic;
    let distribution = ColumnDistributionStatistics {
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
                        frequency: 100,
                    },
                ],
                StatisticsCompleteness::Partial,
                provenance.clone(),
            )
            .unwrap(),
        ),
        // All 300 residual rows exclude both MCVs, even inside bucket endpoints.
        histogram: Some(
            Histogram::try_new(
                vec![
                    HistogramBucket {
                        lower_bound: ScalarValue::Int64(0),
                        upper_bound: ScalarValue::Int64(4),
                        frequency: 200,
                    },
                    HistogramBucket {
                        lower_bound: ScalarValue::Int64(5),
                        upper_bound: ScalarValue::Int64(10),
                        frequency: 100,
                    },
                ],
                StatisticsCompleteness::Complete,
                provenance,
            )
            .unwrap(),
        ),
    };
    catalog
        .set_table_statistics(
            TableRef::bare("t"),
            TableStatistics {
                row_count: Some(1000),
                size_bytes: None,
                column_statistics: BTreeMap::from([(
                    "x".into(),
                    ColumnStatistics {
                        lower_bound: None,
                        upper_bound: None,
                        frequency: Some(900),
                        distinct: Some(101),
                        distribution: Some(distribution),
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
        table: TableRef::bare("t"),
        columns: vec![column],
    })
    .add(&mut query);
    let left = ExprData::ColumnRef(column).add(&mut query);
    let right = ExprData::Literal(ScalarValue::Int64(literal)).add(&mut query);
    let mut predicate = ExprData::Binary { op, left, right }.add(&mut query);
    if let Some(upper) = upper {
        let right = ExprData::Literal(ScalarValue::Int64(upper)).add(&mut query);
        let high = ExprData::Binary {
            op: BinaryOp::LtEq,
            left,
            right,
        }
        .add(&mut query);
        predicate = ExprData::Nary {
            op: optd_core::NaryOp::And,
            exprs: vec![predicate, high],
        }
        .add(&mut query);
    }
    let selection = OperatorData::Selection(Selection {
        input: scan,
        predicate,
    })
    .add(&mut query);
    query.set_root(selection);
    AnalysisContext::new(catalog)
        .get::<CardinalityEstimationV1>(&query, selection)
        .unwrap()
        .rows
        .value
}

#[test]
fn bounded_conjunction_uses_one_base_histogram_before_population_invalidation() {
    assert!((estimate_bounded(BinaryOp::GtEq, 0, Some(3)) - 160.0).abs() < 0.01);
}

#[test]
fn mcv_equality_and_not_equal_use_non_null_population_without_zero_fill() {
    assert!((estimate(BinaryOp::Eq, 7) - 500.0).abs() < 0.01);
    assert!((estimate(BinaryOp::NotEq, 7) - 400.0).abs() < 0.01);
}
#[test]
fn histogram_ranges_do_not_double_count_mcv_or_null_population() {
    assert!((estimate(BinaryOp::Lt, 5) - 200.0).abs() < 0.01);
}
