use super::*;
use crate::physical::{AggregateMethod, AggregateStrategy};
use crate::{AggregateExpr, AggregateFunction, Aggregation};

#[test]
fn plain_min_charges_one_transition_per_input_and_rejects_distinct() {
    let metadata = PgPlanningMetadata::default();
    let model = PostgresCostModel::new(&metadata).unwrap();
    let catalog = MemoryCatalog::new("memory", "public");
    for ty in [DataType::Utf8, DataType::Int32] {
        let mut query = QueryContext::new();
        let column = ColumnData::new("value", ty.clone()).add(&mut query);
        let result = ColumnData::new("minimum", ty).add(&mut query);
        let arg = ExprData::ColumnRef(column).add(&mut query);
        let input = query.add_scan(TableRef::bare("items"), vec![column]);
        let context = CostContext::new(&query, &catalog);
        let statistics = CardinalityProfile::unknown_for_columns(400.0, [column]);
        let output = CardinalityProfile::unknown_for_columns(1.0, [result]);
        let child = InputEstimate {
            statistics: &statistics,
            rows: 400.0,
            width: 4.0,
            cost: repeat(Cost {
                startup: 0.0,
                total: 10.0,
            }),
        };
        let price = |distinct| {
            let agg = OperatorData::Aggregation(Aggregation {
                execution: Execution::Physical {
                    method: AggregateMethod {
                        strategy: AggregateStrategy::Plain,
                        stage: AggregateStage::Single,
                    },
                    parallelism: NonZeroUsize::MIN,
                },
                input,
                keys: vec![],
                aggregates: vec![(
                    result,
                    AggregateExpr::Func {
                        func: AggregateFunction::Min,
                        arg,
                        distinct,
                    },
                )],
            });
            model.estimate(&agg, &[child], &output, &context)
        };
        let min = price(false).unwrap();
        assert_eq!(min.rows, 1.0);
        assert_cost(min.cost.first, 11.0, 11.01);
        assert_eq!(min.cost.first, min.cost.rescan);
        assert!(matches!(price(true), Err(CostError::Unsupported(_))));
    }
}
