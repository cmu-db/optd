use crate::physical::{CostError, CostResult};
use crate::{Expr, ExprData, NaryOp, QueryContext, UnaryOp, analysis::date32_from_iso_literal};

/// `cost_qual_eval_walker` counts calls, not Boolean connectors. The modeled
/// built-in operators have pg_proc.procost = 1. A pseudoconstant conjunct is
/// evaluated once at startup, even alongside a row-dependent conjunct.
#[derive(Default)]
pub(super) struct QualCost {
    pub startup: f64,
    pub per_tuple: f64,
}

impl QualCost {
    pub fn predicate(
        query: &QueryContext,
        predicate: Expr,
        unit: f64,
        exact: Option<Expr>,
    ) -> CostResult<Self> {
        let mut cost = Self::default();
        cost.add_conjunct(query, predicate, unit, exact)?;
        Ok(cost)
    }

    fn add_conjunct(
        &mut self,
        query: &QueryContext,
        expr: Expr,
        unit: f64,
        exact: Option<Expr>,
    ) -> CostResult<()> {
        if exact == Some(expr) {
            return Ok(());
        }
        if let ExprData::Nary {
            op: NaryOp::And,
            exprs,
        } = expr.get(query)
        {
            for expr in exprs {
                self.add_conjunct(query, *expr, unit, exact)?;
            }
        } else {
            let mut uses_column = false;
            let cost = calls(query, expr, &mut uses_column)? as f64 * unit;
            if uses_column {
                self.per_tuple += cost;
            } else {
                self.startup += cost;
            }
        }
        Ok(())
    }
}

fn calls(query: &QueryContext, expr: Expr, uses_column: &mut bool) -> CostResult<usize> {
    let mut child = |expr| calls(query, expr, uses_column);
    match expr.get(query) {
        ExprData::Literal(_) => Ok(0),
        ExprData::ColumnRef(_) => {
            *uses_column = true;
            Ok(0)
        }
        ExprData::Unary { op, expr } => Ok(child(*expr)? + usize::from(*op == UnaryOp::Negate)),
        ExprData::Binary { left, right, .. } => Ok(1 + child(*left)? + child(*right)?),
        ExprData::Like { expr, pattern, .. } => Ok(1 + child(*expr)? + child(*pattern)?),
        ExprData::Cast {
            expr,
            ty: arrow_schema::DataType::Int64,
        } if matches!(expr.get(query), ExprData::ColumnRef(c) if matches!(c.get(query).ty, arrow_schema::DataType::Int32 | arrow_schema::DataType::Int16)) => {
            Ok(1 + child(*expr)?)
        }
        ExprData::Cast {
            expr,
            ty: arrow_schema::DataType::Date32,
        } if date32_from_iso_literal(*expr, query).is_some() => Ok(0),
        ExprData::Nary { exprs, .. } => exprs.iter().copied().map(child).sum(),
        _ => Err(CostError::Unsupported(
            "unmodeled PostgreSQL expression cost".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BinaryOp, ColumnData, ScalarValue};
    use arrow_schema::DataType;

    #[test]
    fn date_filter_prices_unambiguous_literal_casts_like_typed_dates() {
        let mut query = QueryContext::new();
        let column = ColumnData::new("date", DataType::Date32).add(&mut query);
        let left = ExprData::ColumnRef(column).add(&mut query);
        let mut cost = |constant| {
            let right = match constant {
                ScalarValue::Utf8(_) => {
                    let expr = ExprData::Literal(constant).add(&mut query);
                    ExprData::Cast {
                        expr,
                        ty: DataType::Date32,
                    }
                    .add(&mut query)
                }
                _ => ExprData::Literal(constant).add(&mut query),
            };
            let predicate = ExprData::Binary {
                op: BinaryOp::Gt,
                left,
                right,
            }
            .add(&mut query);
            QualCost::predicate(&query, predicate, 0.0025, None)
        };
        let typed = cost(ScalarValue::Date32(0)).unwrap();
        let cast = cost(ScalarValue::Utf8("1970-01-01".into())).unwrap();
        assert_eq!(
            (cast.startup, cast.per_tuple),
            (typed.startup, typed.per_tuple)
        );
        for invalid in ["1970-02-31", "1/2/1970"] {
            assert!(matches!(
                cost(ScalarValue::Utf8(invalid.into())),
                Err(CostError::Unsupported(_))
            ));
        }
    }
}
