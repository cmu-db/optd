//! Check arena references before analyses index them. Only visit reachable payloads.

use crate::physical::{CostError, JoinMethod, PlanCost, ScanMethod};
use crate::{
    AggregateExpr, Column, Execution, Expr, ExprData, JoinType, Operator, OperatorData,
    QueryContext, Relation,
};
use std::collections::HashMap;

pub(super) fn validate(
    query: &QueryContext,
    root: Operator,
    cost: Option<&PlanCost>,
) -> Result<(), String> {
    let mut check = Check {
        query,
        cost,
        operators: HashMap::new(),
        expressions: HashMap::new(),
    };
    check.operator(root)?;
    if let Some(cost) = cost
        && check.operators.len() != cost.nodes().len()
    {
        return Err("cost includes operators outside the winning plan".into());
    }
    Ok(())
}

enum Visit {
    Active,
    Done,
}

struct Check<'a> {
    query: &'a QueryContext,
    cost: Option<&'a PlanCost>,
    operators: HashMap<Operator, Visit>,
    expressions: HashMap<Expr, Visit>,
}

impl Check<'_> {
    fn operator(&mut self, op: Operator) -> Result<(), String> {
        match self.operators.get(&op) {
            Some(Visit::Done) => return Ok(()),
            Some(Visit::Active) => return Err(format!("cycle at operator {op}")),
            None => self.operators.insert(op, Visit::Active),
        };
        let data = self
            .query
            .operators
            .get(op.0)
            .ok_or_else(|| CostError::InvalidOperator(op).to_string())?;
        if let Some(cost) = self.cost {
            if cost.get(op).is_none() {
                return Err(CostError::MissingEstimate(op).to_string());
            }
        } else if !data.is_logical() {
            return Err(format!("cannot plan physical operator {op}"));
        }
        for child in data.inputs() {
            self.operator(child)?;
        }
        match data {
            OperatorData::Scan(scan) => {
                self.columns(&scan.columns)?;
                if let Execution::Physical {
                    method: ScanMethod::BTree(path),
                    ..
                } = &scan.execution
                {
                    for key in &path.index.keys {
                        self.expr(key.order.expr)?;
                    }
                    for bound in &path.bounds {
                        self.expr(bound.predicate)?;
                    }
                }
            }
            OperatorData::Selection(filter) => self.expr(filter.predicate)?,
            OperatorData::Map(map) => {
                for &(column, expr) in &map.computations {
                    self.columns(&[column])?;
                    self.expr(expr)?;
                }
            }
            OperatorData::Join(join) => {
                self.expr(join.on)?;
                if let JoinType::LeftMark { marker, .. } = join.join_type {
                    self.columns(&[marker])?;
                }
                if let Execution::Physical {
                    method: JoinMethod::Hash { keys, .. },
                    ..
                } = &join.execution
                {
                    for &(left, right) in keys {
                        self.expr(left)?;
                        self.expr(right)?;
                    }
                }
            }
            OperatorData::Sort(crate::Sort { keys, .. })
            | OperatorData::GatherMerge(crate::GatherMerge { keys, .. }) => {
                for key in keys {
                    self.expr(key.expr)?;
                }
            }
            OperatorData::Aggregation(agg) => {
                for &key in &agg.keys {
                    self.expr(key)?;
                }
                for (column, call) in &agg.aggregates {
                    self.columns(&[*column])?;
                    let call = match call {
                        AggregateExpr::Partial(state) | AggregateExpr::Final(state) => {
                            self.columns(&[state.column(), state.output()])?;
                            state.aggregate()
                        }
                        other => other,
                    };
                    if let AggregateExpr::Func { arg, .. } = call {
                        self.expr(*arg)?;
                    }
                }
            }
            OperatorData::Projection(projection) => self.columns(&projection.columns)?,
            OperatorData::Rename(rename) => {
                for &(new, old) in &rename.defs {
                    self.columns(&[new, old])?;
                }
            }
            OperatorData::TableFunction(function) => {
                self.columns(&function.columns)?;
                for &arg in &function.args {
                    self.expr(arg)?;
                }
            }
            OperatorData::ConstScan(scan) => {
                self.columns(&scan.columns)?;
                for &expr in scan.rows.iter().flatten() {
                    self.expr(expr)?;
                }
            }
            OperatorData::Gather(_)
            | OperatorData::Output(_)
            | OperatorData::Limit(_)
            | OperatorData::CrossProduct(_) => {}
        }
        self.operators.insert(op, Visit::Done);
        Ok(())
    }

    fn columns(&self, columns: &[Column]) -> Result<(), String> {
        if let Some(col) = columns
            .iter()
            .find(|col| col.0 >= self.query.column_count())
        {
            return Err(format!("column {col} is not in this query"));
        }
        Ok(())
    }

    fn expr(&mut self, expr: Expr) -> Result<(), String> {
        match self.expressions.get(&expr) {
            Some(Visit::Done) => return Ok(()),
            Some(Visit::Active) => return Err(format!("cycle at {expr:?}")),
            None => self.expressions.insert(expr, Visit::Active),
        };
        let data = self
            .query
            .exprs
            .get(expr.0)
            .ok_or_else(|| format!("{expr:?} is not in this query"))?;
        match data {
            ExprData::Literal(_) => {}
            ExprData::ColumnRef(column) => self.columns(&[*column])?,
            ExprData::Unary { expr, .. } | ExprData::Cast { expr, .. } => self.expr(*expr)?,
            ExprData::Binary { left, right, .. }
            | ExprData::Like {
                expr: left,
                pattern: right,
                ..
            } => {
                self.expr(*left)?;
                self.expr(*right)?;
            }
            ExprData::Nary { exprs, .. } | ExprData::ScalarFunction { args: exprs, .. } => {
                for &arg in exprs {
                    self.expr(arg)?;
                }
            }
            ExprData::CaseWhen {
                when_then,
                else_expr,
            } => {
                for &(when, then) in when_then {
                    self.expr(when)?;
                    self.expr(then)?;
                }
                if let Some(other) = else_expr {
                    self.expr(*other)?;
                }
            }
            ExprData::InSubquery { expr, subquery, .. } => {
                self.expr(*expr)?;
                self.operator(*subquery)?;
            }
            ExprData::Exists { subquery, .. } | ExprData::ScalarSubquery { subquery } => {
                self.operator(*subquery)?
            }
        }
        self.expressions.insert(expr, Visit::Done);
        Ok(())
    }
}
