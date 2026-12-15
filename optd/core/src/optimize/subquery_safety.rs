use crate::{
    AggregateExpr, AggregateFunction, BinaryOp, Expr, ExprData, JoinType, Operator, OperatorData,
    QueryContext, ScalarFunction, UnaryOp,
};

#[derive(Clone, Copy)]
pub(super) enum Evaluation {
    /// The rewrite may evaluate the expression once per binding, not once per outer row.
    Repeat,
    /// The rewrite may skip the expression entirely. Exclude operations that can raise errors.
    Skip,
}

impl Evaluation {
    pub(super) fn expr(self, expr: Expr, query: &QueryContext) -> bool {
        let safe = |expr| self.expr(expr, query);
        match expr.get(query) {
            ExprData::Literal(_) | ExprData::ColumnRef(_) => true,
            ExprData::Unary { op, expr } => {
                (matches!(self, Self::Repeat) || *op != UnaryOp::Negate) && safe(*expr)
            }
            ExprData::Binary { op, left, right } => {
                (matches!(self, Self::Repeat)
                    || matches!(
                        op,
                        BinaryOp::Eq
                            | BinaryOp::NotEq
                            | BinaryOp::Lt
                            | BinaryOp::LtEq
                            | BinaryOp::Gt
                            | BinaryOp::GtEq
                            | BinaryOp::IsNotDistinctFrom
                    ))
                    && safe(*left)
                    && safe(*right)
            }
            ExprData::Nary { exprs, .. } => exprs.iter().copied().all(safe),
            ExprData::CaseWhen {
                when_then,
                else_expr,
            } => {
                when_then
                    .iter()
                    .all(|(when, then)| safe(*when) && safe(*then))
                    && else_expr.is_none_or(safe)
            }
            ExprData::ScalarFunction { function, args } => {
                (matches!(
                    function,
                    ScalarFunction::Lower | ScalarFunction::Upper | ScalarFunction::Coalesce
                ) || matches!(self, Self::Repeat) && *function == ScalarFunction::Abs)
                    && args.iter().copied().all(safe)
            }
            ExprData::Cast { expr, .. } => matches!(self, Self::Repeat) && safe(*expr),
            ExprData::Like { expr, pattern, .. } => {
                matches!(self, Self::Repeat) && safe(*expr) && safe(*pattern)
            }
            ExprData::Exists { .. }
            | ExprData::InSubquery { .. }
            | ExprData::ScalarSubquery { .. } => false,
        }
    }

    pub(super) fn aggregate(self, expr: &AggregateExpr, query: &QueryContext) -> bool {
        match expr {
            AggregateExpr::CountStar => true,
            AggregateExpr::Partial(_) | AggregateExpr::Final(_) => false,
            AggregateExpr::Func { func, arg, .. } => {
                (matches!(
                    func,
                    AggregateFunction::Count | AggregateFunction::Min | AggregateFunction::Max
                ) || matches!(self, Self::Repeat)
                    && matches!(func, AggregateFunction::Sum | AggregateFunction::Avg))
                    && self.expr(*arg, query)
            }
        }
    }

    pub(super) fn input(self, op: Operator, query: &QueryContext) -> bool {
        let safe = |expr| self.expr(expr, query);
        let input = |op| self.input(op, query);
        match op.get(query) {
            OperatorData::Scan(_) => query.is_repeatable_scan(op),
            OperatorData::ConstScan(scan) => scan.rows.iter().flatten().copied().all(safe),
            OperatorData::Selection(sel) => safe(sel.predicate) && input(sel.input),
            OperatorData::Projection(proj) => input(proj.input),
            OperatorData::Rename(rename) => input(rename.input),
            OperatorData::Map(map) => {
                map.computations.iter().all(|(_, expr)| safe(*expr)) && input(map.input)
            }
            OperatorData::Sort(sort) => {
                sort.keys.iter().all(|key| safe(key.expr)) && input(sort.input)
            }
            OperatorData::CrossProduct(cross) => input(cross.outer) && input(cross.inner),
            OperatorData::Join(join) => {
                matches!(
                    join.join_type,
                    JoinType::Inner
                        | JoinType::LeftOuter
                        | JoinType::RightOuter
                        | JoinType::FullOuter
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti
                ) && safe(join.on)
                    && input(join.outer)
                    && input(join.inner)
            }
            OperatorData::Gather(_)
            | OperatorData::GatherMerge(_)
            | OperatorData::Limit(_)
            | OperatorData::Aggregation(_)
            | OperatorData::TableFunction(_)
            | OperatorData::Output(_) => false,
        }
    }
}
