//! Bottom-up properties of physical payloads in one pinned analysis context.

use super::{
    AggregateStage, AggregateStrategy, Execution, HashBuild, JoinMethod, ScanDirection, ScanMethod,
};
use crate::analysis::{CachedAnalysis, OperatorAnalysisState, typed_analysis};
use crate::{
    AggregateExpr, AggregateFunction, Aggregation, Analysis, AnalysisContext, AnalysisError,
    AnalysisResult, Analyzable, AvailableColumns, BinaryOp, Column, Expr, ExprData, Join, JoinType,
    NaryOp, NullOrdering, Operator, OperatorData, QueryContext, ScalarFunction, Scan,
    SortDirection, SortKey, expr_used_columns,
};
use std::any::Any;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;

/// Whether one invocation produces the whole result for its bindings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    Complete,
    /// Participants produce disjoint shares of a result, even in a one-worker region.
    Partial,
}

/// Guarantees for one stream, independent of any parent requirements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalProperties {
    pub delivery: Delivery,
    /// For partial delivery this order holds within each participant only.
    pub ordering: Vec<SortKey>,
    /// Columns that must be supplied by an enclosing nested loop.
    pub required_outer: BTreeSet<Column>,
    /// False for leader-only nodes and calls without proven worker safety.
    pub worker_safe: bool,
    /// Participants in this node's output region, not the background worker request.
    pub parallelism: NonZeroUsize,
}

/// Cached by immutable handle. Logical nodes have no physical properties (`None`).
#[derive(Default)]
pub struct PhysicalPropertiesAnalysis {
    state: OperatorAnalysisState<Option<PhysicalProperties>>,
    #[cfg(test)]
    computations: std::cell::RefCell<std::collections::HashMap<Operator, usize>>,
}

impl Analysis for PhysicalPropertiesAnalysis {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn clear(&self) {
        self.clear_cache();
    }
}

impl Analyzable for PhysicalPropertiesAnalysis {
    type Value = Option<PhysicalProperties>;

    fn get(
        ctx: &QueryContext,
        analyses: &mut AnalysisContext,
        op: Operator,
    ) -> AnalysisResult<Self::Value> {
        let analysis = analyses.registry_entry::<Self>();
        typed_analysis::<Self>(&analysis)?.get_cached(ctx, analyses, op)
    }
}

impl CachedAnalysis for PhysicalPropertiesAnalysis {
    type Output = Option<PhysicalProperties>;

    fn state(&self) -> &OperatorAnalysisState<Self::Output> {
        &self.state
    }

    fn compute(
        &self,
        ctx: &QueryContext,
        analyses: &mut AnalysisContext,
        operator: Operator,
    ) -> AnalysisResult<Self::Output> {
        #[cfg(test)]
        {
            *self.computations.borrow_mut().entry(operator).or_default() += 1;
        }
        let data = operator.get(ctx);
        if data.is_logical() {
            return Ok(None);
        }
        derive_properties(ctx, analyses, data).map(Some)
    }
}

fn invalid(reason: &str) -> AnalysisError {
    AnalysisError::InvalidPhysicalPlan(reason.into())
}

fn properties(
    ctx: &QueryContext,
    analyses: &mut AnalysisContext,
    op: Operator,
) -> AnalysisResult<PhysicalProperties> {
    analyses
        .get::<PhysicalPropertiesAnalysis>(ctx, op)?
        .ok_or_else(|| invalid("expected a physical operator"))
}

/// Checks that a root delivers one complete, unparameterized stream of final values.
pub fn validate_root(
    ctx: &QueryContext,
    analyses: &mut AnalysisContext,
    root: Operator,
) -> AnalysisResult<PhysicalProperties> {
    let result = properties(ctx, analyses, root)?;
    if result.delivery != Delivery::Complete || result.parallelism.get() != 1 {
        return Err(invalid("query output requires one complete stream"));
    }
    if !result.required_outer.is_empty() {
        return Err(invalid("query output has unresolved outer bindings"));
    }
    if Aggregation::partial_producer(ctx, root).is_some() {
        return Err(invalid("query output contains unfinished aggregate states"));
    }
    Ok(result)
}

/// Checks a candidate before allocation. Stored operators use the same rules.
/// Partial and parameterized results are valid candidates, but not query roots.
pub fn derive_properties(
    ctx: &QueryContext,
    analyses: &mut AnalysisContext,
    operator: &OperatorData,
) -> AnalysisResult<PhysicalProperties> {
    let parallelism = operator
        .parallelism()
        .ok_or_else(|| invalid("logical candidate"))?;
    let mut input = |op| {
        let child = properties(ctx, analyses, op)?;
        if child.parallelism != parallelism {
            return Err(invalid("parallelism changed within a region"));
        }
        if !matches!(
            operator,
            OperatorData::Aggregation(_) | OperatorData::Sort(_)
        ) && Aggregation::partial_producer(ctx, op).is_some()
        {
            return Err(invalid("aggregate states require a final aggregation"));
        }
        Ok(child)
    };
    let result = match operator {
        OperatorData::Scan(scan) => scan_properties(ctx, analyses, scan)?,
        OperatorData::Aggregation(agg) => {
            let child = input(agg.input)?;
            aggregate_properties(ctx, analyses, agg, child)?
        }
        OperatorData::Gather(g) => gather(ctx, analyses, g.input, g.workers_planned, None)?,
        OperatorData::GatherMerge(g) => {
            gather(ctx, analyses, g.input, g.workers_planned, Some(&g.keys))?
        }
        OperatorData::Join(join) => {
            let outer = input(join.outer)?;
            let inner = input(join.inner)?;
            join_properties(ctx, analyses, join, outer, inner)?
        }
        OperatorData::Selection(filter) => {
            let mut result = input(filter.input)?;
            let columns = analyses.get::<AvailableColumns>(ctx, filter.input)?;
            result.check_expr(ctx, filter.predicate, &columns)?;
            result
        }
        OperatorData::Map(map) => {
            let mut result = input(map.input)?;
            let columns = analyses.get::<AvailableColumns>(ctx, map.input)?;
            for (_, expr) in &map.computations {
                result.check_expr(ctx, *expr, &columns)?;
            }
            result
        }
        OperatorData::Sort(sort) => {
            let mut result = input(sort.input)?;
            if let Some(partial) = Aggregation::partial_producer(ctx, sort.input) {
                let is_group_key = |order: &SortKey| {
                    partial
                        .keys
                        .iter()
                        .any(|key| key.get(ctx) == order.expr.get(ctx))
                };
                if sort.keys.is_empty() || !sort.keys.iter().all(is_group_key) {
                    return Err(invalid("partial states can only be sorted by group keys"));
                }
            }
            let columns = analyses.get::<AvailableColumns>(ctx, sort.input)?;
            for key in &sort.keys {
                result.check_expr(ctx, key.expr, &columns)?;
            }
            result.ordering.clone_from(&sort.keys);
            result
        }
        OperatorData::Projection(projection) => {
            let mut result = input(projection.input)?;
            let columns = analyses.get::<AvailableColumns>(ctx, projection.input)?;
            if !projection.columns.iter().all(|col| columns.contains(col)) {
                return Err(invalid("projection references a missing column"));
            }
            for (i, key) in result.ordering.iter().enumerate() {
                if expr_used_columns(ctx, analyses, key.expr)?
                    .iter()
                    .any(|col| !projection.columns.contains(col))
                {
                    result.ordering.truncate(i);
                    break;
                }
            }
            result
        }
        OperatorData::Rename(rename) => {
            let mut result = input(rename.input)?;
            let columns = analyses.get::<AvailableColumns>(ctx, rename.input)?;
            if !rename.defs.iter().all(|(_, col)| columns.contains(col)) {
                return Err(invalid("rename references a missing column"));
            }
            result.ordering.clear();
            result
        }
        OperatorData::Output(output) => input(output.input)?,
        OperatorData::Limit(limit) => {
            let result = input(limit.input)?;
            if result.delivery != Delivery::Complete {
                return Err(invalid("limit requires a complete input"));
            }
            result
        }
        OperatorData::TableFunction(_)
        | OperatorData::ConstScan(_)
        | OperatorData::CrossProduct(_) => return Err(invalid("unsupported physical operator")),
    };
    if !result.worker_safe && (parallelism.get() > 1 || result.delivery == Delivery::Partial) {
        return Err(invalid(
            "worker region contains a leader-only or unverified operation",
        ));
    }
    Ok(result)
}

fn scan_properties(
    ctx: &QueryContext,
    analyses: &mut AnalysisContext,
    scan: &Scan,
) -> AnalysisResult<PhysicalProperties> {
    let Execution::Physical {
        method,
        parallelism,
    } = &scan.execution
    else {
        return Err(invalid("logical scan"));
    };
    let mut result = PhysicalProperties {
        delivery: Delivery::Complete,
        ordering: vec![],
        required_outer: BTreeSet::new(),
        worker_safe: true,
        parallelism: *parallelism,
    };
    let parallel_aware = match method {
        ScanMethod::Sequential { parallel_aware } => *parallel_aware,
        ScanMethod::BTree(path) => {
            if path.index.keys.is_empty() {
                return Err(invalid("B-tree scan needs a bound key"));
            }
            for key in &path.index.keys {
                result.check_expr(ctx, key.order.expr, &scan.columns)?;
            }
            if !result.required_outer.is_empty() {
                return Err(invalid("index key refers to another scan"));
            }
            // SortKey cannot express a collation. Only advertise the comparable prefix.
            for key in path
                .index
                .keys
                .iter()
                .take_while(|key| key.collation.is_none())
            {
                let mut order = key.order.clone();
                if path.direction == ScanDirection::Backward {
                    order.direction = match order.direction {
                        SortDirection::Asc => SortDirection::Desc,
                        SortDirection::Desc => SortDirection::Asc,
                    };
                    order.nulls = match order.nulls {
                        NullOrdering::First => NullOrdering::Last,
                        NullOrdering::Last => NullOrdering::First,
                    };
                }
                result.ordering.push(order);
            }
            for bound in &path.bounds {
                let key = path
                    .index
                    .keys
                    .get(bound.key)
                    .ok_or_else(|| invalid("missing index key"))?;
                let ExprData::Binary {
                    op: BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq,
                    left,
                    right,
                } = bound.predicate.get(ctx)
                else {
                    return Err(invalid("unsupported B-tree comparison"));
                };
                let value = if left.get(ctx) == key.order.expr.get(ctx) {
                    *right
                } else if right.get(ctx) == key.order.expr.get(ctx) {
                    *left
                } else {
                    return Err(invalid("bound does not constrain its index key"));
                };
                if expr_used_columns(ctx, analyses, value)?
                    .iter()
                    .any(|c| scan.columns.contains(c))
                {
                    return Err(invalid("index probe depends on the row being scanned"));
                }
                result.check_expr(ctx, value, &scan.columns)?;
            }
            path.parallel_aware
        }
    };
    if parallel_aware {
        if !result.required_outer.is_empty() {
            return Err(invalid("a parallel-aware scan cannot be parameterized"));
        }
        result.delivery = Delivery::Partial;
    }
    Ok(result)
}

fn aggregate_properties(
    ctx: &QueryContext,
    analyses: &mut AnalysisContext,
    agg: &Aggregation,
    mut result: PhysicalProperties,
) -> AnalysisResult<PhysicalProperties> {
    let Execution::Physical { method, .. } = agg.execution else {
        return Err(invalid("logical aggregation"));
    };
    agg.validate_states(ctx)
        .map_err(|e| AnalysisError::InvalidPhysicalPlan(e.to_string()))?;
    if method.stage != AggregateStage::Final
        && Aggregation::partial_producer(ctx, agg.input).is_some()
    {
        return Err(invalid("aggregate states require a final aggregation"));
    }
    if method.stage != AggregateStage::Partial && result.delivery != Delivery::Complete {
        return Err(invalid("scalar aggregation requires a complete input"));
    }
    let columns = analyses.get::<AvailableColumns>(ctx, agg.input)?;
    for key in &agg.keys {
        if !matches!(key.get(ctx), ExprData::ColumnRef(col) if columns.contains(col)) {
            return Err(invalid("grouping key is not an input column"));
        }
    }
    if (method.strategy == AggregateStrategy::Plain) != agg.keys.is_empty() {
        return Err(invalid(
            "plain aggregation requires no group keys and grouped aggregation requires keys",
        ));
    }
    if method.strategy == AggregateStrategy::Sorted {
        if result.ordering.len() < agg.keys.len()
            || !result
                .ordering
                .iter()
                .zip(&agg.keys)
                .all(|(order, key)| order.expr.get(ctx) == key.get(ctx))
        {
            return Err(invalid("input is not ordered by the grouping keys"));
        }
        result.ordering.truncate(agg.keys.len());
    } else {
        result.ordering.clear();
    }
    for (_, call) in &agg.aggregates {
        let call = match call {
            AggregateExpr::Final(_) => continue,
            AggregateExpr::Partial(state) => state.aggregate(),
            other => other,
        };
        if let AggregateExpr::Func {
            func,
            arg,
            distinct,
        } = call
        {
            let known = matches!(
                func,
                AggregateFunction::Count
                    | AggregateFunction::Sum
                    | AggregateFunction::Avg
                    | AggregateFunction::Min
                    | AggregateFunction::Max
            );
            if method.stage == AggregateStage::Partial && (*distinct || !known) {
                return Err(invalid("aggregate cannot be split into worker states"));
            }
            result.worker_safe &= known;
            result.check_expr(ctx, *arg, &columns)?;
        }
    }
    Ok(result)
}

fn gather(
    ctx: &QueryContext,
    analyses: &mut AnalysisContext,
    input: Operator,
    workers: NonZeroUsize,
    merge: Option<&[SortKey]>,
) -> AnalysisResult<PhysicalProperties> {
    let mut result = properties(ctx, analyses, input)?;
    if result.delivery != Delivery::Partial || !result.required_outer.is_empty() {
        return Err(invalid("gather requires unparameterized partial streams"));
    }
    // The region may include the leader. Search chooses which of the two degrees
    // matches its pinned settings; the IR alone does not carry that setting.
    if !matches!(
        result.parallelism.get().checked_sub(workers.get()),
        Some(0 | 1)
    ) {
        return Err(invalid("worker request does not match region degree"));
    }
    match merge {
        Some(keys) if keys.is_empty() || !result.ordering.starts_with(keys) => {
            return Err(invalid("merge keys do not match participant ordering"));
        }
        Some(keys) => result.ordering.truncate(keys.len()),
        None => result.ordering.clear(),
    }
    result.delivery = Delivery::Complete;
    result.parallelism = NonZeroUsize::MIN;
    result.worker_safe = false;
    Ok(result)
}

fn join_properties(
    ctx: &QueryContext,
    analyses: &mut AnalysisContext,
    join: &Join,
    mut outer: PhysicalProperties,
    mut inner: PhysicalProperties,
) -> AnalysisResult<PhysicalProperties> {
    let Execution::Physical { method, .. } = &join.execution else {
        return Err(invalid("logical join"));
    };
    if !matches!(
        join.join_type,
        JoinType::Inner | JoinType::LeftOuter | JoinType::LeftSemi | JoinType::LeftAnti
    ) {
        return Err(invalid("unsupported physical join type"));
    }
    let mut columns = analyses.get::<AvailableColumns>(ctx, join.outer)?;
    let inner_columns = analyses.get::<AvailableColumns>(ctx, join.inner)?;
    if outer
        .required_outer
        .iter()
        .any(|col| inner_columns.contains(col))
    {
        return Err(invalid("outer input depends on inner columns"));
    }
    match method {
        JoinMethod::NestedLoop => {
            if inner.delivery != Delivery::Complete {
                return Err(invalid("nested loop needs a complete inner probe"));
            }
            inner.required_outer.retain(|col| !columns.contains(col));
        }
        JoinMethod::Hash { keys, build } => {
            if inner.required_outer.iter().any(|col| columns.contains(col)) {
                return Err(invalid("hash build cannot depend on the probe input"));
            }
            match build {
                HashBuild::Private if inner.delivery != Delivery::Complete => {
                    return Err(invalid("private hash build needs a complete inner"));
                }
                HashBuild::Shared
                    if outer.delivery != Delivery::Partial
                        || inner.delivery != Delivery::Partial =>
                {
                    return Err(invalid("shared hash build needs two partial inputs"));
                }
                _ => {}
            }
            if keys.is_empty() {
                return Err(invalid("hash join requires equality keys"));
            }
            for &(left, right) in keys {
                for (key, available) in [(left, &columns), (right, &inner_columns)] {
                    let used = expr_used_columns(ctx, analyses, key)?;
                    if used.is_empty() || !used.iter().all(|col| available.contains(col)) {
                        return Err(invalid("hash key belongs to the wrong input"));
                    }
                }
                if !has_equality(ctx, join.on, left, right) {
                    return Err(invalid("hash keys are not an equality conjunct"));
                }
            }
            outer.ordering.clear();
        }
    }
    outer.worker_safe &= inner.worker_safe;
    outer.required_outer.extend(inner.required_outer);
    columns.extend(inner_columns);
    outer.check_expr(ctx, join.on, &columns)?;
    Ok(outer)
}

fn has_equality(ctx: &QueryContext, predicate: Expr, a: Expr, b: Expr) -> bool {
    match predicate.get(ctx) {
        ExprData::Nary {
            op: NaryOp::And,
            exprs,
        } => exprs.iter().any(|e| has_equality(ctx, *e, a, b)),
        ExprData::Binary {
            op: BinaryOp::Eq,
            left,
            right,
        } => {
            (left.get(ctx) == a.get(ctx) && right.get(ctx) == b.get(ctx))
                || (left.get(ctx) == b.get(ctx) && right.get(ctx) == a.get(ctx))
        }
        _ => false,
    }
}

impl PhysicalProperties {
    fn check_expr(
        &mut self,
        ctx: &QueryContext,
        expr: Expr,
        available: &[Column],
    ) -> AnalysisResult<()> {
        match expr.get(ctx) {
            ExprData::Literal(_) => {}
            ExprData::ColumnRef(col) => {
                if !available.contains(col) {
                    self.required_outer.insert(*col);
                }
            }
            ExprData::Unary { expr, .. } | ExprData::Cast { expr, .. } => {
                self.check_expr(ctx, *expr, available)?
            }
            ExprData::Binary { left, right, .. }
            | ExprData::Like {
                expr: left,
                pattern: right,
                ..
            } => {
                self.check_expr(ctx, *left, available)?;
                self.check_expr(ctx, *right, available)?;
            }
            ExprData::CaseWhen {
                when_then,
                else_expr,
            } => {
                for (when, then) in when_then {
                    self.check_expr(ctx, *when, available)?;
                    self.check_expr(ctx, *then, available)?;
                }
                if let Some(expr) = else_expr {
                    self.check_expr(ctx, *expr, available)?;
                }
            }
            ExprData::Nary { exprs, .. } | ExprData::ScalarFunction { args: exprs, .. } => {
                if let ExprData::ScalarFunction { function, .. } = expr.get(ctx) {
                    self.worker_safe &= matches!(
                        function,
                        ScalarFunction::Abs
                            | ScalarFunction::Lower
                            | ScalarFunction::Upper
                            | ScalarFunction::Coalesce
                    );
                }
                for arg in exprs {
                    self.check_expr(ctx, *arg, available)?;
                }
            }
            ExprData::Exists { .. }
            | ExprData::InSubquery { .. }
            | ExprData::ScalarSubquery { .. } => {
                return Err(invalid("physical expressions cannot contain subqueries"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
