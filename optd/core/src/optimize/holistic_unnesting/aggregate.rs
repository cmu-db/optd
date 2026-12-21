//! Aggregate unnesting over distinct domains of outer bindings.

mod mark_domain;
#[cfg(test)]
mod tests;

use arrow_schema::DataType;

use super::{
    ColumnRewrite, DependentJoinSite, available_columns_for, build_null_safe_eq, free_columns_for,
    is_count_aggregate, make_and, split_conjuncts,
};
use crate::{
    AggregateExpr, Aggregation, BinaryOp, Column, ColumnData, Expr, ExprData, Join, JoinType, Map,
    Operator, OperatorData, OptimizerContext, Projection, QueryContext, Relation, Rename,
    ScalarFunction, ScalarValue,
    optimize::{OptimizeResult, subquery_safety::Evaluation},
};

/// Each logical reference has a source in the current input. In a nested domain
/// an ancestor's source is its representative on the rebased left side.
struct BindingDomain {
    distinct: Operator,
    keys: Vec<Column>,
    sources: Vec<Column>,
}

impl BindingDomain {
    fn new(
        outer: Operator,
        keys: Vec<Column>,
        sources: Vec<Column>,
        query: &mut QueryContext,
    ) -> Self {
        let distinct = OperatorData::Aggregation(Aggregation {
            execution: crate::Execution::Logical,
            keys: key_exprs(&sources, query),
            aggregates: vec![],
            input: outer,
        })
        .add(query);
        Self {
            distinct,
            keys,
            sources,
        }
    }

    fn representatives(&self, query: &mut QueryContext) -> (Operator, Vec<Column>) {
        let reps: Vec<_> = self
            .keys
            .iter()
            .map(|key| fresh_column(*key, query))
            .collect();
        let renamed = OperatorData::Rename(Rename {
            execution: crate::Execution::Logical,
            alias: reps[0].get(query).name.clone(),
            defs: reps
                .iter()
                .copied()
                .zip(self.sources.iter().copied())
                .collect(),
            input: self.distinct,
        })
        .add(query);
        (renamed, reps)
    }
}

pub(super) fn rewrite(
    site: &DependentJoinSite,
    ctx: &mut OptimizerContext,
) -> OptimizeResult<Option<Operator>> {
    let safe = Evaluation::Repeat;
    let mut wrappers = Vec::new();
    let mut current = site.inner;
    let aggregate = loop {
        match current.get(&ctx.query).clone() {
            OperatorData::Aggregation(aggregate) => break aggregate,
            OperatorData::Map(map)
                if map
                    .computations
                    .iter()
                    .all(|(_, expr)| safe.expr(*expr, &ctx.query)) =>
            {
                wrappers.push(current);
                current = map.input;
            }
            OperatorData::Selection(selection) if safe.expr(selection.predicate, &ctx.query) => {
                wrappers.push(current);
                current = selection.input;
            }
            OperatorData::Sort(sort)
                if sort.keys.iter().all(|key| safe.expr(key.expr, &ctx.query)) =>
            {
                wrappers.push(current);
                current = sort.input;
            }
            OperatorData::Rename(rename) => {
                wrappers.push(current);
                current = rename.input;
            }
            OperatorData::Projection(projection) => {
                wrappers.push(current);
                current = projection.input;
            }
            _ => return Ok(None),
        }
    };

    let free = free_columns_for(ctx, site.inner)?;
    // A mark adds one column without filtering or multiplying its left rows.
    // Keep the marks on the original rows, but don't replay them for the domain.
    let mut source = site.outer;
    while let OperatorData::Join(join) = source.get(&ctx.query)
        && matches!(join.join_type, JoinType::LeftMark { .. })
    {
        if !Evaluation::Skip.expr(join.on, &ctx.query)
            || !safe.input(join.inner, &ctx.query)
            || !mark_domain::total(join.inner, ctx)
        {
            return Ok(None);
        }
        source = join.outer;
    }
    // Building all bindings can evaluate a scalar before a sibling filter
    // rejects its key. Repeatability alone does not rule out a new error.
    if source != site.outer
        && (site.join_type != JoinType::Single
            || !Evaluation::Skip.input(source, &ctx.query)
            || !Evaluation::Skip.expr(site.on, &ctx.query)
            || !mark_domain::total(site.inner, ctx)
            || !mark_domain::safe_consumers(site, ctx)?)
    {
        return Ok(None);
    }
    let outer_columns = available_columns_for(ctx, source)?;
    if free.is_empty()
        || !free
            .iter()
            .all(|key| outer_columns.contains(key) && identity_type(&key.get(&ctx.query).ty))
        || !safe.input(source, &ctx.query)
        || !closed_tree(site.outer, ctx)?
        || !safe.expr(site.on, &ctx.query)
    {
        return Ok(None);
    }
    let mut outer_keys: Vec<_> = outer_columns
        .into_iter()
        .filter(|key| free.contains(key))
        .collect();
    super::dedup_columns(&mut outer_keys);
    let domain = BindingDomain::new(source, outer_keys.clone(), outer_keys, &mut ctx.query);
    let mode = if site.join_type == JoinType::Single {
        Partition::Scalar
    } else {
        Partition::Relation
    };
    let Some((repaired, keys)) = partition(aggregate, &domain, mode, ctx)? else {
        return Ok(None);
    };
    let output = available_columns_for(ctx, site.join)?;
    let query = &mut ctx.query;
    let rebase = column_rewrite(&domain.keys, &keys);
    let mut rhs = repaired;
    for wrapper in wrappers.into_iter().rev() {
        let mut data = wrapper.get(query).clone().map_inputs(|_| rhs);
        match &mut data {
            OperatorData::Projection(projection) => projection.columns.extend(keys.iter().copied()),
            OperatorData::Rename(rename) => rename.defs.extend(keys.iter().map(|key| (*key, *key))),
            OperatorData::Map(map) => {
                for (_, expr) in &mut map.computations {
                    *expr = rebase.rewrite_expr(*expr, query);
                }
            }
            OperatorData::Selection(selection) => {
                selection.predicate = rebase.rewrite_expr(selection.predicate, query)
            }
            OperatorData::Sort(sort) => {
                for key in &mut sort.keys {
                    key.expr = rebase.rewrite_expr(key.expr, query);
                }
            }
            _ => unreachable!("supported aggregate wrapper"),
        }
        rhs = data.add(query);
    }
    let on = binding_identity(&domain.keys, &keys, query);
    let join = OperatorData::Join(Join {
        execution: crate::Execution::Logical,
        join_type: if site.join_type == JoinType::Single {
            JoinType::LeftOuter
        } else {
            site.join_type.clone()
        },
        on: make_and(vec![on, site.on], query),
        outer: site.outer,
        inner: rhs,
    })
    .add(query);
    let available = available_columns_for(ctx, join)?;
    if !closed_tree(join, ctx)? || !output.iter().all(|column| available.contains(column)) {
        return Ok(None);
    }
    Ok(Some(
        OperatorData::Projection(Projection {
            execution: crate::Execution::Logical,
            columns: output,
            input: join,
        })
        .add(&mut ctx.query),
    ))
}

enum Partition {
    Relation,
    Scalar,
    Nested,
}

/// Return the aggregate and one representative per domain key, in domain order.
fn partition(
    mut aggregate: Aggregation,
    domain: &BindingDomain,
    mode: Partition,
    ctx: &mut OptimizerContext,
) -> OptimizeResult<Option<(Operator, Vec<Column>)>> {
    let safe = Evaluation::Repeat;
    let Some((mut inner, predicates)) = filtered_input(aggregate.input, &ctx.query) else {
        return Ok(None);
    };
    let nested = if let OperatorData::Join(join) = inner.get(&ctx.query).clone()
        && join.join_type == JoinType::Single
        && matches!(mode, Partition::Scalar)
        && super::is_true_literal(join.on, &ctx.query)
    {
        let OperatorData::Projection(project) = join.inner.get(&ctx.query) else {
            return Ok(None);
        };
        let OperatorData::Aggregation(nested) = project.input.get(&ctx.query) else {
            return Ok(None);
        };
        if !nested.keys.is_empty()
            || !matches!(nested.aggregates.as_slice(), [(value, _)] if project.columns == [*value])
        {
            return Ok(None);
        }
        let Some((base, filters)) = filtered_input(join.outer, &ctx.query) else {
            return Ok(None);
        };
        inner = base;
        Some((join.inner, nested.clone(), filters))
    } else {
        None
    };
    if !safe.input(inner, &ctx.query) || !closed_tree(inner, ctx)? {
        return Ok(None);
    }
    let inner_columns = available_columns_for(ctx, inner)?;
    let scalar = aggregate.keys.is_empty();
    if !aggregate.keys.iter().all(|key| {
        let ExprData::ColumnRef(column) = key.get(&ctx.query) else {
            return false;
        };
        inner_columns.contains(column)
            && (matches!(mode, Partition::Relation)
                || direct_equalities(*column, &predicates, &ctx.query)
                    .any(|(_, other)| domain.keys.contains(&other)))
    }) || !aggregate.aggregates.iter().all(|(column, expr)| {
        safe.aggregate(expr, &ctx.query)
            && (!scalar || !is_count_aggregate(expr) || zero(*column, &ctx.query).is_some())
    }) {
        return Ok(None);
    }

    let (rows, match_keys) = if let Some((rhs, nested, filters)) = nested {
        let Some(result) = nested_matches(inner, filters, rhs, nested, domain, predicates, ctx)?
        else {
            return Ok(None);
        };
        result
    } else if matches!(mode, Partition::Nested)
        && matches!(inner.get(&ctx.query), OperatorData::Scan(_))
        && predicates
            .iter()
            .all(|expr| Evaluation::Skip.expr(*expr, &ctx.query))
        && aggregate
            .aggregates
            .iter()
            .all(|(_, expr)| Evaluation::Skip.aggregate(expr, &ctx.query))
        && let Some(keys) = local_representatives(domain, &inner_columns, &predicates, &ctx.query)
    {
        // Keep the rewritten equality: x = x still rejects NULL. The seed
        // restricts these local groups to the actual bindings afterwards.
        let query = &mut ctx.query;
        let predicate = make_and(predicates, query);
        let rows = OperatorData::Selection(crate::Selection {
            execution: crate::Execution::Logical,
            predicate: column_rewrite(&domain.keys, &keys).rewrite_expr(predicate, query),
            input: inner,
        })
        .add(query);
        (rows, keys)
    } else {
        let (bindings, keys) = domain.representatives(&mut ctx.query);
        let rows = join_matches(
            bindings,
            inner,
            predicates,
            &domain.keys,
            &keys,
            &mut ctx.query,
        );
        (rows, keys)
    };
    let query = &mut ctx.query;
    let rebase = column_rewrite(&domain.keys, &match_keys);
    aggregate.input = rows;
    aggregate.keys.extend(key_exprs(&match_keys, query));
    let mut count_defaults = Vec::new();
    for (column, expr) in &mut aggregate.aggregates {
        if let AggregateExpr::Func { arg, .. } = expr {
            *arg = rebase.rewrite_expr(*arg, query);
        }
        if scalar && is_count_aggregate(expr) {
            let raw = fresh_column(*column, query);
            count_defaults.push((*column, raw));
            *column = raw;
        }
    }
    let grouped = OperatorData::Aggregation(aggregate).add(query);
    let (repaired, keys) = if scalar {
        let (seed, seed_keys) = domain.representatives(query);
        let on = binding_identity(&seed_keys, &match_keys, query);
        let seeded = OperatorData::Join(Join {
            execution: crate::Execution::Logical,
            join_type: JoinType::LeftOuter,
            on,
            outer: seed,
            inner: grouped,
        })
        .add(query);
        // The null-extended join row supplies NULL for SUM/AVG/MIN/MAX. Only COUNT
        // has a non-NULL empty-input value. Repair it before any Map or HAVING runs.
        let computations: Vec<_> = count_defaults
            .into_iter()
            .map(|(column, raw)| {
                let value = ExprData::ColumnRef(raw).add(query);
                let default = ExprData::Literal(zero(column, query).expect("validated COUNT type"))
                    .add(query);
                let expr = ExprData::ScalarFunction {
                    function: ScalarFunction::Coalesce,
                    args: vec![value, default],
                }
                .add(query);
                (column, expr)
            })
            .collect();
        let repaired = if computations.is_empty() {
            seeded
        } else {
            OperatorData::Map(Map {
                execution: crate::Execution::Logical,
                computations,
                input: seeded,
            })
            .add(query)
        };
        (repaired, seed_keys)
    } else {
        (grouped, match_keys)
    };

    Ok(Some((repaired, keys)))
}

fn filtered_input(mut input: Operator, query: &QueryContext) -> Option<(Operator, Vec<Expr>)> {
    let mut predicates = Vec::new();
    while let OperatorData::Selection(selection) = input.get(query) {
        if !Evaluation::Repeat.expr(selection.predicate, query) {
            return None;
        }
        predicates.push(selection.predicate);
        input = selection.input;
    }
    Some((input, predicates))
}

fn join_matches(
    outer: Operator,
    inner: Operator,
    predicates: Vec<Expr>,
    keys: &[Column],
    reps: &[Column],
    query: &mut QueryContext,
) -> Operator {
    let predicate = make_and(predicates, query);
    OperatorData::Join(Join {
        execution: crate::Execution::Logical,
        join_type: JoinType::Inner,
        on: column_rewrite(keys, reps).rewrite_expr(predicate, query),
        outer,
        inner,
    })
    .add(query)
}

fn nested_matches(
    base: Operator,
    mut filters: Vec<Expr>,
    rhs: Operator,
    nested: Aggregation,
    domain: &BindingDomain,
    mut levels: Vec<Expr>,
    ctx: &mut OptimizerContext,
) -> OptimizeResult<Option<(Operator, Vec<Column>)>> {
    if let Some(adjacent) = levels.pop() {
        let value = nested.aggregates[0].0;
        let mut consumers = Vec::new();
        for expr in split_conjuncts(adjacent, &ctx.query) {
            if Evaluation::Skip.expr(expr, &ctx.query)
                && crate::expr_used_columns(&ctx.query, &mut ctx.analyses, expr)
                    .is_ok_and(|used| !used.contains(&value))
            {
                filters.push(expr);
            } else {
                consumers.push(expr);
            }
        }
        if !consumers.is_empty() {
            levels.push(make_and(consumers, &mut ctx.query));
        }
    }
    let (parent, keys) = domain.representatives(&mut ctx.query);
    let left = join_matches(parent, base, filters, &domain.keys, &keys, &mut ctx.query);
    if !closed_tree(left, ctx)? {
        return Ok(None);
    }
    let refs = free_columns_for(ctx, rhs)?;
    if refs.is_empty()
        || !refs
            .iter()
            .all(|col| identity_type(&col.get(&ctx.query).ty))
    {
        return Ok(None);
    }
    let rebase = column_rewrite(&domain.keys, &keys);
    let sources: Vec<_> = refs
        .iter()
        .map(|col| rebase.repr.get(col).copied().unwrap_or(*col))
        .collect();
    let available = available_columns_for(ctx, left)?;
    if !sources.iter().all(|col| available.contains(col)) {
        return Ok(None);
    }
    // Deduplicate only the scalar's inputs. The parent aggregate must see every left row.
    let effective = BindingDomain::new(left, refs, sources, &mut ctx.query);
    let Some((result, result_keys)) = partition(nested, &effective, Partition::Nested, ctx)? else {
        return Ok(None);
    };
    let query = &mut ctx.query;
    // Restore the scalar before applying its consumer's filter. Only binding
    // identity belongs in the Single replacement's join condition.
    let mut rows = OperatorData::Join(Join {
        execution: crate::Execution::Logical,
        join_type: JoinType::LeftOuter,
        outer: left,
        inner: result,
        on: binding_identity(&effective.sources, &result_keys, query),
    })
    .add(query);
    for predicate in levels.into_iter().rev() {
        rows = OperatorData::Selection(crate::Selection {
            execution: crate::Execution::Logical,
            input: rows,
            predicate: rebase.rewrite_expr(predicate, query),
        })
        .add(query);
    }
    Ok(Some((rows, keys)))
}

fn closed_tree(op: Operator, ctx: &mut OptimizerContext) -> OptimizeResult<bool> {
    if !free_columns_for(ctx, op)?.is_empty() {
        return Ok(false);
    }
    for input in op.get(&ctx.query).inputs() {
        if !closed_tree(input, ctx)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn column_rewrite(keys: &[Column], reps: &[Column]) -> ColumnRewrite {
    ColumnRewrite {
        repr: keys.iter().copied().zip(reps.iter().copied()).collect(),
    }
}

fn key_exprs(keys: &[Column], query: &mut QueryContext) -> Vec<Expr> {
    keys.iter()
        .map(|col| ExprData::ColumnRef(*col).add(query))
        .collect()
}

fn binding_identity(left: &[Column], right: &[Column], query: &mut QueryContext) -> Expr {
    let eqs = left
        .iter()
        .zip(right)
        .map(|(l, r)| build_null_safe_eq(*l, *r, query))
        .collect();
    make_and(eqs, query)
}

fn fresh_column(old: Column, query: &mut QueryContext) -> Column {
    let name = (query.column_count()..)
        .map(|i| format!("__optd_binding_{i}"))
        .find(|name| query.columns.iter().all(|column| column.name != *name))
        .expect("fresh binding name");
    ColumnData::new(name, old.get(query).ty.clone()).add(query)
}

// Do not deduplicate types whose equal keys can remain observably different (e.g. signed zero).
fn identity_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    )
}

fn direct_equalities<'a>(
    key: Column,
    predicates: &'a [Expr],
    query: &'a QueryContext,
) -> impl Iterator<Item = (BinaryOp, Column)> + 'a {
    predicates
        .iter()
        .flat_map(|predicate| split_conjuncts(*predicate, query))
        .filter_map(move |expr| {
            let ExprData::Binary {
                op: op @ (BinaryOp::Eq | BinaryOp::IsNotDistinctFrom),
                left,
                right,
            } = expr.get(query)
            else {
                return None;
            };
            let (ExprData::ColumnRef(left), ExprData::ColumnRef(right)) =
                (left.get(query), right.get(query))
            else {
                return None;
            };
            if left.get(query).ty != right.get(query).ty {
                return None;
            }
            if *left == key {
                Some((*op, *right))
            } else if *right == key {
                Some((*op, *left))
            } else {
                None
            }
        })
}

fn local_representatives(
    domain: &BindingDomain,
    columns: &[Column],
    predicates: &[Expr],
    query: &QueryContext,
) -> Option<Vec<Column>> {
    let mut reps = Vec::new();
    for key in &domain.keys {
        let (_, rep) = direct_equalities(*key, predicates, query)
            .find(|(op, column)| *op == BinaryOp::Eq && columns.contains(column))?;
        if reps.contains(&rep) {
            return None;
        }
        reps.push(rep);
    }
    Some(reps)
}

fn zero(column: Column, query: &QueryContext) -> Option<ScalarValue> {
    match column.get(query).ty {
        DataType::Int64 => Some(ScalarValue::Int64(0)),
        DataType::Int32 => Some(ScalarValue::Int32(0)),
        _ => None,
    }
}
