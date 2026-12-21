use super::*;
use crate::{Aggregation, Execution};

fn direct_keys(group: &Aggregation, q: &QueryContext) -> Option<Vec<Column>> {
    if group.keys.is_empty() || group.execution != Execution::Logical {
        return None;
    }
    group
        .keys
        .iter()
        .map(|key| match key.get(q) {
            ExprData::ColumnRef(c) => Some(*c),
            _ => None,
        })
        .collect()
}

pub(super) fn push(mut group: Aggregation, predicate: Expr, ctx: &mut OptimizerContext) -> Rewrite {
    let q = &ctx.query;
    let Some(keys) = direct_keys(&group, q) else {
        return Rewrite::Keep;
    };
    // A rejected group skips every aggregate argument and residual HAVING term.
    // Changing the input batches must also be safe, even under a parent LIMIT.
    let safe = Evaluation::Skip;
    if !safe.expr(predicate, q)
        || !group
            .aggregates
            .iter()
            .all(|(_, call)| safe.aggregate(call, q))
        || !safe.input(group.input, q)
    {
        return Rewrite::Keep;
    }
    let Ok(input) = ctx.analyses.get::<AvailableColumns>(q, group.input) else {
        return Rewrite::Keep;
    };
    if !keys.iter().all(|k| input.contains(k)) {
        return Rewrite::Keep;
    }
    let (push, keep): (Vec<_>, Vec<_>) =
        split_conjuncts(predicate, q).into_iter().partition(|term| {
            expr_used_columns(q, &mut ctx.analyses, *term)
                .is_ok_and(|used| !used.is_empty() && used.iter().all(|c| keys.contains(c)))
        });
    if push.is_empty() {
        return Rewrite::Keep;
    }
    group.input = wrap_selection(push, group.input, &mut ctx.query);
    let grouped = OperatorData::Aggregation(group).add(&mut ctx.query);
    Rewrite::Replace(wrap_selection(keep, grouped, &mut ctx.query))
}

pub(super) fn collapse(
    outer: &Aggregation,
    q: &QueryContext,
    analyses: &mut crate::AnalysisContext,
) -> Rewrite {
    if !outer.aggregates.is_empty() {
        return Rewrite::Keep;
    }
    let Some(keys) = direct_keys(outer, q) else {
        return Rewrite::Keep;
    };
    let input = match outer.input.get(q) {
        OperatorData::Projection(p) if p.columns == keys => p.input,
        _ => outer.input,
    };
    let OperatorData::Aggregation(inner) = input.get(q) else {
        return Rewrite::Keep;
    };
    // The inner group already emits one row per key tuple, including NULLs.
    if inner.aggregates.is_empty()
        && direct_keys(inner, q).as_ref() == Some(&keys)
        && Evaluation::Skip.input(inner.input, q)
        && analyses
            .get::<AvailableColumns>(q, inner.input)
            .is_ok_and(|cols| keys.iter().all(|k| cols.contains(k)))
    {
        Rewrite::Replace(outer.input)
    } else {
        Rewrite::Keep
    }
}
