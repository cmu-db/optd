//! Costed left-deep ordering for connected inner joins. No subset enumeration.
use super::{
    OptimizeError, OptimizeResult, Pass, PassResult, QueryPass,
    join_ordering::collect_join_group_roots, materialize_reachable_rewrites,
    predicate_pushdown::split_conjuncts,
};
use crate::{
    AvailableColumns, Execution, ExprData, Join, JoinType, NaryOp, Operator, OperatorData,
    OptimizerContext, Projection, expr_used_columns,
};

/// Start with the cheapest input and repeatedly add the cheapest connected input.
/// The fixed-tree physical search then only re-prices single inputs as inners.
/// Unlike DPhyp this does not optimize over bushy trees or use a fixed-width node set.
#[derive(Default)]
pub struct GreedyJoinOrdering {
    last_run: Option<(usize, u64)>,
}

impl Pass for GreedyJoinOrdering {
    fn name(&self) -> &'static str {
        "GreedyJoinOrdering"
    }
}

impl QueryPass for GreedyJoinOrdering {
    fn run(&mut self, ctx: &mut OptimizerContext) -> OptimizeResult<PassResult> {
        let key = (&ctx.query as *const _ as usize, ctx.optimizer_run_id);
        if self.last_run == Some(key) {
            return Ok(PassResult::Unchanged);
        }
        let Some(root) = ctx.query.root() else {
            return Ok(PassResult::Unchanged);
        };
        let groups = collect_join_group_roots(&ctx.query, root);
        if groups.is_empty() {
            return Ok(PassResult::Unchanged);
        }
        self.last_run = Some(key);
        for group in groups {
            let replacement = order(group, ctx)?;
            ctx.rewrites.replace(group, replacement);
        }
        materialize_reachable_rewrites(root, ctx);
        Ok(PassResult::Changed)
    }
}

fn error(message: impl ToString) -> OptimizeError {
    OptimizeError::PassError {
        pass: "GreedyJoinOrdering",
        message: message.to_string(),
    }
}

fn order(root: Operator, ctx: &mut OptimizerContext) -> OptimizeResult<Operator> {
    let query = &mut ctx.query;
    let ordered = ctx
        .analyses
        .get::<AvailableColumns>(query, root)
        .map_err(error)?;
    let mut pending = vec![root];
    let mut inputs = Vec::new();
    let mut predicates = Vec::new();
    while let Some(op) = pending.pop() {
        match op.get(query) {
            OperatorData::Join(join) if join.join_type == JoinType::Inner => {
                pending.extend([join.inner, join.outer]);
                for expr in split_conjuncts(join.on, query) {
                    let columns =
                        expr_used_columns(query, &mut ctx.analyses, expr).map_err(error)?;
                    predicates.push((expr, columns));
                }
            }
            OperatorData::Join(_) => return Err(error("only inner joins can be reordered")),
            OperatorData::CrossProduct(cp) => pending.extend([cp.inner, cp.outer]),
            _ => {
                let columns = ctx
                    .analyses
                    .get::<AvailableColumns>(query, op)
                    .map_err(error)?;
                inputs.push((op, columns, op.total_cost(query, &mut ctx.analyses)?));
            }
        }
    }
    let seed = inputs
        .iter()
        .enumerate()
        .min_by(|(_, a), (_, b)| a.2.total_cmp(&b.2))
        .unwrap()
        .0;
    let (mut outer, mut available, _) = inputs.remove(seed);
    while !inputs.is_empty() {
        let mut best = None;
        for (i, (inner, columns, cost)) in inputs.iter().enumerate() {
            // Attach every newly evaluable conjunct exactly once, including residuals.
            let mut connected = false;
            let mut exprs = Vec::new();
            for (expr, used) in &predicates {
                if used
                    .iter()
                    .all(|c| available.contains(c) || columns.contains(c))
                {
                    connected |= used.iter().any(|c| available.contains(c))
                        && used.iter().any(|c| columns.contains(c));
                    exprs.push(*expr);
                }
            }
            if !connected {
                continue;
            }
            let on = match exprs.as_slice() {
                [expr] => *expr,
                _ => ExprData::Nary {
                    op: NaryOp::And,
                    exprs,
                }
                .add(query),
            };
            let candidate = OperatorData::Join(Join {
                execution: Execution::Logical,
                join_type: JoinType::Inner,
                outer,
                inner: *inner,
                on,
            })
            .add(query);
            // The outer cost is common to every candidate at this step.
            let total = cost + candidate.operator_cost(query, &mut ctx.analyses)?;
            if best.is_none_or(|(_, _, prior)| total.total_cmp(&prior).is_lt()) {
                best = Some((i, candidate, total));
            }
        }
        let (index, winner, _) = best.ok_or_else(|| error("no connected inner join extension"))?;
        outer = winner;
        available.extend(inputs.remove(index).1);
        predicates.retain(|(_, used)| !used.iter().all(|c| available.contains(c)));
    }
    if !predicates.is_empty() {
        return Err(error("unbound join predicate"));
    }
    if available != ordered {
        outer = OperatorData::Projection(Projection {
            execution: Execution::Logical,
            columns: ordered,
            input: outer,
        })
        .add(query);
    }
    Ok(outer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BinaryOp, ColumnData, PassManager, QueryContext, Scan, TableRef};
    use arrow_schema::DataType;

    #[test]
    fn orders_a_right_deep_chain_beyond_the_hypergraph_mask() {
        let mut query = QueryContext::new();
        let leaf = |i: usize, query: &mut QueryContext| {
            let column = ColumnData::new(format!("key_{i}"), DataType::Int64).add(query);
            let scan = OperatorData::Scan(Scan {
                execution: Execution::Logical,
                table: TableRef::bare(format!("t{i}")),
                columns: vec![column],
            })
            .add(query);
            (scan, ExprData::ColumnRef(column).add(query))
        };
        let (mut root, mut last) = leaf(0, &mut query);
        let mut predicates = Vec::new();
        for i in 1..65 {
            let (outer, key) = leaf(i, &mut query);
            let on = ExprData::Binary {
                op: BinaryOp::Eq,
                left: key,
                right: last,
            }
            .add(&mut query);
            predicates.push(on);
            root = OperatorData::Join(Join {
                execution: Execution::Logical,
                join_type: JoinType::Inner,
                outer,
                inner: root,
                on,
            })
            .add(&mut query);
            last = key;
        }
        query.set_root(root);
        let mut ctx = crate::test_optimizer_context(query);
        let mut manager = PassManager::new();
        manager.add_pass(GreedyJoinOrdering::default());
        manager.run(&mut ctx).unwrap();
        let mut current = ctx.query.root().unwrap();
        while let OperatorData::Join(join) = current.get(&ctx.query) {
            assert!(matches!(join.inner.get(&ctx.query), OperatorData::Scan(_)));
            let index = predicates.iter().position(|expr| *expr == join.on).unwrap();
            predicates.swap_remove(index);
            current = join.outer;
        }
        assert!(predicates.is_empty());
    }
}
