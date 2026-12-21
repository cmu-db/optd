use super::*;
use crate::ColumnNullability;

pub(super) fn fold(op: Operator, ctx: &mut OptimizerContext) -> Option<Rewrite> {
    use JoinType::*;
    let q = &ctx.query;
    let empty =
        |input: Operator| matches!(input.get(q), OperatorData::ConstScan(s) if s.rows.is_empty());
    let safe = Evaluation::Skip;
    let proven = match op.get(q) {
        OperatorData::Selection(s) => {
            let columns = ctx.analyses.get::<AvailableColumns>(q, s.input).ok()?;
            (empty(s.input) || bounds::contradictory(s.predicate, &columns, q)) && safe.input(op, q)
        }
        OperatorData::Projection(p) => empty(p.input),
        OperatorData::Rename(r) => empty(r.input),
        OperatorData::Map(m) => empty(m.input) && safe.input(op, q),
        OperatorData::Sort(s) => empty(s.input) && safe.input(op, q),
        OperatorData::Limit(l) => empty(l.input),
        OperatorData::Aggregation(a) => {
            !a.keys.is_empty()
                && empty(a.input)
                && a.keys.iter().all(|k| safe.expr(*k, q))
                && a.aggregates.iter().all(|(_, agg)| safe.aggregate(agg, q))
        }
        OperatorData::CrossProduct(p) => (empty(p.outer) || empty(p.inner)) && safe.input(op, q),
        OperatorData::Join(j) => {
            let left = empty(j.outer);
            let right = empty(j.inner);
            if !left && !right {
                return None;
            }
            // A retained outer join already has no matches. Do not reintroduce
            // an inferred selection on its empty input on the next iteration.
            if !safe.input(op, q) {
                return Some(Rewrite::Keep);
            }
            match j.join_type {
                Inner | LeftSemi => true,
                LeftAnti if right => return Some(Rewrite::Replace(j.outer)),
                LeftAnti | LeftOuter if left => true,
                RightOuter if right => true,
                FullOuter if left && right => true,
                _ => return Some(Rewrite::Keep),
            }
        }
        _ => false,
    };
    if !proven {
        return None;
    }
    let columns = ctx.analyses.get::<AvailableColumns>(q, op).ok()?;
    // A filter preserves its input schema even if it rejects every NULL.
    let schema_source = match op.get(q) {
        OperatorData::Selection(s) => s.input,
        _ => op,
    };
    let non_null = ctx
        .analyses
        .get::<ColumnNullability>(q, schema_source)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(c, nullable)| (!nullable).then_some(c))
        .collect();
    Some(Rewrite::Replace(
        ctx.query.add_empty_scan(columns, non_null),
    ))
}
