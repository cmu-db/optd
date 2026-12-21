use super::*;

// LogicalFacts merges null-safe equivalences and stores ranges as f64. Keep
// the original typed literal for both placement and exact comparisons.
#[derive(Clone, PartialEq)]
struct Bound {
    op: BinaryOp,
    literal: ScalarValue,
}

impl Bound {
    fn parse(expr: Expr, q: &QueryContext) -> Option<(Column, Self)> {
        use BinaryOp::*;
        let ExprData::Binary { op, left, right } = expr.get(q) else {
            return None;
        };
        let (column, literal, op) = match (left.get(q), right.get(q)) {
            (ExprData::ColumnRef(c), ExprData::Literal(v))
                if matches!(op, Eq | Lt | LtEq | Gt | GtEq) =>
            {
                (*c, v, *op)
            }
            (ExprData::Literal(v), ExprData::ColumnRef(c)) => (
                *c,
                v,
                match op {
                    Eq => Eq,
                    Lt => Gt,
                    LtEq => GtEq,
                    Gt => Lt,
                    GtEq => LtEq,
                    _ => return None,
                },
            ),
            _ => return None,
        };
        if !matches!(
            literal,
            ScalarValue::Int32(_) | ScalarValue::Int64(_) | ScalarValue::Date32(_)
        ) || q.column(column).ty != literal.data_type()
        {
            return None;
        }
        Some((
            column,
            Self {
                op,
                literal: literal.clone(),
            },
        ))
    }

    fn expression(&self, column: Column, q: &mut QueryContext) -> Expr {
        let left = ExprData::ColumnRef(column).add(q);
        let right = ExprData::Literal(self.literal.clone()).add(q);
        ExprData::Binary {
            op: self.op,
            left,
            right,
        }
        .add(q)
    }
}

pub(super) fn contradictory(predicate: Expr, columns: &[Column], q: &QueryContext) -> bool {
    use BinaryOp::*;
    use arrow_schema::DataType;
    let mut ranges = std::collections::HashMap::new();
    for term in split_conjuncts(predicate, q) {
        if matches!(
            term.get(q),
            ExprData::Literal(
                ScalarValue::Boolean(false) | ScalarValue::Null(DataType::Boolean | DataType::Null)
            )
        ) {
            return true;
        }
        let Some((column, bound)) = Bound::parse(term, q) else {
            continue;
        };
        if !columns.contains(&column) {
            continue;
        }
        // Widen before taking the successor or predecessor of an open bound.
        let (value, min, max) = match bound.literal {
            ScalarValue::Int32(v) | ScalarValue::Date32(v) => {
                (i128::from(v), i128::from(i32::MIN), i128::from(i32::MAX))
            }
            ScalarValue::Int64(v) => (i128::from(v), i128::from(i64::MIN), i128::from(i64::MAX)),
            _ => continue,
        };
        let (low, high) = ranges.entry(column).or_insert((min, max));
        match bound.op {
            Eq => {
                *low = (*low).max(value);
                *high = (*high).min(value);
            }
            Gt | GtEq => *low = (*low).max(value + i128::from(bound.op == Gt)),
            Lt | LtEq => *high = (*high).min(value - i128::from(bound.op == Lt)),
            _ => continue,
        }
        if *low > *high {
            return true;
        }
    }
    false
}

// Follow only paths where the child constraint remains true for every output
// row. In particular, never pull a bound up from a null-extended input.
fn known(
    mut input: Operator,
    mut column: Column,
    ctx: &mut OptimizerContext,
) -> (Column, Vec<Bound>) {
    let q = &ctx.query;
    let mut bounds: Vec<(Column, Bound)> = Vec::new();
    loop {
        input = match input.get(q) {
            OperatorData::Selection(s) => {
                bounds.extend(
                    split_conjuncts(s.predicate, q)
                        .into_iter()
                        .filter_map(|term| Bound::parse(term, q)),
                );
                s.input
            }
            OperatorData::Projection(p) if p.columns.contains(&column) => p.input,
            OperatorData::Rename(r) => {
                let Some(&(_, source)) = r.defs.iter().find(|(c, _)| *c == column) else {
                    break;
                };
                if q.column(source).ty != q.column(column).ty {
                    break;
                }
                // A pending filter on a sibling alias may not yet have moved
                // through this rename in the top-down traversal.
                bounds.retain_mut(|(c, _)| {
                    let Some(&(_, original)) = r.defs.iter().find(|(alias, _)| alias == c) else {
                        return false;
                    };
                    if q.column(original).ty != q.column(*c).ty {
                        return false;
                    }
                    *c = original;
                    true
                });
                column = source;
                r.input
            }
            OperatorData::Join(_) | OperatorData::CrossProduct(_) => {
                let (outer, inner) = match input.get(q) {
                    OperatorData::Join(j) => (
                        can_push_outer(&j.join_type).then_some(j.outer),
                        can_push_inner(&j.join_type).then_some(j.inner),
                    ),
                    OperatorData::CrossProduct(p) => (Some(p.outer), Some(p.inner)),
                    _ => unreachable!(),
                };
                let Some(child) = [outer, inner].into_iter().flatten().find(|op| {
                    ctx.analyses
                        .get::<AvailableColumns>(q, *op)
                        .is_ok_and(|cols| cols.contains(&column))
                }) else {
                    break;
                };
                child
            }
            _ => break,
        };
    }
    (
        column,
        bounds
            .into_iter()
            .filter_map(|(c, b)| (c == column).then_some(b))
            .collect(),
    )
}

pub(super) fn infer(
    join: &crate::Join,
    left: &[Column],
    right: &[Column],
    ctx: &mut OptimizerContext,
) -> (Vec<Expr>, Vec<Expr>) {
    use JoinType::*;
    let mut filters = (Vec::new(), Vec::new());
    if !matches!(join.join_type, Inner | LeftOuter | RightOuter) {
        return filters;
    }
    let mut inferred = Vec::new();
    for term in split_conjuncts(join.on, &ctx.query) {
        let q = &ctx.query;
        let ExprData::Binary {
            op: BinaryOp::Eq,
            left: a,
            right: b,
        } = term.get(q)
        else {
            continue;
        };
        let (ExprData::ColumnRef(a), ExprData::ColumnRef(b)) = (a.get(q), b.get(q)) else {
            continue;
        };
        let exclusive =
            |a, b| left.contains(a) && !right.contains(a) && right.contains(b) && !left.contains(b);
        let (l, r) = if exclusive(a, b) {
            (*a, *b)
        } else if exclusive(b, a) {
            (*b, *a)
        } else {
            continue;
        };
        if q.column(l).ty != q.column(r).ty {
            continue;
        }
        let lb = known(join.outer, l, ctx);
        let rb = known(join.inner, r, ctx);
        for (skip, from, to, input, col, pending) in [
            (LeftOuter, &rb.1, &lb, join.outer, l, &mut filters.0),
            (RightOuter, &lb.1, &rb, join.inner, r, &mut filters.1),
        ] {
            if join.join_type == skip {
                continue;
            }
            for bound in from {
                let key = (input, to.0, bound.clone());
                if !to.1.contains(bound) && !inferred.contains(&key) {
                    inferred.push(key);
                    pending.push(bound.expression(col, &mut ctx.query));
                }
            }
        }
    }
    filters
}
