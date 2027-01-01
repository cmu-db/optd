use super::super::equalities;
use super::{
    AvailableColumns, Candidate, Execution, Invocation, Join, JoinMethod, JoinType, Operator,
    OperatorData, ProbeRequest, Search, SearchResult,
};
use crate::optimize::predicate_pushdown::{make_and, split_conjuncts};
use crate::{ExprData, expr_used_columns};

impl Search<'_> {
    // D ⋈ (X hash P) -> (D hash X) loop P. Both hash inputs were priced
    // under the same invocation. Only P may acquire new outer bindings.
    pub(super) fn delay_probes(
        &mut self,
        logical: Operator,
        pairs: &[Operator],
        drivers: &[Operator],
        invocation: Invocation,
        candidates: &mut Vec<Candidate>,
    ) -> SearchResult<()> {
        let Some(&driver) = drivers.first() else {
            return Ok(());
        };
        let OperatorData::Join(parent) = logical.get(self.query).clone() else {
            unreachable!()
        };
        let output = self.analyses.get::<AvailableColumns>(self.query, logical)?;
        let bindings = self.analyses.get::<AvailableColumns>(self.query, driver)?;
        for &pair in pairs {
            let mut input = pair;
            while let OperatorData::Projection(p) = input.get(self.query) {
                input = p.input;
            }
            let OperatorData::Join(child) = input.get(self.query).clone() else {
                continue;
            };
            if child.join_type != JoinType::Inner
                || !matches!(
                    child.execution,
                    Execution::Physical {
                        method: JoinMethod::Hash { .. },
                        ..
                    }
                )
                || self
                    .analyses
                    .get::<AvailableColumns>(self.query, input)?
                    .iter()
                    .any(|c| bindings.contains(c))
            {
                continue;
            }
            for (lookup, other) in [(child.inner, child.outer), (child.outer, child.inner)] {
                let left = self.analyses.get::<AvailableColumns>(self.query, other)?;
                let Some(paths) = self.probe_paths(
                    lookup,
                    &ProbeRequest::NestedLoop {
                        on: child.on,
                        outer_columns: &left,
                    },
                ) else {
                    continue;
                };
                let mut columns = left.clone();
                columns.extend(&bindings);
                let mut early = Vec::new();
                let mut late = vec![child.on];
                for term in split_conjuncts(parent.on, self.query) {
                    let used = expr_used_columns(self.query, self.analyses, term)?;
                    if used.iter().all(|c| columns.contains(c)) {
                        early.push(term);
                    } else {
                        late.push(term);
                    }
                }
                if early.is_empty() {
                    continue;
                }
                let on = make_and(early, self.query);
                if !equalities(self.query, on).any(|(_, l, r)| {
                    let (ExprData::ColumnRef(a), ExprData::ColumnRef(b)) =
                        (l.get(self.query), r.get(self.query))
                    else {
                        return false;
                    };
                    a.get(self.query).ty == b.get(self.query).ty
                        && ((left.contains(a) && bindings.contains(b))
                            || (left.contains(b) && bindings.contains(a)))
                }) {
                    continue;
                }
                let final_on = make_and(late, self.query);
                for &driver in drivers {
                    for (outer, inner) in [(driver, other), (other, driver)] {
                        let first = Join {
                            on,
                            outer,
                            inner,
                            ..parent.clone()
                        };
                        let [hash, _] = self.join_methods(&first)?;
                        let root = OperatorData::Join(first).add(self.query);
                        let mid = self.implement_join(root, &hash, outer, inner, invocation)?;
                        let rows = mid.estimate.rows;
                        let mid = self.append(mid);
                        let last = OperatorData::Join(Join {
                            on: final_on,
                            outer: mid,
                            inner: lookup,
                            ..parent.clone()
                        })
                        .add(self.query);
                        let mut probes = Vec::new();
                        let method = JoinMethod::NestedLoop;
                        self.price_probes(
                            &paths,
                            invocation.for_inner(&method, rows),
                            &left,
                            &mut probes,
                        )?;
                        for probe in probes {
                            let inner = self.append(probe);
                            let joined =
                                self.implement_join(last, &method, mid, inner, invocation)?;
                            candidates
                                .push(self.restore_columns(logical, joined, &output, invocation)?);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
