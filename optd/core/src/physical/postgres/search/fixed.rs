//! Visit the fixed logical tree in input order, requesting complete streams where needed.

use super::{Candidate, Frontier, Invocation, JoinType, ProbeRequest, Search, SearchResult};
use crate::physical::{CostError, JoinMethod};
use crate::{AvailableColumns, Join, Operator, OperatorData};

impl Search<'_> {
    pub(super) fn complete(
        &mut self,
        logical: Operator,
        invocation: Invocation,
    ) -> SearchResult<Vec<Candidate>> {
        self.candidates(logical, invocation)?
            .into_iter()
            .map(|candidate| self.ensure_complete(logical, candidate, invocation))
            .collect()
    }

    // Keep row-local wrappers below Gather. Output, joins and plain aggregates
    // consume complete streams, even with one worker and no participating leader.
    fn candidates(
        &mut self,
        logical: Operator,
        invocation: Invocation,
    ) -> SearchResult<Vec<Candidate>> {
        if self.query.subqueries(logical).next().is_some() {
            return Err(CostError::Unsupported("subquery expression".into()).into());
        }
        let inputs = match logical.get(self.query) {
            OperatorData::Scan(scan) => return self.scans(logical, scan.clone(), invocation),
            OperatorData::Join(join) if join.join_type == JoinType::Inner => {
                return self.joins(logical, join.clone(), invocation);
            }
            OperatorData::Selection(s) => self.candidates(s.input, invocation)?,
            OperatorData::Projection(p) => self.candidates(p.input, invocation)?,
            OperatorData::Map(m) => self.candidates(m.input, invocation)?,
            OperatorData::Rename(r) => self.candidates(r.input, invocation)?,
            OperatorData::Output(o) => self.complete(o.input, invocation)?,
            OperatorData::Aggregation(a) if a.keys.is_empty() => {
                self.complete(a.input, invocation)?
            }
            _ => {
                return Err(
                    CostError::Unsupported(format!("fixed-tree search at {logical}")).into(),
                );
            }
        };
        self.wrapper_candidates(logical, inputs, invocation)
    }

    fn join_inputs(
        &mut self,
        logical: Operator,
        invocation: Invocation,
        probe: Option<ProbeRequest<'_>>,
    ) -> SearchResult<Vec<Candidate>> {
        let mut inputs = self.complete(logical, invocation)?;
        if let Some(request) = probe {
            self.add_probes(logical, request, invocation, &mut inputs)?;
        }
        let mut frontier = Frontier::default();
        for candidate in inputs {
            frontier.insert(candidate);
        }
        Ok(frontier.survivors)
    }

    fn joins(
        &mut self,
        logical: Operator,
        join: Join,
        invocation: Invocation,
    ) -> SearchResult<Vec<Candidate>> {
        let methods = self.join_methods(&join)?;
        let mut candidates = Vec::new();
        let outer_columns = self
            .analyses
            .get::<AvailableColumns>(self.query, join.outer)?;
        for outer in self.join_inputs(join.outer, invocation, None)? {
            let outer_rows = outer.estimate.rows;
            let outer = self.append(outer);
            for method in &methods {
                let inner_invocation = invocation.for_inner(method, outer_rows);
                let probe =
                    matches!(method, JoinMethod::NestedLoop).then_some(ProbeRequest::NestedLoop {
                        on: join.on,
                        outer_columns: &outer_columns,
                    });
                for inner in self.join_inputs(join.inner, inner_invocation, probe)? {
                    let inner = self.append(inner);
                    candidates
                        .push(self.implement_join(logical, method, outer, inner, invocation)?);
                }
            }
        }
        Ok(candidates)
    }
}
