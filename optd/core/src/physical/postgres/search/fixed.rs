//! Visit the fixed logical tree in input order, requesting complete streams where needed.

use super::{
    Candidate, Frontier, Invocation, JoinType, ProbeRequest, Search, SearchError, SearchResult,
};
use crate::physical::{CostError, JoinMethod};
use crate::{AvailableColumns, Join, Operator, OperatorData};

impl Search<'_> {
    // Only omit an output prefix, never a filter, alias boundary or join input.
    // The wrapper that caused the full search to fail must be in that prefix.
    pub(super) fn join_below(&self, mut root: Operator, failed: Operator) -> Option<Operator> {
        let mut omitted_failure = false;
        loop {
            if self.query.subqueries(root).next().is_some() {
                return None;
            }
            let input = match root.get(self.query) {
                OperatorData::Output(op) => op.input,
                OperatorData::Projection(op) => op.input,
                OperatorData::Map(op) => op.input,
                OperatorData::Aggregation(op) => op.input,
                OperatorData::Sort(op) => op.input,
                OperatorData::Limit(op) => op.input,
                OperatorData::Join(op) if op.join_type == JoinType::Inner && omitted_failure => {
                    return Some(root);
                }
                _ => return None,
            };
            omitted_failure |= root == failed;
            root = input;
        }
    }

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
            OperatorData::Aggregation(_) | OperatorData::Sort(_) | OperatorData::Limit(_) => {
                return Err(SearchError::UnsupportedWrapper {
                    at: logical,
                    reason: format!("fixed-tree search at {logical}"),
                });
            }
            _ => {
                return Err(
                    CostError::Unsupported(format!("fixed-tree search at {logical}")).into(),
                );
            }
        };
        self.wrapper_candidates(logical, inputs, invocation)
            .map_err(|error| match error {
                SearchError::Cost(CostError::Unsupported(reason)) => {
                    SearchError::UnsupportedWrapper {
                        at: logical,
                        reason,
                    }
                }
                other => other,
            })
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
