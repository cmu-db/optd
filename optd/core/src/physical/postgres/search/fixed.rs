//! Visit the fixed logical tree in input order, requesting complete streams where needed.

use super::{
    Candidate, CandidateOperator, Frontier, Invocation, JoinType, ProbeRequest, Search,
    SearchError, SearchResult,
};
use crate::physical::{CostError, JoinMethod};
use crate::{AvailableColumns, Execution, Join, Operator, OperatorData, Projection};
use std::num::NonZeroUsize;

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
        let mut reverse_outers = Vec::new();
        for (ordinal, outer) in self
            .join_inputs(join.outer, invocation, None)?
            .into_iter()
            .enumerate()
        {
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
                    // The first hash build already uses the reversed outer's invocation.
                    if self.bidirectional_index_probes
                        && ordinal == 0
                        && matches!(method, JoinMethod::Hash { .. })
                    {
                        reverse_outers.push(inner);
                    }
                    candidates
                        .push(self.implement_join(logical, method, outer, inner, invocation)?);
                }
            }
        }
        if self.bidirectional_index_probes {
            self.reverse_probes(logical, &join, invocation, &reverse_outers, &mut candidates)?;
        }
        Ok(candidates)
    }

    fn reverse_probes(
        &mut self,
        logical: Operator,
        join: &Join,
        invocation: Invocation,
        outers: &[Operator],
        candidates: &mut Vec<Candidate>,
    ) -> SearchResult<()> {
        let bindings = self
            .analyses
            .get::<AvailableColumns>(self.query, join.inner)?;
        let Some(paths) = self.probe_paths(
            join.outer,
            &ProbeRequest::NestedLoop {
                on: join.on,
                outer_columns: &bindings,
            },
        ) else {
            return Ok(());
        };
        let mut columns = self
            .analyses
            .get::<AvailableColumns>(self.query, join.outer)?;
        columns.extend(&bindings);
        let method = JoinMethod::NestedLoop;
        for &outer in outers {
            let inner_invocation = invocation.for_inner(&method, self.estimate(outer)?.rows);
            let mut probes = Vec::new();
            self.price_probes(&paths, inner_invocation, &bindings, &mut probes)?;
            for probe in probes {
                let inner = self.append(probe);
                let reversed = self.implement_join(logical, &method, outer, inner, invocation)?;
                let projection = OperatorData::Projection(Projection {
                    execution: Execution::Physical {
                        method: (),
                        parallelism: NonZeroUsize::MIN,
                    },
                    columns: columns.clone(),
                    input: self.append(reversed),
                });
                let candidate = self.price(logical, projection, invocation, &[])?;
                let CandidateOperator::Stored(op) = &candidate.operator else {
                    unreachable!("bidirectional search prices stored operators");
                };
                self.query.mark_reversed_probe_projection(*op);
                candidates.push(candidate);
            }
        }
        Ok(())
    }
}
