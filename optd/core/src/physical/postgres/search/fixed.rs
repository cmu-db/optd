//! Visit the fixed logical tree in input order, requesting complete streams where needed.

use super::{Candidate, JoinType, Search, SearchResult};
use crate::physical::CostError;
use crate::{Join, Operator, OperatorData};

impl Search<'_> {
    pub(super) fn complete(
        &mut self,
        logical: Operator,
        loops: f64,
    ) -> SearchResult<Vec<Candidate>> {
        self.candidates(logical, loops)?
            .into_iter()
            .map(|candidate| self.ensure_complete(logical, candidate, loops))
            .collect()
    }

    // Keep row-local wrappers below Gather. Output, joins and plain aggregates
    // consume complete streams, even with one worker and no participating leader.
    fn candidates(&mut self, logical: Operator, loops: f64) -> SearchResult<Vec<Candidate>> {
        if self.query.subqueries(logical).next().is_some() {
            return Err(CostError::Unsupported("subquery expression".into()).into());
        }
        let inputs = match logical.get(self.query) {
            OperatorData::Scan(scan) => return self.scans(logical, scan.clone(), loops),
            OperatorData::Join(join) if join.join_type == JoinType::Inner => {
                return self.joins(logical, join.clone(), loops);
            }
            OperatorData::Selection(s) => self.candidates(s.input, loops)?,
            OperatorData::Projection(p) => self.candidates(p.input, loops)?,
            OperatorData::Map(m) => self.candidates(m.input, loops)?,
            OperatorData::Rename(r) => self.candidates(r.input, loops)?,
            OperatorData::Output(o) => self.complete(o.input, loops)?,
            OperatorData::Aggregation(a) if a.keys.is_empty() => self.complete(a.input, loops)?,
            _ => {
                return Err(
                    CostError::Unsupported(format!("fixed-tree search at {logical}")).into(),
                );
            }
        };
        self.wrapper_candidates(logical, inputs, loops)
    }

    fn join_inputs(&mut self, logical: Operator, loops: f64) -> SearchResult<Vec<Candidate>> {
        let mut frontier: Vec<Candidate> = Vec::new();
        for candidate in self.complete(logical, loops)? {
            if !frontier.iter().any(|p| p.dominates(&candidate)) {
                frontier.retain(|p| !candidate.dominates(p));
                frontier.push(candidate);
            }
        }
        Ok(frontier)
    }

    fn joins(&mut self, logical: Operator, join: Join, loops: f64) -> SearchResult<Vec<Candidate>> {
        let methods = self.join_methods(&join)?;
        let mut candidates = Vec::new();
        for outer in self.join_inputs(join.outer, loops)? {
            let outer_rows = outer.estimate.rows;
            let outer = self.append(outer);
            for method in &methods {
                let inner_loops = method.inner_loops(loops, outer_rows);
                for inner in self.join_inputs(join.inner, inner_loops)? {
                    let inner = self.append(inner);
                    candidates.push(self.implement_join(logical, method, outer, inner, loops)?);
                }
            }
        }
        Ok(candidates)
    }
}
