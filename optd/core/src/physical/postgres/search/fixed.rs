//! Enumerate the directed splits and stream requirements of the fixed logical tree.

use super::{Candidate, JoinType, Search, SearchResult};
use crate::physical::{CostError, JoinMethod};
use crate::{Join, Operator, OperatorData};

impl Search<'_> {
    pub(super) fn complete(
        &mut self,
        logical: Operator,
        loops: f64,
    ) -> SearchResult<Vec<Candidate>> {
        self.paths(logical, loops)?
            .into_iter()
            .map(|path| self.ensure_complete(logical, path, loops))
            .collect()
    }

    // Keep row-local wrappers below Gather. Output, joins and plain aggregates
    // consume complete streams, even with one worker and no participating leader.
    fn paths(&mut self, logical: Operator, loops: f64) -> SearchResult<Vec<Candidate>> {
        if self.query.subqueries(logical).next().is_some() {
            return Err(CostError::Unsupported("subquery expression".into()).into());
        }
        let paths = match logical.get(self.query) {
            OperatorData::Scan(scan) => return self.scans(logical, scan.clone(), loops),
            OperatorData::Join(join) if join.join_type == JoinType::Inner => {
                return self.joins(logical, join.clone(), loops);
            }
            OperatorData::Selection(s) => {
                let (input, predicate) = (s.input, s.predicate);
                let mut paths = self.paths(input, loops)?;
                if let OperatorData::Scan(scan) = input.get(self.query) {
                    self.add_probes(input, scan.clone(), predicate, loops, &mut paths)?;
                }
                paths
            }
            OperatorData::Projection(p) => self.paths(p.input, loops)?,
            OperatorData::Map(m) => self.paths(m.input, loops)?,
            OperatorData::Rename(r) => self.paths(r.input, loops)?,
            OperatorData::Output(o) => self.complete(o.input, loops)?,
            OperatorData::Aggregation(a) if a.keys.is_empty() => self.complete(a.input, loops)?,
            _ => {
                return Err(
                    CostError::Unsupported(format!("fixed-tree search at {logical}")).into(),
                );
            }
        };
        paths
            .into_iter()
            .map(|path| self.implement_wrapper(logical, path, loops))
            .collect()
    }

    fn join_inputs(&mut self, logical: Operator, loops: f64) -> SearchResult<Vec<Candidate>> {
        let mut frontier: Vec<Candidate> = Vec::new();
        for path in self.complete(logical, loops)? {
            if !frontier.iter().any(|p| p.dominates(&path)) {
                frontier.retain(|p| !path.dominates(p));
                frontier.push(path);
            }
        }
        Ok(frontier)
    }

    fn joins(&mut self, logical: Operator, join: Join, loops: f64) -> SearchResult<Vec<Candidate>> {
        let methods = self.join_methods(&join)?;
        let mut paths = Vec::new();
        for outer_path in self.join_inputs(join.outer, loops)? {
            let probes = loops * outer_path.estimate.rows;
            let outer = self.append(outer_path);
            for method in &methods {
                let inner_loops = match method {
                    JoinMethod::NestedLoop => probes,
                    JoinMethod::Hash { .. } => loops,
                };
                for inner_path in self.join_inputs(join.inner, inner_loops)? {
                    let inner = self.append(inner_path);
                    paths.push(self.implement_join(logical, method, outer, inner, loops)?);
                }
            }
        }
        Ok(paths)
    }
}
