use super::*;
use crate::physical::NodeEstimate;

struct PartialWork {
    workers: NonZeroUsize,
    cpu: f64,
    private_build: f64,
}

impl Search<'_> {
    // Compare only the exact reverse of the winning root hash. Changing a
    // frontier below this point could expose a different loop or index path.
    pub(in crate::physical::postgres::search) fn prefer_outer_degree(
        &mut self,
        candidates: &[Candidate],
        winner: usize,
        guard: &SharedBuildGuard,
        cap: NonZeroUsize,
    ) -> SearchResult<usize> {
        let baseline = &candidates[winner];
        let Some((join, estimate)) = self.root_hash(baseline) else {
            return Ok(winner);
        };
        let (outer, inner) = (join.outer, join.inner);
        let (Some(probe), Some(build)) = (
            self.partial_work(outer, guard)?,
            self.partial_work(inner, guard)?,
        ) else {
            return Ok(winner);
        };
        let current_workers = probe.workers.min(cap);
        let new_workers = build.workers.min(cap);
        if new_workers <= current_workers
            || self.has_uncertain_rescan(outer)?
            || self.has_uncertain_rescan(inner)?
        {
            return Ok(winner);
        }
        let pg = self.model.metadata();
        let score = |candidate: &Candidate, node: NodeEstimate, outer, inner, workers| {
            let cpu = self.hash_cpu(node, outer, inner, true)? + probe.cpu + build.cpu;
            let saved = cpu * (1.0 - 1.0 / pg.parallel_divisor(workers));
            let gather = pg.parallel_setup_cost + pg.parallel_tuple_cost * node.rows;
            let copies = workers.get() - usize::from(!pg.parallel_leader_participation);
            let extra = copies as f64 * (probe.private_build + build.private_build);
            Some(candidate.estimate.cost.first.total - (saved - gather - extra).max(0.0))
        };
        let Some(current) = score(baseline, estimate, outer, inner, current_workers) else {
            return Ok(winner);
        };
        for (index, candidate) in candidates.iter().enumerate() {
            if let Some((other, node)) = self.root_hash(candidate)
                && other.outer == inner
                && other.inner == outer
                && node.rows == estimate.rows
                && score(candidate, node, inner, outer, new_workers)
                    .is_some_and(|cost| cost < current)
            {
                return Ok(index);
            }
        }
        Ok(winner)
    }

    fn root_hash(&self, candidate: &Candidate) -> Option<(&Join, NodeEstimate)> {
        if !candidate.properties.worker_safe {
            return None;
        }
        let CandidateOperator::Stored(mut op) = candidate.operator else {
            return None;
        };
        let mut estimate = candidate.estimate;
        loop {
            op = match op.get(self.query) {
                OperatorData::Output(o) => o.input,
                OperatorData::Aggregation(a) => a.input,
                OperatorData::Projection(p) => p.input,
                OperatorData::Map(m) => m.input,
                OperatorData::Rename(r) => r.input,
                OperatorData::Selection(s) => s.input,
                OperatorData::Join(j)
                    if matches!(
                        j.execution,
                        Execution::Physical {
                            method: JoinMethod::Hash { .. },
                            ..
                        }
                    ) =>
                {
                    return Some((j, estimate));
                }
                _ => return None,
            };
            estimate = self.estimates[&op];
        }
    }

    // The run delta for a one-batch hash contains probe, bucket and residual
    // CPU only. Never divide a skew penalty, page charge or private build.
    fn hash_cpu(
        &self,
        node: NodeEstimate,
        outer: Operator,
        inner: Operator,
        shared: bool,
    ) -> Option<f64> {
        let pg = self.model.metadata();
        let probe = self.estimates[&outer].cost.first;
        let build = self.estimates[&inner];
        if pg.hash_layout(build.rows, build.width, 0).batches > 1.0 {
            return None;
        }
        let cost = node.cost.first;
        let run = (cost.total - cost.startup) - (probe.total - probe.startup);
        Some(
            run.max(0.0)
                + if shared {
                    build.rows * (pg.cpu_tuple_cost + pg.cpu_operator_cost)
                } else {
                    0.0
                },
        )
    }

    fn partial_work(
        &self,
        op: Operator,
        guard: &SharedBuildGuard,
    ) -> SearchResult<Option<PartialWork>> {
        let estimate = self.estimate(op)?;
        match op.get(self.query) {
            OperatorData::Join(j) => {
                let Some(mut work) = self.partial_work(j.outer, guard)? else {
                    return Ok(None);
                };
                if matches!(
                    j.execution,
                    Execution::Physical {
                        method: JoinMethod::Hash { .. },
                        ..
                    }
                ) {
                    let inner = self.partial_work(j.inner, guard)?;
                    let Some(cpu) = self.hash_cpu(estimate, j.outer, j.inner, inner.is_some())
                    else {
                        return Ok(None);
                    };
                    work.cpu += cpu;
                    if let Some(inner) = inner {
                        work.cpu += inner.cpu;
                        work.private_build += inner.private_build;
                    } else {
                        // A non-partial subtree can hide a spill or an independent loop.
                        if super::super::super::probe::ProbeInput::new(self.query, j.inner)
                            .is_none()
                        {
                            return Ok(None);
                        }
                        let build = self.estimate(j.inner)?;
                        let pg = self.model.metadata();
                        work.private_build += build.cost.first.total
                            + build.rows * (pg.cpu_tuple_cost + pg.cpu_operator_cost);
                    }
                } else if !self.is_point_lookup(j.inner) {
                    return Ok(None);
                }
                // Keep all loop probes and rescans at serial cost.
                Ok(Some(work))
            }
            OperatorData::Scan(_) => {
                Ok(self
                    .partial_scan(op, guard)
                    .map(|(workers, cpu)| PartialWork {
                        workers,
                        cpu,
                        private_build: 0.0,
                    }))
            }
            OperatorData::Projection(_)
            | OperatorData::Rename(_)
            | OperatorData::Selection(_)
            | OperatorData::Map(_) => {
                let input = op.get(self.query).inputs()[0];
                let mut work = self.partial_work(input, guard)?;
                if let Some(w) = &mut work {
                    let cost = estimate.cost.first;
                    let child = self.estimate(input)?.cost.first;
                    w.cpu += ((cost.total - cost.startup) - (child.total - child.startup)).max(0.0);
                }
                Ok(work)
            }
            _ => Ok(None),
        }
    }
}
