//! Visit the fixed logical tree in input order, requesting complete streams where needed.

mod delayed;
mod outer_degree;

use super::{
    Candidate, CandidateOperator, Frontier, Invocation, JoinType, ProbeRequest, Search,
    SearchError, SearchResult, SharedBuildGuard,
};
use crate::physical::{CostError, JoinMethod, ScanMethod};
use crate::{AtMostOneRow, Relation};
use crate::{
    AvailableColumns, Column, Execution, Join, Operator, OperatorData, Projection, UsedColumns,
};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;

impl Search<'_> {
    // Compute live inputs once, so both hash directions and nested loops consume
    // the same columns. Keep the order and multiplicity of every surviving column.
    pub(super) fn project_join_inputs(
        &mut self,
        op: Operator,
        mut required: BTreeSet<Column>,
    ) -> SearchResult<Operator> {
        let node = op.get(self.query).clone();
        if let OperatorData::Rename(rename) = &node {
            required = rename.defs.iter().map(|&(_, input)| input).collect();
        } else {
            required.extend(self.analyses.get::<UsedColumns>(self.query, op)?);
        }
        let join = matches!(node, OperatorData::Join(_));
        let rebuilt = node.clone().try_map_inputs(|input| {
            let child = self.project_join_inputs(input, required.clone())?;
            if join {
                let mut columns = self.analyses.get::<AvailableColumns>(self.query, child)?;
                let count = columns.len();
                columns.retain(|c| required.contains(c));
                if columns.len() < count {
                    return Ok::<_, SearchError>(
                        OperatorData::Projection(Projection {
                            input: child,
                            columns,
                            execution: Execution::Logical,
                        })
                        .add(self.query),
                    );
                }
            }
            Ok(child)
        })?;
        Ok(if node == rebuilt {
            op
        } else {
            rebuilt.add(self.query)
        })
    }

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
        // An estimated singleton can still drive its inner more than once.
        // Keep delay out of that whole subtree, including through wrappers.
        let allow_delay = self.delayed_probes;
        self.delayed_probes &= probe.is_none();
        let inputs = self.complete(logical, invocation);
        self.delayed_probes = allow_delay;
        let mut inputs = inputs?;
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
        let mut forward_outers = Vec::new();
        let output_columns = self
            .compare_hash_builds
            .then(|| self.analyses.get::<AvailableColumns>(self.query, logical))
            .transpose()?;
        for (ordinal, outer) in self
            .join_inputs(join.outer, invocation, None)?
            .into_iter()
            .enumerate()
        {
            let outer_rows = outer.estimate.rows;
            let outer = self.append(outer);
            if self.probe_rotation {
                forward_outers.push(outer);
            }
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
                    // Both complete children have the same invocation under a hash join.
                    if let (Some(columns), JoinMethod::Hash { keys, build }) =
                        (&output_columns, method)
                    {
                        let reversed = JoinMethod::Hash {
                            keys: keys.iter().map(|&(probe, build)| (build, probe)).collect(),
                            build: *build,
                        };
                        let swapped =
                            self.implement_join(logical, &reversed, inner, outer, invocation)?;
                        candidates
                            .push(self.restore_columns(logical, swapped, columns, invocation)?);
                    }
                }
            }
        }
        if self.bidirectional_index_probes {
            self.reverse_probes(logical, &join, invocation, &reverse_outers, &mut candidates)?;
        }
        if self.probe_rotation {
            self.rotate_probe(
                logical,
                join.inner,
                &forward_outers,
                invocation,
                &mut candidates,
            )?;
            self.rotate_probe(
                logical,
                join.outer,
                &reverse_outers,
                invocation,
                &mut candidates,
            )?;
            if self.delayed_probes && invocation.expected_loops == 1.0 {
                self.delay_probes(
                    logical,
                    &forward_outers,
                    &reverse_outers,
                    invocation,
                    &mut candidates,
                )?;
                self.delay_probes(
                    logical,
                    &reverse_outers,
                    &forward_outers,
                    invocation,
                    &mut candidates,
                )?;
            }
        }
        if let Some(guard) = self.guard_for(invocation) {
            self.prefer_shared_builds(&mut candidates, guard)?;
        }
        Ok(candidates)
    }

    // D ⋈ (P ⋈ L) can probe P before joining L if the entire parent
    // predicate binds on D and P. Reuse complete D paths; never rescan L.
    fn rotate_probe(
        &mut self,
        logical: Operator,
        mut pair: Operator,
        drivers: &[Operator],
        invocation: Invocation,
        candidates: &mut Vec<Candidate>,
    ) -> SearchResult<()> {
        let OperatorData::Join(parent) = logical.get(self.query) else {
            unreachable!()
        };
        let driver = if pair == parent.inner {
            parent.outer
        } else {
            parent.inner
        };
        let on = parent.on;
        while let OperatorData::Projection(p) = pair.get(self.query) {
            pair = p.input;
        }
        let OperatorData::Join(child) = pair.get(self.query) else {
            return Ok(());
        };
        if child.join_type != JoinType::Inner
            || [child.outer, child.inner]
                .into_iter()
                .any(|op| super::super::probe::ProbeInput::new(self.query, op).is_none())
        {
            return Ok(());
        }
        let child = child.clone();
        let bindings = self.analyses.get::<AvailableColumns>(self.query, driver)?;
        let used = crate::expr_used_columns(self.query, self.analyses, on)?;
        let output = self.analyses.get::<AvailableColumns>(self.query, logical)?;
        for (lookup, last) in [(child.outer, child.inner), (child.inner, child.outer)] {
            let Some(paths) = self.probe_paths(
                lookup,
                &ProbeRequest::NestedLoop {
                    on,
                    outer_columns: &bindings,
                },
            ) else {
                continue;
            };
            let keys = self.analyses.get::<AvailableColumns>(self.query, lookup)?;
            if used
                .iter()
                .any(|c| !bindings.contains(c) && !keys.contains(c))
                || self
                    .analyses
                    .get::<AvailableColumns>(self.query, pair)?
                    .iter()
                    .any(|c| bindings.contains(c))
            {
                continue;
            }
            let first = OperatorData::Join(Join {
                on,
                outer: driver,
                inner: lookup,
                ..child.clone()
            })
            .add(self.query);
            let final_join = Join {
                outer: first,
                inner: last,
                ..child.clone()
            };
            let [hash, _] = self.join_methods(&final_join)?;
            let root = OperatorData::Join(final_join).add(self.query);
            let mut builds = Vec::new();
            for build in self.join_inputs(last, invocation, None)? {
                builds.push(self.append(build));
            }
            for &outer in drivers {
                let method = JoinMethod::NestedLoop;
                let inner_invocation = invocation.for_inner(&method, self.estimate(outer)?.rows);
                let mut probes = Vec::new();
                self.price_probes(&paths, inner_invocation, &bindings, &mut probes)?;
                for probe in probes {
                    let inner = self.append(probe);
                    let joined = self.implement_join(first, &method, outer, inner, invocation)?;
                    let stream = self.append(joined);
                    for &build in &builds {
                        let result = self.implement_join(root, &hash, stream, build, invocation)?;
                        candidates
                            .push(self.restore_columns(logical, result, &output, invocation)?);
                    }
                }
            }
        }
        Ok(())
    }

    // Compare complete alternatives only once both sides are known. A locally
    // cheaper child can remove the last partial path for its parent's build.
    fn prefer_shared_builds(
        &mut self,
        candidates: &mut Vec<Candidate>,
        guard: &SharedBuildGuard,
    ) -> SearchResult<()> {
        let pg = self.model.metadata();
        let mut best_shared = (f64::INFINITY, f64::INFINITY);
        let mut adjusted_costs = vec![None; candidates.len()];
        for (index, candidate) in candidates.iter().enumerate() {
            let CandidateOperator::Stored(op) = candidate.operator else {
                continue;
            };
            let node = match op.get(self.query) {
                OperatorData::Projection(p) => p.input.get(self.query),
                node => node,
            };
            let OperatorData::Join(Join {
                inner,
                execution: Execution::Physical { method, .. },
                ..
            }) = node
            else {
                continue;
            };
            let build_cpu = if matches!(method, JoinMethod::Hash { .. }) {
                let build = self.estimate(*inner)?;
                if pg.hash_layout(build.rows, build.width, 0).batches > 1.0 {
                    continue;
                }
                self.partial_scan_cpu(*inner, guard)
            } else {
                None
            };
            let gather = pg.parallel_setup_cost + pg.parallel_tuple_cost * candidate.estimate.rows;
            let total = candidate.estimate.cost.first.total;
            let adjusted = opportunity_cost(total, candidate.partial_cpu, build_cpu, gather);
            if candidate.partial_cpu.is_some()
                && build_cpu.is_some()
                && (adjusted, total) < best_shared
            {
                best_shared = (adjusted, total);
            }
            adjusted_costs[index] = Some(adjusted);
        }
        // Only a strict reversal justifies excluding a serial winner. More
        // expensive first calls can still win on startup or repeated use.
        let (shared_adjusted, shared_total) = best_shared;
        let loses = |index: usize, candidate: &Candidate| {
            candidate.estimate.cost.first.total < shared_total
                && adjusted_costs[index].is_some_and(|cost| cost > shared_adjusted)
        };
        if !candidates.iter().enumerate().any(|(i, c)| loses(i, c)) {
            return Ok(());
        }
        // Serial selection can pick a surviving runner-up, not the shared path.
        // Keep the full frontier if exclusion could expose an unpriced rescan.
        for (i, candidate) in candidates.iter().enumerate() {
            if candidate.estimate.cost.first.total <= shared_total
                && !loses(i, candidate)
                && let CandidateOperator::Stored(op) = candidate.operator
                && self.has_uncertain_rescan(op)?
            {
                return Ok(());
            }
        }
        for i in (0..candidates.len()).rev() {
            if loses(i, &candidates[i]) {
                candidates.remove(i);
            }
        }
        Ok(())
    }

    fn has_uncertain_rescan(&mut self, root: Operator) -> SearchResult<bool> {
        let mut pending = vec![root];
        while let Some(op) = pending.pop() {
            let node = op.get(self.query);
            if let OperatorData::Join(Join {
                execution:
                    Execution::Physical {
                        method: JoinMethod::NestedLoop,
                        ..
                    },
                outer,
                inner,
                ..
            }) = node
                && self.estimate(*outer)?.rows == 1.0
                && !self.is_point_lookup(*inner)
                && !self.is_point_lookup(*outer)
                && !self.analyses.get::<AtMostOneRow>(self.query, *outer)?
            {
                return Ok(true);
            }
            pending.extend(node.inputs());
        }
        Ok(false)
    }

    // This search only emits B-tree scans for unique equality probes.
    fn is_point_lookup(&self, input: Operator) -> bool {
        super::super::probe::ProbeInput::new(self.query, input).is_some_and(|path| {
            matches!(path.scan.get(self.query), OperatorData::Scan(scan)
                if matches!(scan.execution, Execution::Physical { method: ScanMethod::BTree(_), .. }))
        })
    }

    // A partial join inherits its outer path. Explicit parallel search uses
    // real Gather costs instead of this serial hint-placement heuristic.
    pub(super) fn partial_scan_cpu(&self, op: Operator, guard: &SharedBuildGuard) -> Option<f64> {
        let (workers, cpu) = self.partial_scan(op, guard)?;
        Some(cpu * (1.0 - 1.0 / self.model.metadata().parallel_divisor(workers)))
    }

    fn partial_scan(
        &self,
        mut op: Operator,
        guard: &SharedBuildGuard,
    ) -> Option<(NonZeroUsize, f64)> {
        let pg = self.model.metadata();
        let (table, heap) = loop {
            op = match op.get(self.query) {
                OperatorData::Join(j) => j.outer,
                OperatorData::Projection(p) => p.input,
                OperatorData::Rename(r) => r.input,
                OperatorData::Selection(s) => s.input,
                OperatorData::Map(m) => m.input,
                OperatorData::Scan(crate::Scan {
                    table,
                    execution:
                        Execution::Physical {
                            method:
                                crate::physical::ScanMethod::Sequential {
                                    parallel_aware: false,
                                },
                            ..
                        },
                    ..
                }) => break (table, pg.relations.get(table)?),
                _ => return None,
            };
        };
        let workers = scan_workers(
            heap.pages,
            guard.min_scan_bytes / pg.block_size_bytes,
            pg.max_parallel_workers_per_gather,
            guard.overrides.get(table).copied(),
        )?;
        Some((workers, heap.rows * pg.cpu_tuple_cost))
    }

    fn restore_columns(
        &mut self,
        logical: Operator,
        swapped: Candidate,
        columns: &[Column],
        invocation: Invocation,
    ) -> SearchResult<Candidate> {
        let projection = OperatorData::Projection(Projection {
            execution: Execution::Physical {
                method: (),
                parallelism: NonZeroUsize::MIN,
            },
            columns: columns.to_vec(),
            input: self.append(swapped),
        });
        self.price(logical, projection, invocation, &[])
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
                let candidate = self.restore_columns(logical, reversed, &columns, invocation)?;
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

// A private build can retain partial probe work, but a partial inner alone
// cannot feed a partial join. Subtract the same Gather charge on each path.
fn opportunity_cost(total: f64, probe: Option<f64>, shared_build: Option<f64>, gather: f64) -> f64 {
    let savings = probe.map_or(0.0, |cpu| cpu + shared_build.unwrap_or_default());
    total - (savings - gather).max(0.0)
}

fn scan_workers(
    pages: f64,
    min_pages: u64,
    cap: usize,
    table_workers: Option<usize>,
) -> Option<NonZeroUsize> {
    if let Some(workers) = table_workers {
        return NonZeroUsize::new(workers.min(cap));
    }
    if pages < min_pages as f64 || cap == 0 {
        return None;
    }
    let mut threshold = min_pages.max(1) as f64;
    let mut workers = NonZeroUsize::MIN;
    while workers.get() < cap && pages >= threshold * 3.0 {
        workers = workers.saturating_add(1);
        threshold *= 3.0;
    }
    Some(workers)
}

#[cfg(test)]
mod rescan_tests;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retained_probe_cpu_cannot_pay_for_a_more_expensive_shared_hash() {
        let wins = |a, b, gather| {
            opportunity_cost(1010., Some(a), Some(b), gather)
                < opportunity_cost(1000., Some(a), None, gather)
        };
        assert!(!wins(100., 1., 0.));
        assert!(wins(1., 100., 0.));
        assert!(!wins(1., 100., 100.));
        assert_eq!(opportunity_cost(1000., None, Some(100.), 0.), 1000.);
    }
    #[test]
    fn table_workers_override_heap_threshold_but_not_gather_cap() {
        assert_eq!(scan_workers(4096., 1024, 4, None), NonZeroUsize::new(2));
        assert_eq!(scan_workers(4096., 1024, 4, Some(0)), None);
        assert_eq!(scan_workers(10., 1024, 4, Some(2)), NonZeroUsize::new(2));
        assert_eq!(scan_workers(10., 1024, 1, Some(2)), NonZeroUsize::new(1));
        assert_eq!(scan_workers(10., 1024, 0, Some(2)), None);
    }
}
