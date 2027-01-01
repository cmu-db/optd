use super::*;
use crate::physical::cost::RescanPolicy;
use crate::physical::properties::PhysicalPropertiesAnalysis;

impl Search<'_> {
    fn child_calls(
        &self,
        data: &OperatorData,
        invocation: Invocation,
        policy: RescanPolicy,
    ) -> SearchResult<[Invocation; 2]> {
        let (outer, inner) = invocation.inputs(policy);
        let (outer, inner) = match data {
            OperatorData::Join(join) => {
                let Execution::Physical { method, .. } = &join.execution else {
                    return Err(CostError::LogicalOperator.into());
                };
                (
                    outer,
                    inner.for_inner(method, self.estimate(join.outer)?.rows),
                )
            }
            OperatorData::Gather(g) => (outer.in_workers(g.workers_planned), inner),
            OperatorData::GatherMerge(g) => (outer.in_workers(g.workers_planned), inner),
            _ => (outer, inner),
        };
        Ok([outer, inner])
    }

    // Enumeration already accounts for loop multiplicity and worker regions.
    // Reprice only where this operator changes the lifetime of an input.
    pub(super) fn adjust_inputs(
        &mut self,
        data: OperatorData,
        invocation: Invocation,
        policy: RescanPolicy,
    ) -> SearchResult<OperatorData> {
        if policy == RescanPolicy::Inherit {
            return Ok(data);
        }
        let old = self.child_calls(&data, invocation, RescanPolicy::Inherit)?;
        let new = self.child_calls(&data, invocation, policy)?;
        let mut calls = old.into_iter().zip(new);
        data.try_map_inputs(|child| {
            let (old, new) = calls.next().expect("at most two physical inputs");
            if old == new {
                Ok(child)
            } else {
                self.reprice_input(child, new)
            }
        })
    }

    // An input can serve as probe or build in different alternatives. Only
    // copy paths to index scans whose page costs depend on the invocation.
    fn reprice_input(&mut self, op: Operator, invocation: Invocation) -> SearchResult<Operator> {
        let data = op.get(self.query).clone();
        let policy = invocation.policy(&self.model, &data, self.query, self.analyses)?;
        let mut calls = self.child_calls(&data, invocation, policy)?.into_iter();
        let revised = data.clone().try_map_inputs(|child| {
            self.reprice_input(child, calls.next().expect("at most two physical inputs"))
        })?;
        if data == revised
            && !matches!(
                data,
                OperatorData::Scan(Scan {
                    execution: Execution::Physical {
                        method: ScanMethod::BTree(_),
                        ..
                    },
                    ..
                })
            )
        {
            return Ok(op);
        }
        let properties = self
            .analyses
            .get::<PhysicalPropertiesAnalysis>(self.query, op)?
            .ok_or(CostError::LogicalOperator)?;
        let bindings: Vec<_> = properties.required_outer.into_iter().collect();
        let next = revised.add(self.query);
        if self.query.is_reversed_probe_projection(op) {
            self.query.mark_reversed_probe_projection(next);
        }
        let candidate =
            self.price_candidate(next, CandidateOperator::Stored(next), invocation, &bindings)?;
        Ok(self.append(candidate))
    }
}
