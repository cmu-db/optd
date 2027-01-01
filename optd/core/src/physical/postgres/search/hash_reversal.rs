//! Revisit the selected tree without spending any of the baseline search budget.

use super::{CandidateOperator, HashColumnWidths, Invocation, Search, SearchError, SearchResult};
use crate::physical::{HashBuild, JoinMethod, cost::tuple_width};
use crate::{
    AvailableColumns, CardinalityEstimationV1, Column, Execution, Join, Operator, OperatorData,
    Projection, UsedColumns, ValueId,
};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;

impl Search<'_> {
    pub(super) fn prefer_hash_reversal(&mut self, baseline: Operator) -> SearchResult<Operator> {
        if self.comparisons >= self.limit {
            return Ok(baseline);
        }
        let ordered = self.output_columns(baseline)?;
        let required = ordered.iter().copied().collect();
        match self.revisit_hashes(baseline, &required, Invocation::ROOT) {
            Ok(root)
                if self.first_total(root)? < self.first_total(baseline)?
                    && self.output_columns(root)? == ordered =>
            {
                Ok(root)
            }
            Ok(_) | Err(SearchError::BudgetExhausted) => Ok(baseline),
            Err(error) => Err(error),
        }
    }

    fn revisit_hashes(
        &mut self,
        original: Operator,
        required: &BTreeSet<Column>,
        invocation: Invocation,
    ) -> SearchResult<Operator> {
        // Reorientation would change which subtree runs once per build lifetime.
        if invocation.has_rescans() {
            return Ok(original);
        }
        let node = original.get(self.query).clone();
        // Fixed-tree search never places joins below Gather.
        if matches!(node, OperatorData::Scan(_) | OperatorData::Gather(_)) {
            return Ok(original);
        }
        let mut child_required = required.clone();
        if let OperatorData::Rename(rename) = &node {
            child_required = rename.defs.iter().map(|&(_, input)| input).collect();
        } else {
            child_required.extend(self.analyses.get::<UsedColumns>(self.query, original)?);
        }

        let mut child_invocation = invocation;
        let rebuilt = node.clone().try_map_inputs(|child| {
            let revised = self.revisit_hashes(child, &child_required, child_invocation)?;
            if let OperatorData::Join(join) = &node
                && child == join.outer
                && let Execution::Physical { method, .. } = &join.execution
            {
                child_invocation = invocation.for_inner(method, self.estimate(child)?.rows);
            }
            Ok::<_, SearchError>(revised)
        })?;
        let current = if node == rebuilt {
            original
        } else {
            let current = self.price_rewrite(rebuilt.clone(), invocation)?;
            if self.query.is_reversed_probe_projection(original) {
                self.query.mark_reversed_probe_projection(current);
            }
            // A different outer row count could invalidate an existing loop's inner costs.
            if self.estimate(current)?.rows != self.estimate(original)?.rows {
                return Ok(original);
            }
            current
        };
        let OperatorData::Join(join) = rebuilt else {
            return Ok(current);
        };
        let Some(reversed) = self.reverse_hash(&join, required, &child_required, invocation)?
        else {
            return Ok(current);
        };
        if self.estimate(reversed)?.rows == self.estimate(current)?.rows
            && self.first_total(reversed)? < self.first_total(current)?
        {
            Ok(reversed)
        } else {
            Ok(current)
        }
    }

    fn reverse_hash(
        &mut self,
        join: &Join,
        required: &BTreeSet<Column>,
        join_inputs: &BTreeSet<Column>,
        invocation: Invocation,
    ) -> SearchResult<Option<Operator>> {
        let Execution::Physical {
            method:
                JoinMethod::Hash {
                    keys,
                    build: HashBuild::Private,
                },
            parallelism: NonZeroUsize::MIN,
        } = &join.execution
        else {
            return Ok(None);
        };
        let &[(outer_key, inner_key)] = keys.as_slice() else {
            return Ok(None);
        };
        let outer_columns = self.output_columns(join.outer)?;
        let inner_columns = self.output_columns(join.inner)?;
        let live = |columns: &[Column]| -> Vec<Column> {
            columns
                .iter()
                .copied()
                .filter(|c| join_inputs.contains(c))
                .collect()
        };
        let outer_live = live(&outer_columns);
        let inner_live = live(&inner_columns);
        let old_build: BTreeSet<_> = inner_live.iter().copied().collect();
        let new_build: BTreeSet<_> = outer_live.iter().copied().collect();
        let pg = self.model.metadata();
        let old_rows = self.estimate(join.inner)?.rows;
        let new_rows = self.estimate(join.outer)?.rows;
        let avoids_spill = |old_width, new_width| {
            pg.hash_layout(old_rows, old_width, 0).batches > 1.0
                && pg.hash_layout(new_rows, new_width, 0).batches == 1.0
                // One batch can still exceed the skew limit after saving file buffers.
                && !pg.hash_group_overflows(new_rows.max(1.0), new_width)
        };
        if !avoids_spill(
            tuple_width(old_build.iter().copied(), self.query),
            tuple_width(new_build.iter().copied(), self.query),
        ) {
            return Ok(None);
        }
        if let Some(widths) = self.hash_reversal.filter(|widths| !widths.is_empty())
            && !avoids_spill(
                self.catalog_width(join.inner, &old_build, widths)?,
                self.catalog_width(join.outer, &new_build, widths)?,
            )
        {
            return Ok(None);
        }

        let outer = if outer_live == outer_columns {
            join.outer
        } else {
            self.project(join.outer, outer_live, invocation)?
        };
        let inner = if inner_live == inner_columns {
            join.inner
        } else {
            self.project(join.inner, inner_live, invocation)?
        };
        let forward = self.price_rewrite(
            OperatorData::Join(Join {
                outer,
                inner,
                ..join.clone()
            }),
            invocation,
        )?;
        let reversed = self.price_rewrite(
            OperatorData::Join(Join {
                outer: inner,
                inner: outer,
                execution: Execution::Physical {
                    method: JoinMethod::Hash {
                        keys: vec![(inner_key, outer_key)],
                        build: HashBuild::Private,
                    },
                    parallelism: NonZeroUsize::MIN,
                },
                ..join.clone()
            }),
            invocation,
        )?;
        if self.first_total(reversed)? >= self.first_total(forward)? {
            return Ok(None);
        }
        let ordered = outer_columns
            .into_iter()
            .chain(inner_columns)
            .filter(|c| required.contains(c))
            .collect();
        Ok(Some(self.project(reversed, ordered, invocation)?))
    }

    fn catalog_width(
        &mut self,
        input: Operator,
        columns: &BTreeSet<Column>,
        widths: &HashColumnWidths,
    ) -> SearchResult<f64> {
        let profile = CardinalityEstimationV1::get_shared(self.query, self.analyses, input)?;
        Ok(columns
            .iter()
            .map(|&column| {
                let width = match profile.columns.get(&column).and_then(|c| c.value.as_ref()) {
                    Some(ValueId::Base(base)) => widths
                        .get(&base.table)
                        .and_then(|table| table.get(&base.name)),
                    _ => None,
                };
                width.map_or_else(|| tuple_width([column], self.query), |n| f64::from(n.get()))
            })
            .sum())
    }

    fn output_columns(&mut self, op: Operator) -> SearchResult<Vec<Column>> {
        Ok(self.analyses.get::<AvailableColumns>(self.query, op)?)
    }

    fn project(
        &mut self,
        input: Operator,
        columns: Vec<Column>,
        invocation: Invocation,
    ) -> SearchResult<Operator> {
        self.price_rewrite(
            OperatorData::Projection(Projection {
                execution: Execution::Physical {
                    method: (),
                    parallelism: NonZeroUsize::MIN,
                },
                input,
                columns,
            }),
            invocation,
        )
    }

    fn price_rewrite(
        &mut self,
        data: OperatorData,
        invocation: Invocation,
    ) -> SearchResult<Operator> {
        let op = data.add(self.query);
        // Estimate the actual orientation and projections, as standalone recosting does.
        let candidate = self.price_candidate(op, CandidateOperator::Stored(op), invocation, &[])?;
        Ok(self.append(candidate))
    }

    fn first_total(&self, op: Operator) -> SearchResult<f64> {
        Ok(self.estimate(op)?.cost.first.total)
    }
}
