use super::super::probe::ProbeInput;
use super::{Candidate, Invocation, Search, SearchResult, equalities};
use crate::physical::{BTreeScan, IndexBound, IndexKey, IndexRef, ScanDirection, ScanMethod};
use crate::{
    BinaryOp, Column, Execution, Expr, ExprData, NullOrdering, Operator, OperatorData, ScalarValue,
    Scan, SortDirection, SortKey,
};
use arrow_schema::DataType;
use std::num::NonZeroUsize;

pub(super) enum ProbeRequest<'a> {
    Literal(Expr),
    NestedLoop {
        on: Expr,
        outer_columns: &'a [Column],
    },
}

impl Search<'_> {
    pub(super) fn add_probes(
        &mut self,
        input: Operator,
        request: ProbeRequest<'_>,
        invocation: Invocation,
        candidates: &mut Vec<Candidate>,
    ) -> SearchResult<()> {
        let (predicate, outer_columns) = match request {
            ProbeRequest::Literal(predicate) => {
                if !matches!(input.get(self.query), OperatorData::Scan(_)) {
                    return Ok(());
                }
                (predicate, &[][..])
            }
            ProbeRequest::NestedLoop { on, outer_columns } => (on, outer_columns),
        };
        let Some(input) = ProbeInput::new(self.query, input) else {
            return Ok(());
        };
        let OperatorData::Scan(scan) = input.scan.get(self.query) else {
            unreachable!()
        };
        let model = self.model;
        let pg = model.metadata();
        let Some(indexes) = pg.unique_btrees.get(&scan.table) else {
            return Ok(());
        };
        let heap_pages = pg.relations[&scan.table].pages;
        if heap_pages < 1.0
            || (invocation.expected_loops > 1.0
                && pg.total_table_pages.is_none_or(|pages| pages < heap_pages))
        {
            return Ok(());
        }
        let bounds: Vec<_> = equalities(self.query, predicate)
            .filter_map(|(clause, left, right)| {
                let (key, value, column) = input.binding(self.query, left, right)?;
                let ty = &column.get(self.query).ty;
                if !matches!(
                    ty,
                    DataType::Int32 | DataType::Int64 | DataType::Boolean | DataType::Date32
                ) {
                    return None;
                }
                let eligible = match (&request, value.get(self.query)) {
                    (ProbeRequest::Literal(_), ExprData::Literal(v)) => {
                        !matches!(v, ScalarValue::Null(_)) && v.data_type() == *ty
                    }
                    (ProbeRequest::NestedLoop { .. }, ExprData::ColumnRef(binding)) => {
                        outer_columns.contains(binding)
                            && !scan.columns.contains(binding)
                            && binding.get(self.query).ty == *ty
                    }
                    _ => false,
                };
                eligible.then_some((clause, key, value, column))
            })
            .collect();
        let scan = scan.clone();
        for (clause, key, value, column) in bounds {
            let mut bound = None;
            for (name, index) in indexes {
                if index.column != column.get(self.query).name
                    || index.pages < 1.0
                    || index.rows < 1.0
                    || model.probe_height(index).is_none()
                {
                    continue;
                }
                let (key, clause) = *bound.get_or_insert_with(|| {
                    if key.get(self.query) == &ExprData::ColumnRef(column) {
                        return (key, clause);
                    }
                    let key = ExprData::ColumnRef(column).add(self.query);
                    let predicate = ExprData::Binary {
                        op: BinaryOp::Eq,
                        left: key,
                        right: value,
                    }
                    .add(self.query);
                    (key, predicate)
                });
                let path = BTreeScan {
                    index: IndexRef {
                        name: name.clone(),
                        keys: vec![IndexKey {
                            order: SortKey {
                                expr: key,
                                direction: SortDirection::Asc,
                                nulls: NullOrdering::Last,
                            },
                            collation: None,
                        }],
                    },
                    direction: ScanDirection::Forward,
                    index_only: false,
                    parallel_aware: false,
                    bounds: vec![IndexBound {
                        key: 0,
                        predicate: clause,
                        recheck: false,
                    }],
                };
                let physical = OperatorData::Scan(Scan {
                    execution: Execution::Physical {
                        method: ScanMethod::BTree(Box::new(path)),
                        parallelism: NonZeroUsize::MIN,
                    },
                    ..scan.clone()
                });
                let mut candidate = self.price(input.scan, physical, invocation, outer_columns)?;
                for &wrapper in input.wrappers.iter().rev() {
                    candidate = self.implement_wrapper(wrapper, candidate, outer_columns)?;
                }
                candidates.push(candidate);
            }
        }
        Ok(())
    }
}
