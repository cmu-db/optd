use super::super::{PgUniqueBTree, PostgresCostModel, probe::ProbeInput};
use super::{Candidate, Invocation, Search, SearchResult, equalities};
use crate::physical::{BTreeScan, IndexBound, IndexKey, IndexRef, ScanDirection, ScanMethod};
use crate::{
    BinaryOp, Column, Execution, Expr, ExprData, NullOrdering, Operator, OperatorData, ScalarValue,
    Scan, SortDirection, SortKey,
};
use arrow_schema::DataType;
use std::{collections::BTreeMap, num::NonZeroUsize};

pub(super) enum ProbeRequest<'a> {
    Literal(Expr),
    NestedLoop {
        on: Expr,
        outer_columns: &'a [Column],
    },
}

pub(super) struct ProbePaths<'a> {
    input: ProbeInput,
    heap_pages: f64,
    indexes: &'a BTreeMap<String, PgUniqueBTree>,
    bindings: Vec<ProbeBinding>,
}

struct ProbeBinding {
    clause: Expr,
    key: Expr,
    value: Expr,
    column: Column,
}

fn usable_index(model: PostgresCostModel<'_>, index: &PgUniqueBTree, column: &str) -> bool {
    index.column == column
        && index.pages >= 1.0
        && index.rows >= 1.0
        && model.probe_height(index).is_some()
}

impl<'a> Search<'a> {
    pub(super) fn add_probes(
        &mut self,
        input: Operator,
        request: ProbeRequest<'_>,
        invocation: Invocation,
        candidates: &mut Vec<Candidate>,
    ) -> SearchResult<()> {
        if let Some(paths) = self.probe_paths(input, &request) {
            let outer_columns = match request {
                ProbeRequest::Literal(_) => &[][..],
                ProbeRequest::NestedLoop { outer_columns, .. } => outer_columns,
            };
            self.price_probes(&paths, invocation, outer_columns, candidates)?;
        }
        Ok(())
    }

    pub(super) fn probe_paths(
        &self,
        input: Operator,
        request: &ProbeRequest<'_>,
    ) -> Option<ProbePaths<'a>> {
        let predicate = match *request {
            ProbeRequest::Literal(predicate) => {
                if !matches!(input.get(self.query), OperatorData::Scan(_)) {
                    return None;
                }
                predicate
            }
            ProbeRequest::NestedLoop { on, .. } => on,
        };
        let input = ProbeInput::new(self.query, input)?;
        let OperatorData::Scan(scan) = input.scan.get(self.query) else {
            unreachable!()
        };
        let pg = self.model.metadata();
        let indexes = pg.unique_btrees.get(&scan.table)?;
        let heap_pages = pg.relations.get(&scan.table)?.pages;
        if heap_pages < 1.0 {
            return None;
        }
        let bindings: Vec<_> = equalities(self.query, predicate)
            .filter_map(|(clause, left, right)| {
                let (key, value, column) = input.binding(self.query, left, right)?;
                let ty = &column.get(self.query).ty;
                if !matches!(
                    ty,
                    DataType::Int32 | DataType::Int64 | DataType::Boolean | DataType::Date32
                ) {
                    return None;
                }
                let eligible = match (request, value.get(self.query)) {
                    (ProbeRequest::Literal(_), ExprData::Literal(v)) => {
                        !matches!(v, ScalarValue::Null(_)) && v.data_type() == *ty
                    }
                    (
                        ProbeRequest::NestedLoop { outer_columns, .. },
                        ExprData::ColumnRef(binding),
                    ) => {
                        outer_columns.contains(binding)
                            && !scan.columns.contains(binding)
                            && binding.get(self.query).ty == *ty
                    }
                    _ => false,
                };
                let name = &column.get(self.query).name;
                (eligible && indexes.values().any(|i| usable_index(self.model, i, name))).then_some(
                    ProbeBinding {
                        clause,
                        key,
                        value,
                        column,
                    },
                )
            })
            .collect();
        (!bindings.is_empty()).then_some(ProbePaths {
            input,
            heap_pages,
            indexes,
            bindings,
        })
    }

    pub(super) fn price_probes(
        &mut self,
        paths: &ProbePaths<'_>,
        invocation: Invocation,
        outer_columns: &[Column],
        candidates: &mut Vec<Candidate>,
    ) -> SearchResult<()> {
        if invocation.expected_loops > 1.0
            && self
                .model
                .metadata()
                .total_table_pages
                .is_none_or(|pages| pages < paths.heap_pages)
        {
            return Ok(());
        }
        let OperatorData::Scan(scan) = paths.input.scan.get(self.query) else {
            unreachable!()
        };
        let scan = scan.clone();
        for &ProbeBinding {
            clause,
            key,
            value,
            column,
        } in &paths.bindings
        {
            let mut bound = None;
            for (name, index) in paths.indexes {
                if !usable_index(self.model, index, &column.get(self.query).name) {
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
                let mut candidate =
                    self.price(paths.input.scan, physical, invocation, outer_columns)?;
                for &wrapper in paths.input.wrappers.iter().rev() {
                    candidate = self.implement_wrapper(wrapper, candidate, outer_columns)?;
                }
                candidates.push(candidate);
            }
        }
        Ok(())
    }
}
