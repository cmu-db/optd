use super::super::probe::ProbeInput;
use super::{Candidate, Invocation, Search, SearchResult, equalities};
use crate::physical::{BTreeScan, IndexBound, IndexKey, IndexRef, ScanDirection, ScanMethod};
use crate::{
    BinaryOp, Column, Execution, Expr, ExprData, NullOrdering, Operator, OperatorData, ScalarValue,
    Scan, SortDirection, SortKey,
};
use arrow_schema::DataType;
use std::num::NonZeroUsize;

impl Search<'_> {
    pub(super) fn add_probes(
        &mut self,
        input: Operator,
        predicate: Expr,
        invocation: Invocation,
        outer: &[Column],
        candidates: &mut Vec<Candidate>,
    ) -> SearchResult<()> {
        if outer.is_empty() && !matches!(input.get(self.query), OperatorData::Scan(_)) {
            return Ok(());
        }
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
                match value.get(self.query) {
                    ExprData::Literal(ScalarValue::Null(_)) => None,
                    ExprData::Literal(v) if outer.is_empty() && v.data_type() == *ty => {
                        Some((clause, key, value, column))
                    }
                    ExprData::ColumnRef(c)
                        if outer.contains(c)
                            && !scan.columns.contains(c)
                            && c.get(self.query).ty == *ty =>
                    {
                        Some((clause, key, value, column))
                    }
                    _ => None,
                }
            })
            .collect();
        let scan = scan.clone();
        for (clause, key, value, column) in bounds {
            let mut bound = None;
            for (name, index) in indexes {
                if index.tree_height.is_none()
                    || index.pages < 1.0
                    || index.rows < 1.0
                    || index.column != column.get(self.query).name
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
                let mut candidate = self.price(input.scan, physical, invocation, outer)?;
                for &wrapper in input.wrappers.iter().rev() {
                    candidate = self.implement_wrapper(wrapper, candidate, outer)?;
                }
                candidates.push(candidate);
            }
        }
        Ok(())
    }
}
