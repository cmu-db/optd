use super::{Candidate, Invocation, Search, SearchResult, equalities};
use crate::physical::{BTreeScan, IndexBound, IndexKey, IndexRef, ScanDirection, ScanMethod};
use crate::{
    Execution, Expr, ExprData, NullOrdering, Operator, OperatorData, ScalarValue, Scan,
    SortDirection, SortKey,
};
use std::num::NonZeroUsize;

impl Search<'_> {
    pub(super) fn add_probes(
        &mut self,
        input: Operator,
        predicate: Expr,
        invocation: Invocation,
        candidates: &mut Vec<Candidate>,
    ) -> SearchResult<()> {
        let OperatorData::Scan(scan) = input.get(self.query) else {
            return Ok(());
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
                let (column, key, value) = match (left.get(self.query), right.get(self.query)) {
                    (ExprData::ColumnRef(c), ExprData::Literal(v)) => (*c, left, v),
                    (ExprData::Literal(v), ExprData::ColumnRef(c)) => (*c, right, v),
                    _ => return None,
                };
                // Exact probes cannot assume casts, collations or floating-point equality.
                if !scan.columns.contains(&column)
                    || !matches!(
                        value,
                        ScalarValue::Int32(_)
                            | ScalarValue::Int64(_)
                            | ScalarValue::Boolean(_)
                            | ScalarValue::Date32(_)
                    )
                    || column.get(self.query).ty != value.data_type()
                {
                    return None;
                }
                Some((clause, key, column))
            })
            .collect();
        let scan = scan.clone();
        for (clause, key, column) in bounds {
            for (name, index) in indexes {
                if index.tree_height.is_none()
                    || index.pages < 1.0
                    || index.rows < 1.0
                    || index.column != column.get(self.query).name
                {
                    continue;
                }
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
                candidates.push(self.price(input, physical, invocation)?);
            }
        }
        Ok(())
    }
}
