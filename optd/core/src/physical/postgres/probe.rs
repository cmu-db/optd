use crate::{Column, Expr, ExprData, Operator, OperatorData, QueryContext};

/// A point lookup can pass through filters and column-preserving wrappers, but
/// never through a second join or an operator that computes a new key.
pub(super) struct ProbeInput {
    pub scan: Operator,
    pub wrappers: Vec<Operator>,
}

impl ProbeInput {
    pub fn new(query: &QueryContext, mut input: Operator) -> Option<Self> {
        let mut wrappers = Vec::new();
        loop {
            let child = match input.get(query) {
                OperatorData::Scan(_) => {
                    return Some(Self {
                        scan: input,
                        wrappers,
                    });
                }
                OperatorData::Selection(s) => s.input,
                OperatorData::Projection(p) => p.input,
                OperatorData::Rename(r) => r.input,
                _ => return None,
            };
            wrappers.push(input);
            input = child;
        }
    }

    pub fn binding(
        &self,
        query: &QueryContext,
        left: Expr,
        right: Expr,
    ) -> Option<(Expr, Expr, Column)> {
        [(left, right), (right, left)]
            .into_iter()
            .find_map(|(key, value)| self.resolve(query, key).map(|column| (key, value, column)))
    }

    /// Resolve the join-side reference to this scan occurrence, not a name or ordinal.
    pub(super) fn resolve(&self, query: &QueryContext, key: Expr) -> Option<Column> {
        let ExprData::ColumnRef(mut column) = *key.get(query) else {
            return None;
        };
        for wrapper in &self.wrappers {
            match wrapper.get(query) {
                OperatorData::Rename(r) => {
                    let mut sources = r.defs.iter().filter(|(out, _)| *out == column);
                    let source = sources.next()?.1;
                    if sources.next().is_some() || source.get(query).ty != column.get(query).ty {
                        return None;
                    }
                    column = source;
                }
                OperatorData::Projection(p) if !p.columns.contains(&column) => return None,
                _ => {}
            }
        }
        let OperatorData::Scan(scan) = self.scan.get(query) else {
            unreachable!()
        };
        scan.columns.contains(&column).then_some(column)
    }
}
