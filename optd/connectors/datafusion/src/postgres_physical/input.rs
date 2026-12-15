//! Original-block column provenance and predicates used to enumerate paths.
use super::search::OrderKey;
use crate::{
    postgres_advisor::ScanBinding,
    postgres_import::{PgColumn, PgExportBundle, PgRelation},
};
use datafusion::sql::sqlparser::{
    ast::{
        BinaryOperator, Expr, GroupByExpr, Ident, JoinConstraint, JoinOperator, LimitClause,
        OrderByKind, SelectItem, SetExpr, Statement, UnaryOperator, Value, Visit, Visitor,
    },
    dialect::PostgreSqlDialect,
    parser::Parser,
};
use std::{collections::BTreeSet, ops::ControlFlow};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ColumnRef {
    pub binding: usize,
    pub name: String,
}
#[derive(Clone)]
pub struct Equality {
    pub left: ColumnRef,
    pub right: ColumnRef,
}
pub struct Inputs {
    pub bindings: Vec<ScanBinding>,
    pub local: Vec<Vec<Expr>>,
    pub joins: Vec<Equality>,
    pub required: Vec<BTreeSet<String>>,
    pub ordering: Vec<OrderKey>,
    pub limit: Option<f64>,
    pub warnings: Vec<String>,
}
fn ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}
pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
impl Inputs {
    pub fn relation<'a>(&self, bundle: &'a PgExportBundle, binding: usize) -> &'a PgRelation {
        let source = &self.bindings[binding];
        bundle
            .relations
            .iter()
            .find(|table| table.schema == source.schema && table.name == source.table)
            .expect("validated source binding")
    }
    pub fn column<'a>(&self, bundle: &'a PgExportBundle, column: &ColumnRef) -> &'a PgColumn {
        self.relation(bundle, column.binding)
            .columns
            .iter()
            .find(|field| field.name == column.name)
            .expect("bound column")
    }
    pub fn resolve(&self, bundle: &PgExportBundle, expr: &Expr) -> Option<ColumnRef> {
        if let Expr::Nested(expr) = expr {
            return self.resolve(bundle, expr);
        }
        let names = match expr {
            Expr::Identifier(name) => vec![ident(name)],
            Expr::CompoundIdentifier(names) => names.iter().map(ident).collect(),
            _ => return None,
        };
        let (column, qualifiers) = names.split_last()?;
        let matches: Vec<_> = self
            .bindings
            .iter()
            .enumerate()
            .filter(|(position, binding)| {
                let matches = match qualifiers {
                    [] => true,
                    [alias] => alias == &binding.alias,
                    [schema, table] => {
                        schema == &binding.schema
                            && table == &binding.table
                            && binding.alias == binding.table
                    }
                    _ => false,
                };
                matches
                    && self
                        .relation(bundle, *position)
                        .columns
                        .iter()
                        .any(|field| &field.name == column)
            })
            .map(|(binding, _)| ColumnRef {
                binding,
                name: column.clone(),
            })
            .collect();
        (matches.len() == 1).then(|| matches[0].clone())
    }
    pub fn refs(&self, bundle: &PgExportBundle, expr: &Expr) -> BTreeSet<ColumnRef> {
        struct Refs<'a> {
            inputs: &'a Inputs,
            bundle: &'a PgExportBundle,
            found: BTreeSet<ColumnRef>,
        }
        impl Visitor for Refs<'_> {
            type Break = ();
            fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
                if let Some(column) = self.inputs.resolve(self.bundle, expr) {
                    self.found.insert(column);
                }
                ControlFlow::Continue(())
            }
        }
        let mut refs = Refs {
            inputs: self,
            bundle,
            found: BTreeSet::new(),
        };
        let _ = Visit::visit(expr, &mut refs);
        refs.found
    }
    pub fn analyze(
        sql: &str,
        mut bindings: Vec<ScanBinding>,
        bundle: &PgExportBundle,
    ) -> Result<Self, String> {
        bindings.sort_by_key(|binding| binding.occurrence);
        let statements = Parser::new(&PostgreSqlDialect {})
            .with_recursion_limit(48)
            .try_with_sql(sql)
            .map_err(|error| error.to_string())?
            .parse_statements()
            .map_err(|error| error.to_string())?;
        let Some(Statement::Query(query)) = statements.first() else {
            return Err("physical planning needs one SELECT block".into());
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            return Err("physical planning needs one SELECT block".into());
        };
        let n = bindings.len();
        let mut inputs = Self {
            bindings,
            local: vec![vec![]; n],
            joins: vec![],
            required: vec![BTreeSet::new(); n],
            ordering: vec![],
            limit: None,
            warnings: vec![],
        };
        let mut predicates = vec![];
        fn conjuncts(expr: &Expr, output: &mut Vec<Expr>) {
            match expr {
                Expr::BinaryOp {
                    left,
                    op: BinaryOperator::And,
                    right,
                } => {
                    conjuncts(left, output);
                    conjuncts(right, output);
                }
                Expr::Nested(expr) => conjuncts(expr, output),
                _ => output.push(expr.clone()),
            }
        }
        if let Some(predicate) = &select.selection {
            conjuncts(predicate, &mut predicates);
        }
        for from in &select.from {
            for join in &from.joins {
                let constraint = match &join.join_operator {
                    JoinOperator::Join(constraint)
                    | JoinOperator::Inner(constraint)
                    | JoinOperator::CrossJoin(constraint) => constraint,
                    _ => return Err("physical planning only supports inner/cross joins".into()),
                };
                match constraint {
                    JoinConstraint::On(expr) => conjuncts(expr, &mut predicates),
                    JoinConstraint::None => {}
                    _ => return Err(
                        "USING/NATURAL joins require explicit ON predicates for physical planning"
                            .into(),
                    ),
                }
            }
        }
        for predicate in predicates {
            let refs = inputs.refs(bundle, &predicate);
            let relations: BTreeSet<_> = refs.iter().map(|column| column.binding).collect();
            if relations.len() == 1 {
                inputs.local[*relations.first().unwrap()].push(predicate);
            } else if let Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = &predicate
            {
                if let (Some(left), Some(right)) =
                    (inputs.resolve(bundle, left), inputs.resolve(bundle, right))
                {
                    inputs.joins.push(Equality { left, right });
                } else {
                    inputs.warnings.push("Noncolumn/multirelation residual predicate uses conservative physical row estimation.".into());
                }
            } else if relations.len() > 1 {
                inputs.warnings.push("Residual non-equality join selectivity is not modeled by the PostgreSQL cost approximation.".into());
            }
        }
        struct Required<'a> {
            inputs: &'a Inputs,
            bundle: &'a PgExportBundle,
            columns: BTreeSet<ColumnRef>,
            blocking: bool,
        }
        impl Visitor for Required<'_> {
            type Break = ();
            fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
                if let Some(column) = self.inputs.resolve(self.bundle, expr) {
                    self.columns.insert(column);
                }
                if let Expr::Function(function) = expr {
                    let name = function.name.to_string().to_ascii_lowercase();
                    self.blocking |=
                        matches!(name.as_str(), "min" | "max" | "sum" | "count" | "avg");
                }
                ControlFlow::Continue(())
            }
        }
        let mut required = Required {
            inputs: &inputs,
            bundle,
            columns: BTreeSet::new(),
            blocking: false,
        };
        let _ = Visit::visit(query.as_ref(), &mut required);
        let blocking = required.blocking
            || select.distinct.is_some()
            || !matches!(&select.group_by,GroupByExpr::Expressions(exprs,_) if exprs.is_empty());
        let columns = std::mem::take(&mut required.columns);
        drop(required);
        for column in columns {
            inputs.required[column.binding].insert(column.name);
        }
        if select.projection.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        }) {
            // Conservative for qualified wildcards too: never understate columns
            // needed for covering merely because an alias contains quoted dots.
            for position in 0..n {
                let columns: Vec<_> = inputs
                    .relation(bundle, position)
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect();
                inputs.required[position].extend(columns);
            }
        }
        if !blocking {
            if let Some(order) = &query.order_by
                && let OrderByKind::Expressions(expressions) = &order.kind
            {
                for expr in expressions {
                    use datafusion::sql::sqlparser::ast::OrderBySort;
                    if !matches!(expr.options.sort, Some(OrderBySort::Using(_)))
                        && let Some(column) = inputs.resolve(bundle, &expr.expr)
                    {
                        let descending = matches!(expr.options.sort, Some(OrderBySort::Desc));
                        inputs.ordering.push(OrderKey {
                            relation: column.binding,
                            column: column.name,
                            descending,
                            nulls_first: expr.options.nulls_first.unwrap_or(descending),
                        });
                    } else {
                        inputs.warnings.push("Computed ORDER BY is enforced by PostgreSQL; index ordering/LIMIT startup benefit is not modeled.".into());
                        inputs.ordering.clear();
                        inputs.limit = None;
                        return Ok(inputs);
                    }
                }
            }
            if let Some(LimitClause::LimitOffset {
                limit: Some(Expr::Value(value)),
                offset,
                ..
            }) = &query.limit_clause
                && let Value::Number(number, _) = &value.value
            {
                inputs.limit = number.parse::<f64>().ok().map(|limit| {
                    limit
                        + offset
                            .as_ref()
                            .and_then(|offset| offset.value.to_string().parse::<f64>().ok())
                            .unwrap_or(0.0)
                });
            }
        } else {
            inputs.warnings.push("Blocking aggregate/distinct costs are not optimized; no early LIMIT or index-order benefit is assumed through them.".into());
        }
        Ok(inputs)
    }
    /// Only direct-column comparisons with a compatible simple literal can bound
    /// this first B-tree implementation. Other predicates still filter/cost rows.
    pub fn local_quals(
        &self,
        bundle: &PgExportBundle,
        binding: usize,
        name: &str,
    ) -> (Vec<Expr>, bool) {
        let mut quals = vec![];
        let mut equality = false;
        for predicate in &self.local[binding] {
            if let Expr::BinaryOp { left, op, right } = predicate {
                if !matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                ) {
                    continue;
                }
                let target = ColumnRef {
                    binding,
                    name: name.into(),
                };
                let value = if self.resolve(bundle, left).as_ref() == Some(&target) {
                    right
                } else if self.resolve(bundle, right).as_ref() == Some(&target) {
                    left
                } else {
                    continue;
                };
                if compatible_literal(self.column(bundle, &target), value) {
                    quals.push(predicate.clone());
                    equality |= *op == BinaryOperator::Eq;
                }
            }
        }
        (quals, equality)
    }
}
fn compatible_literal(column: &PgColumn, expr: &Expr) -> bool {
    match expr {
        Expr::Nested(expr) => compatible_literal(column, expr),
        Expr::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr,
        } => compatible_literal(column, expr),
        Expr::Value(value) => match &value.value {
            Value::Number(..) => matches!(
                column.type_name.as_str(),
                "int2" | "int4" | "int8" | "float4" | "float8" | "numeric"
            ),
            Value::SingleQuotedString(_) => matches!(
                column.type_name.as_str(),
                "text" | "varchar" | "bpchar" | "date"
            ),
            Value::Boolean(_) => column.type_name == "bool",
            _ => false,
        },
        _ => {
            column.type_name == "date"
                && expr.to_string().to_ascii_uppercase().starts_with("DATE '")
        }
    }
}
