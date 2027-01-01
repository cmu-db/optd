//! SQL fragments for selected operators. Bind columns by IR handle, not by name.
use std::{
    collections::HashMap,
    fmt::{self, Write},
};

use datafusion::{
    arrow::{datatypes::DataType, temporal_conversions::date32_to_datetime},
    sql::sqlparser::ast::Value,
};
use optd_core::{
    AggregateExpr, AggregateFunction, BinaryOp, Column, Execution, Expr, ExprData, NaryOp,
    OperatorData, QueryContext, ScalarFunction, ScalarValue, UnaryOp, physical::ScanMethod,
};
use serde::Serialize;

const MAX_ITEMS: usize = 16;
const MAX_SQL_BYTES: usize = 1024;
const MAX_EXPR_NODES: usize = 128;
const MAX_EXPR_DEPTH: usize = 32;
const MAX_DETAILS_BYTES: usize = 32 * 1024;

#[derive(Default, Serialize)]
pub(super) struct Details {
    #[serde(skip_serializing_if = "Option::is_none")]
    join_conditions: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    filters: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    group_by: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    aggregates: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    index_conditions: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outputs: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sort_keys: Option<Vec<String>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Binding<'a> {
    Relation(&'a str),
    Computed(Expr),
    Aggregate(&'a AggregateExpr),
}

pub(super) struct Renderer<'a> {
    query: &'a QueryContext,
    columns: HashMap<Column, Option<Binding<'a>>>,
    bytes_left: usize,
}

impl<'a> Renderer<'a> {
    pub(super) fn new(query: &'a QueryContext) -> Self {
        Self {
            query,
            columns: HashMap::new(),
            bytes_left: MAX_DETAILS_BYTES,
        }
    }

    pub(super) fn bind(&mut self, data: &'a OperatorData, scan_alias: Option<&'a str>) {
        let mut bind = |column, binding| {
            self.columns
                .entry(column)
                .and_modify(|old| {
                    if *old != Some(binding) {
                        *old = None;
                    }
                })
                .or_insert(Some(binding));
        };
        match data {
            OperatorData::Scan(scan) => {
                let alias = scan_alias.unwrap_or(scan.table.table());
                for &col in &scan.columns {
                    bind(col, Binding::Relation(alias));
                }
            }
            OperatorData::Rename(rename) => {
                for &(col, _) in &rename.defs {
                    bind(col, Binding::Relation(&rename.alias));
                }
            }
            OperatorData::Map(map) => {
                for &(col, expr) in &map.computations {
                    bind(col, Binding::Computed(expr));
                }
            }
            OperatorData::Aggregation(agg) => {
                for (col, expr) in &agg.aggregates {
                    bind(*col, Binding::Aggregate(expr));
                }
            }
            _ => {}
        }
    }

    pub(super) fn details(&mut self, data: &OperatorData) -> Option<Details> {
        if data.is_logical() || self.bytes_left == 0 {
            return None;
        }
        let mut details = Details::default();
        match data {
            OperatorData::Join(join) => details.join_conditions = self.conditions(join.on),
            OperatorData::Selection(filter) => details.filters = self.conditions(filter.predicate),
            OperatorData::Scan(scan) => {
                if let Execution::Physical {
                    method: ScanMethod::BTree(path),
                    ..
                } = &scan.execution
                {
                    details.index_conditions =
                        self.list(&path.bounds, |sql, bound| sql.expr(bound.predicate, 1));
                }
                details.outputs = self.list(&scan.columns, |sql, &col| sql.column(col, 1));
            }
            OperatorData::Projection(projection) => {
                details.outputs = self.list(&projection.columns, |sql, &col| sql.column(col, 1));
            }
            OperatorData::Map(map) => {
                details.outputs = self.list(&map.computations, |sql, &(_, expr)| sql.expr(expr, 1));
            }
            OperatorData::Aggregation(agg) => {
                details.group_by = self.list(&agg.keys, |sql, &key| sql.expr(key, 1));
                details.aggregates =
                    self.list(&agg.aggregates, |sql, (_, expr)| sql.aggregate(expr, 1));
            }
            OperatorData::Sort(sort) => {
                details.sort_keys = self.list(&sort.keys, |sql, key| {
                    sql.expr(key.expr, 1)?;
                    write!(
                        sql,
                        " {} {}",
                        match key.direction {
                            optd_core::SortDirection::Asc => "ASC",
                            optd_core::SortDirection::Desc => "DESC",
                        },
                        match key.nulls {
                            optd_core::NullOrdering::First => "NULLS FIRST",
                            optd_core::NullOrdering::Last => "NULLS LAST",
                        }
                    )
                });
            }
            _ => return None,
        };
        let size = serde_json::to_vec(&details).ok()?.len();
        if size == 2 {
            return None;
        }
        self.bytes_left = self.bytes_left.checked_sub(size + ",\"details\":".len())?;
        Some(details)
    }

    fn list<T>(
        &self,
        items: &[T],
        mut render: impl FnMut(&mut Sql<'_, '_>, &T) -> fmt::Result,
    ) -> Option<Vec<String>> {
        if items.is_empty() || items.len() > MAX_ITEMS {
            return None;
        }
        items
            .iter()
            .map(|item| {
                let mut sql = Sql {
                    renderer: self,
                    text: String::new(),
                    remaining: MAX_EXPR_NODES,
                };
                render(&mut sql, item).ok()?;
                Some(sql.text)
            })
            .collect()
    }

    fn conditions(&self, root: Expr) -> Option<Vec<String>> {
        let mut stack = vec![(root, 1)];
        let mut items = Vec::new();
        let mut visited = 0;
        while let Some((expr, depth)) = stack.pop() {
            visited += 1;
            if depth > MAX_EXPR_DEPTH || visited > MAX_EXPR_NODES {
                return None;
            }
            if let ExprData::Nary {
                op: NaryOp::And,
                exprs,
            } = expr.get(self.query)
            {
                if exprs.is_empty() || exprs.len() > MAX_ITEMS - items.len() - stack.len() {
                    return None;
                }
                stack.extend(exprs.iter().rev().map(|&expr| (expr, depth + 1)));
            } else {
                items.push(expr);
            }
        }
        self.list(&items, |sql, &expr| sql.expr(expr, 1))
    }
}

struct Sql<'a, 'q> {
    renderer: &'a Renderer<'q>,
    text: String,
    remaining: usize,
}

impl Write for Sql<'_, '_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if text.len() > MAX_SQL_BYTES - self.text.len() {
            return Err(fmt::Error);
        }
        self.text.push_str(text);
        Ok(())
    }
}

impl Sql<'_, '_> {
    fn step(&mut self, depth: usize) -> fmt::Result {
        if depth > MAX_EXPR_DEPTH {
            return Err(fmt::Error);
        }
        self.remaining = self.remaining.checked_sub(1).ok_or(fmt::Error)?;
        Ok(())
    }

    fn quoted(&mut self, text: &str, quote: char) -> fmt::Result {
        if text.len() > MAX_SQL_BYTES || text.contains('\0') {
            return Err(fmt::Error);
        }
        self.write_char(quote)?;
        for part in text.split_inclusive(quote) {
            self.write_str(part)?;
            if part.ends_with(quote) {
                self.write_char(quote)?;
            }
        }
        self.write_char(quote)
    }

    fn column(&mut self, col: Column, depth: usize) -> fmt::Result {
        self.step(depth)?;
        match self
            .renderer
            .columns
            .get(&col)
            .copied()
            .flatten()
            .ok_or(fmt::Error)?
        {
            Binding::Relation(alias) => {
                self.quoted(alias, '"')?;
                self.write_char('.')?;
                self.quoted(&col.get(self.renderer.query).name, '"')
            }
            Binding::Computed(expr) => self.expr(expr, depth + 1),
            Binding::Aggregate(agg) => self.aggregate(agg, depth + 1),
        }
    }

    fn expr(&mut self, expr: Expr, depth: usize) -> fmt::Result {
        self.step(depth)?;
        let child = depth + 1;
        match expr.get(self.renderer.query) {
            ExprData::ColumnRef(col) => self.column(*col, child),
            ExprData::Literal(value) => self.value(value),
            ExprData::Unary { op, expr } => {
                self.write_char('(')?;
                self.write_str(match op {
                    UnaryOp::Not => "NOT ",
                    UnaryOp::Negate => "- ",
                    _ => "",
                })?;
                self.expr(*expr, child)?;
                self.write_str(match op {
                    UnaryOp::IsNull => " IS NULL)",
                    UnaryOp::IsNotNull => " IS NOT NULL)",
                    _ => ")",
                })
            }
            ExprData::Binary { op, left, right } => self.infix(*left, binary(*op), *right, child),
            ExprData::Nary { op, exprs } if !exprs.is_empty() => {
                self.write_char('(')?;
                self.exprs(
                    exprs,
                    match op {
                        NaryOp::And => " AND ",
                        NaryOp::Or => " OR ",
                    },
                    child,
                )?;
                self.write_char(')')
            }
            ExprData::Cast { expr, ty } => {
                self.write_str("CAST(")?;
                self.expr(*expr, child)?;
                self.write_str(" AS ")?;
                self.ty(ty)?;
                self.write_char(')')
            }
            ExprData::CaseWhen {
                when_then,
                else_expr,
            } if !when_then.is_empty() => {
                self.write_str("CASE")?;
                for (when, then) in when_then {
                    self.write_str(" WHEN ")?;
                    self.expr(*when, child)?;
                    self.write_str(" THEN ")?;
                    self.expr(*then, child)?;
                }
                if let Some(expr) = else_expr {
                    self.write_str(" ELSE ")?;
                    self.expr(*expr, child)?;
                }
                self.write_str(" END")
            }
            ExprData::ScalarFunction { function, args } => {
                let name = match function {
                    ScalarFunction::Abs => "abs",
                    ScalarFunction::Lower => "lower",
                    ScalarFunction::Upper => "upper",
                    ScalarFunction::Coalesce => "coalesce",
                    ScalarFunction::Extension(name)
                        if matches!(
                            name.as_str(),
                            "abs" | "lower" | "upper" | "coalesce" | "length" | "substring"
                        ) =>
                    {
                        name
                    }
                    ScalarFunction::Extension(_) => return Err(fmt::Error),
                };
                write!(self, "{name}(")?;
                self.exprs(args, ", ", child)?;
                self.write_char(')')
            }
            ExprData::Like {
                negated,
                expr,
                pattern,
                case_insensitive,
            } => {
                let op = match (*negated, *case_insensitive) {
                    (false, false) => "LIKE",
                    (true, false) => "NOT LIKE",
                    (false, true) => "ILIKE",
                    (true, true) => "NOT ILIKE",
                };
                self.infix(*expr, op, *pattern, child)
            }
            _ => Err(fmt::Error),
        }
    }

    fn exprs(&mut self, exprs: &[Expr], sep: &str, depth: usize) -> fmt::Result {
        for (i, &expr) in exprs.iter().enumerate() {
            if i > 0 {
                self.write_str(sep)?;
            }
            self.expr(expr, depth)?;
        }
        Ok(())
    }

    fn infix(&mut self, left: Expr, op: &str, right: Expr, depth: usize) -> fmt::Result {
        self.write_char('(')?;
        self.expr(left, depth)?;
        write!(self, " {op} ")?;
        self.expr(right, depth)?;
        self.write_char(')')
    }

    fn aggregate(&mut self, aggregate: &AggregateExpr, depth: usize) -> fmt::Result {
        self.step(depth)?;
        match aggregate {
            AggregateExpr::CountStar => self.write_str("count(*)"),
            AggregateExpr::Func {
                func,
                arg,
                distinct,
            } if !matches!(func, AggregateFunction::Extension(_)) => {
                write!(self, "{func}(")?;
                if *distinct {
                    self.write_str("DISTINCT ")?;
                }
                self.expr(*arg, depth + 1)?;
                self.write_char(')')
            }
            _ => Err(fmt::Error),
        }
    }

    fn value(&mut self, value: &ScalarValue) -> fmt::Result {
        match value {
            ScalarValue::Null(ty) => {
                self.write_str("CAST(NULL AS ")?;
                self.ty(ty)?;
                self.write_char(')')
            }
            ScalarValue::Boolean(b) => self.write_str(if *b { "TRUE" } else { "FALSE" }),
            ScalarValue::Int32(n) => write!(self, "{n}"),
            ScalarValue::Int64(n) => write!(self, "{n}"),
            ScalarValue::Float64(n) if n.is_finite() => {
                write!(self, "CAST({n:?} AS DOUBLE PRECISION)")
            }
            ScalarValue::Decimal128 {
                value,
                precision,
                scale,
            } => write!(
                self,
                "CAST({value}e{} AS NUMERIC({precision}, {scale}))",
                -i16::from(*scale)
            ),
            ScalarValue::Date32(days) => {
                let date = date32_to_datetime(*days)
                    .ok_or(fmt::Error)?
                    .date()
                    .to_string();
                if date.len() != 10 || date.starts_with("0000-") {
                    return Err(fmt::Error);
                }
                write!(self, "DATE '{date}'")
            }
            ScalarValue::Utf8(s) if s.contains(['\\', '\n', '\r', '\t']) => {
                if s.len() > MAX_SQL_BYTES || s.contains('\0') {
                    return Err(fmt::Error);
                }
                write!(self, "{}", Value::EscapedStringLiteral(s.clone()))
            }
            ScalarValue::Utf8(s) => self.quoted(s, '\''),
            ScalarValue::IntervalMonthDayNano {
                months,
                days,
                nanoseconds,
            } if nanoseconds % 1000 == 0 => {
                write!(
                    self,
                    "INTERVAL '{months} months {days} days {} microseconds'",
                    nanoseconds / 1000
                )
            }
            ScalarValue::IntervalDayTime { days, milliseconds } => {
                write!(self, "INTERVAL '{days} days {milliseconds} milliseconds'")
            }
            _ => Err(fmt::Error),
        }
    }

    fn ty(&mut self, ty: &DataType) -> fmt::Result {
        self.write_str(match ty {
            DataType::Boolean => "BOOLEAN",
            DataType::Int16 => "SMALLINT",
            DataType::Int32 => "INTEGER",
            DataType::Int64 => "BIGINT",
            DataType::Float32 => "REAL",
            DataType::Float64 => "DOUBLE PRECISION",
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "TEXT",
            DataType::Date32 => "DATE",
            DataType::Interval(_) => "INTERVAL",
            DataType::Decimal128(p, s) => return write!(self, "NUMERIC({p}, {s})"),
            _ => return Err(fmt::Error),
        })
    }
}

fn binary(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Eq => "=",
        BinaryOp::IsNotDistinctFrom => "IS NOT DISTINCT FROM",
        BinaryOp::NotEq => "<>",
        BinaryOp::Lt => "<",
        BinaryOp::LtEq => "<=",
        BinaryOp::Gt => ">",
        BinaryOp::GtEq => ">=",
        BinaryOp::Add => "+",
        BinaryOp::Subtract => "-",
        BinaryOp::Multiply => "*",
        BinaryOp::Divide => "/",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use optd_core::{
        Aggregation, ColumnData, Map, NullOrdering, Scan, Sort, SortDirection, SortKey, TableRef,
        physical::{AggregateMethod, AggregateStage, AggregateStrategy},
    };
    use serde_json::{json, to_value};
    use std::num::NonZeroUsize;

    #[test]
    fn renders_grouped_and_sorted_physical_ir_with_sql_bindings() {
        let mut query = QueryContext::default();
        let col = ColumnData::with_qualifier("Key", DataType::Int64, "private.catalog.base_table")
            .add(&mut query);
        let out = ColumnData::new("generated output name", DataType::Int64).add(&mut query);
        let key = ExprData::ColumnRef(col).add(&mut query);
        let agg_ref = ExprData::ColumnRef(out).add(&mut query);
        let scan = OperatorData::Scan(Scan {
            execution: Execution::Physical {
                method: ScanMethod::Sequential {
                    parallel_aware: false,
                },
                parallelism: NonZeroUsize::MIN,
            },
            table: TableRef::bare("base_table"),
            columns: vec![col],
        })
        .add(&mut query);
        let agg = OperatorData::Aggregation(Aggregation {
            execution: Execution::Physical {
                method: AggregateMethod {
                    strategy: AggregateStrategy::Hash,
                    stage: AggregateStage::Single,
                },
                parallelism: NonZeroUsize::MIN,
            },
            keys: vec![key],
            aggregates: vec![(
                out,
                AggregateExpr::Func {
                    func: AggregateFunction::Count,
                    arg: key,
                    distinct: true,
                },
            )],
            input: scan,
        })
        .add(&mut query);
        let sort = OperatorData::Sort(Sort {
            execution: Execution::Physical {
                method: (),
                parallelism: NonZeroUsize::MIN,
            },
            keys: vec![SortKey {
                expr: agg_ref,
                direction: SortDirection::Desc,
                nulls: NullOrdering::Last,
            }],
            input: agg,
        })
        .add(&mut query);
        let mut renderer = Renderer::new(&query);
        renderer.bind(scan.get(&query), Some("A\"lias"));
        renderer.bind(agg.get(&query), None);
        assert_eq!(
            to_value(renderer.details(agg.get(&query))).unwrap(),
            json!({
                "group_by":[r#""A""lias"."Key""#],
                "aggregates":[r#"count(DISTINCT "A""lias"."Key")"#],
            })
        );
        assert_eq!(
            to_value(renderer.details(sort.get(&query))).unwrap(),
            json!({
                "sort_keys":[r#"count(DISTINCT "A""lias"."Key") DESC NULLS LAST"#],
            })
        );
    }

    #[test]
    fn omits_unavailable_fields_and_caps_total_serialized_details() {
        let mut query = QueryContext::default();
        let value = ExprData::Literal(ScalarValue::Utf8("\\".repeat(450))).add(&mut query);
        let out = ColumnData::new("out", DataType::Utf8).add(&mut query);
        let input = OperatorData::Scan(Scan {
            execution: Execution::Logical,
            table: TableRef::bare("t"),
            columns: vec![],
        })
        .add(&mut query);
        let map = Map {
            execution: Execution::Physical {
                method: (),
                parallelism: NonZeroUsize::MIN,
            },
            computations: vec![(out, value)],
            input,
        };
        let many = OperatorData::Map(Map {
            computations: vec![(out, value); MAX_ITEMS + 1],
            ..map.clone()
        });
        let mut root = value;
        for _ in 0..=MAX_EXPR_DEPTH {
            root = ExprData::Unary {
                op: UnaryOp::IsNull,
                expr: root,
            }
            .add(&mut query);
        }
        let deep = OperatorData::Map(Map {
            computations: vec![(out, root)],
            ..map.clone()
        });
        let map = OperatorData::Map(map);
        let mut renderer = Renderer::new(&query);
        assert!(renderer.details(&many).is_none());
        assert!(renderer.details(&deep).is_none());
        assert!(renderer.details(input.get(&query)).is_none());
        let used = (0..64)
            .map_while(|_| renderer.details(&map))
            .map(|details| serde_json::to_vec(&details).unwrap().len() + ",\"details\":".len())
            .sum::<usize>();
        assert!(((MAX_DETAILS_BYTES - 2047)..=MAX_DETAILS_BYTES).contains(&used));
        assert!(renderer.details(&map).is_none());
    }
}
