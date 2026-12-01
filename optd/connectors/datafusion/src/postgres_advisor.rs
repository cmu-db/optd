//! Planning-only PostgreSQL advisor. No SQL or provider scans are executed.
//!
//! This first capability accepts a single SELECT block over ordinary tables and
//! transfers only its join order. PostgreSQL remains responsible for access paths.
use std::{any::Any, collections::BTreeSet, ops::ControlFlow, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    catalog::{Session, TableProvider},
    error::{DataFusionError, Result as DFResult},
    execution::context::{SessionConfig, SessionContext},
    logical_expr::{Expr as DfExpr, TableType},
    physical_plan::ExecutionPlan,
    sql::{
        parser::Statement as DfStatement,
        sqlparser::{
            ast::{
                Expr, Ident, JoinOperator, ObjectName, Query, SetExpr, Statement, TableFactor,
                Visit, Visitor,
            },
            dialect::PostgreSqlDialect,
            tokenizer::{Token, Tokenizer, Whitespace},
        },
    },
};
use optd_core::{
    AnalysisContext, Catalog, JoinType, MemoryCatalog, Operator, OperatorData,
    OptimizerVisualizerPass, PlannedQuery, QueryContext, Relation, TableRef, TableStatistics,
};
use serde::{Deserialize, Serialize};

use crate::runner::{default_pass_manager, optimizer_context_from_logical_plan_with_catalog};

const MAX_SQL_BYTES: usize = 32 * 1024;
/// Maximum table references admitted for logical planning and `Leading` hints.
pub const MAX_RELATIONS: usize = 32;
const MAX_EXPRESSIONS: usize = 1024;
const MAX_EXPRESSION_DEPTH: usize = 48;

/// Immutable, caller-selected metadata input. Version is an artifact identity,
/// not a promise that external PostgreSQL data is frozen at that version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanningSnapshot {
    pub version: String,
    pub catalog: String,
    pub schema: String,
    pub tables: Vec<PlanningTable>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanningTable {
    pub name: String,
    pub schema: optd_core::catalog::SchemaRef,
    pub statistics: Option<TableStatistics>,
}

/// Stable source occurrence, rather than an optimizer arena handle or table ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanBinding {
    /// Original query-block ordinal. The current boundary accepts only block zero.
    pub query_block: usize,
    pub occurrence: usize,
    pub schema: String,
    pub table: String,
    pub alias: String,
}

/// One hintable tree in the original SQL query block. Direction preserves bushy joins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JoinTree {
    Scan {
        binding: ScanBinding,
    },
    Join {
        outer: Box<JoinTree>,
        inner: Box<JoinTree>,
    },
}
impl JoinTree {
    fn hint_pair(&self) -> String {
        match self {
            Self::Scan { binding } => quote_hint_identifier(&binding.alias),
            Self::Join { outer, inner } => format!("({} {})", outer.hint_pair(), inner.hint_pair()),
        }
    }
}

/// Serializable browser/API output. All plan metrics are estimates, not actuals.
#[derive(Debug, Clone, Serialize)]
pub struct PlanningResponse {
    pub catalog_version: String,
    pub original_sql: String,
    /// Empty when hint generation failed; consult `hint_error` instead.
    pub hinted_sql: String,
    pub hints: Vec<String>,
    pub join_tree: Option<JoinTree>,
    /// Optimization succeeded, but a safe hint recommendation is unavailable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint_error: Option<AdvisorError>,
    pub passes: Vec<OptimizerVisualizerPass>,
    pub warnings: Vec<String>,
    /// Optional PostgreSQL-oriented access/join fragment, separate from native IR.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub physical: Option<crate::postgres_physical::PhysicalRecommendation>,
}

/// Keep the real IR available to later backend physical planning without trying
/// to serialize trait objects or making the browser reconstruct optimizer state.
pub struct PlanningOutput {
    pub plan: PlannedQuery,
    pub response: PlanningResponse,
}

#[derive(Debug, Clone, Serialize)]
pub struct AdvisorError {
    pub code: &'static str,
    pub message: String,
}
impl AdvisorError {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}
impl std::fmt::Display for AdvisorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for AdvisorError {}

/// Optimize against supplied metadata only. Existing hints, unsupported query
/// blocks and ambiguous aliases fail explicitly; there is no execution fallback.
pub async fn plan_sql(
    snapshot: &PlanningSnapshot,
    sql: &str,
) -> Result<PlanningOutput, AdvisorError> {
    if sql.len() > MAX_SQL_BYTES {
        return Err(AdvisorError::new("sql_limit", "SQL exceeds 32 KiB"));
    }
    validate_snapshot(snapshot)?;
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize()
        .map_err(|e| AdvisorError::new("invalid_sql", e.to_string()))?;
    if tokens.iter().any(|token| {
        matches!(token,
        Token::Whitespace(Whitespace::MultiLineComment(text)) if text.trim_start().starts_with('+'))
    }) {
        return Err(AdvisorError::new(
            "existing_hints",
            "remove existing hint comments before optimization",
        ));
    }
    let config = SessionConfig::new()
        .with_default_catalog_and_schema(&snapshot.catalog, &snapshot.schema)
        .set_str("datafusion.sql_parser.dialect", "PostgreSQL")
        .set_usize(
            "datafusion.sql_parser.recursion_limit",
            MAX_EXPRESSION_DEPTH,
        );
    let session = SessionContext::new_with_config(config);
    let state = session.state();
    let DfStatement::Statement(statement) = state
        .sql_to_statement(sql, &state.config_options().sql_parser.dialect)
        .map_err(|e| AdvisorError::new("invalid_sql", e.to_string()))?
    else {
        return Err(AdvisorError::new(
            "unsupported_statement",
            "only SELECT queries are supported",
        ));
    };
    if !matches!(statement.as_ref(), Statement::Query(_)) {
        return Err(AdvisorError::new(
            "unsupported_statement",
            "only SELECT queries are supported",
        ));
    }
    let mut validator = QueryValidator::new(&snapshot.schema);
    if let ControlFlow::Break(error) = Visit::visit(statement.as_ref(), &mut validator) {
        return Err(error);
    }
    if validator.bindings.is_empty() {
        return Err(AdvisorError::new(
            "no_relations",
            "SELECT must reference at least one catalog table",
        ));
    }
    let mut aliases = BTreeSet::new();
    for binding in &validator.bindings {
        if !aliases.insert(binding.alias.clone()) {
            validator.hint_error = Some(AdvisorError::new(
                "ambiguous_alias",
                "hint generation requires distinct aliases across all occurrences",
            ));
        }
    }
    let catalog = Arc::new(MemoryCatalog::new(&snapshot.catalog, &snapshot.schema));
    let mut warnings = vec!["Join-order recommendation only; PostgreSQL chooses scan/join methods. Costs are optd work proxies, not PostgreSQL costs or measured time.".into()];
    for table in &snapshot.tables {
        let reference = TableRef::partial(snapshot.schema.as_str(), table.name.as_str());
        catalog
            .create_table(reference.clone(), table.schema.clone(), None)
            .map_err(|e| AdvisorError::new("invalid_catalog", e.to_string()))?;
        if let Some(statistics) = &table.statistics {
            catalog
                .set_table_statistics(reference, statistics.clone())
                .map_err(|e| AdvisorError::new("invalid_catalog", e.to_string()))?;
        } else {
            warnings.push(format!(
                "No supplied statistics for {}; default estimates may be used.",
                table.name
            ));
        }
        session
            .register_table(
                datafusion_common::TableReference::full(
                    snapshot.catalog.as_str(),
                    snapshot.schema.as_str(),
                    table.name.as_str(),
                ),
                Arc::new(SchemaOnlyProvider {
                    schema: table.schema.clone(),
                }),
            )
            .map_err(|e| AdvisorError::new("invalid_catalog", e.to_string()))?;
    }
    let logical = state
        .create_logical_plan(sql)
        .await
        .map_err(|e| AdvisorError::new("binding_failed", e.to_string()))?;
    let catalog: Arc<dyn Catalog> = catalog;
    let mut optimizer =
        optimizer_context_from_logical_plan_with_catalog(&session, &logical, catalog.clone())
            .await
            .map_err(|e| AdvisorError::new("unsupported_plan", e.to_string()))?;
    let mut passes = vec![
        optimizer
            .query
            .optimizer_visualizer_pass("Initial", AnalysisContext::new(catalog.clone())),
    ];
    let mut manager = default_pass_manager();
    let traces = manager
        .run_with_trace(&mut optimizer)
        .map_err(|e| AdvisorError::new("optimization_failed", e.to_string()))?;
    for trace in traces {
        let profile = trace.profile;
        passes.push(
            trace
                .query
                .optimizer_visualizer_pass(profile.pass, AnalysisContext::new(catalog.clone()))
                .with_profile(
                    profile.iteration,
                    profile.pass_index,
                    match profile.result {
                        Some(optd_core::PassResult::Changed) => "changed",
                        Some(optd_core::PassResult::Unchanged) => "unchanged",
                        None => "failed",
                    },
                    profile.duration_ms,
                ),
        );
    }
    let root = optimizer
        .query
        .root()
        .ok_or_else(|| AdvisorError::new("empty_plan", "optimizer produced no root"))?;
    let mut seen = BTreeSet::new();
    let recovered = match validator.hint_error {
        Some(error) => Err(error),
        None => recover_tree(root, &optimizer.query, None, &validator.bindings, &mut seen),
    }
    .and_then(|tree| {
        if seen.len() == validator.bindings.len() {
            Ok(tree)
        } else {
            Err(AdvisorError::new(
                "unhintable_rewrite",
                "optimized scans do not cover original table occurrences",
            ))
        }
    });
    let (join_tree, hint_error) = match recovered {
        Ok(tree) => (Some(tree), None),
        Err(error) => (None, Some(error)),
    };
    let hints = match &join_tree {
        Some(tree @ JoinTree::Join { .. }) => vec![format!("Leading({})", tree.hint_pair())],
        _ => vec![],
    };
    let hinted_sql = if hint_error.is_some() {
        String::new()
    } else if hints.is_empty() {
        sql.to_owned()
    } else {
        format!("/*+ {} */\n{sql}", hints.join(" "))
    };
    Ok(PlanningOutput {
        plan: optimizer.into_planned_query(),
        response: PlanningResponse {
            catalog_version: snapshot.version.clone(),
            original_sql: sql.into(),
            hinted_sql,
            hints,
            join_tree,
            hint_error,
            passes,
            warnings,
            physical: None,
        },
    })
}

fn validate_snapshot(snapshot: &PlanningSnapshot) -> Result<(), AdvisorError> {
    if snapshot.version.is_empty()
        || snapshot.catalog.is_empty()
        || snapshot.schema.is_empty()
        || snapshot.tables.is_empty()
        || snapshot.tables.len() > 256
    {
        return Err(AdvisorError::new(
            "invalid_catalog",
            "catalog version, namespace and 1–256 tables are required",
        ));
    }
    let mut names = BTreeSet::new();
    for table in &snapshot.tables {
        if table.name.is_empty()
            || !names.insert(&table.name)
            || table.schema.fields().is_empty()
            || table.schema.fields().len() > 256
        {
            return Err(AdvisorError::new(
                "invalid_catalog",
                "table names must be unique and have 1–256 columns",
            ));
        }
        let mut columns = BTreeSet::new();
        for field in table.schema.fields() {
            if !columns.insert(field.name()) {
                return Err(AdvisorError::new(
                    "invalid_catalog",
                    "duplicate column name",
                ));
            }
        }
        if let Some(stats) = &table.statistics {
            for (name, column) in &stats.column_statistics {
                if table.schema.field_with_name(name).is_err()
                    || stats
                        .row_count
                        .zip(column.frequency)
                        .is_some_and(|(rows, count)| count > rows)
                    || column
                        .frequency
                        .zip(column.distinct)
                        .is_some_and(|(count, distinct)| distinct > count)
                {
                    return Err(AdvisorError::new(
                        "invalid_statistics",
                        "column statistics conflict with the schema or population",
                    ));
                }
            }
        }
    }
    Ok(())
}

struct QueryValidator<'a> {
    schema: &'a str,
    bindings: Vec<ScanBinding>,
    queries: usize,
    expressions: usize,
    depth: usize,
    hint_error: Option<AdvisorError>,
}
impl<'a> QueryValidator<'a> {
    fn new(schema: &'a str) -> Self {
        Self {
            schema,
            bindings: vec![],
            queries: 0,
            expressions: 0,
            depth: 0,
            hint_error: None,
        }
    }
}
impl Visitor for QueryValidator<'_> {
    type Break = AdvisorError;
    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        self.queries += 1;
        let SetExpr::Select(select) = query.body.as_ref() else {
            return ControlFlow::Break(AdvisorError::new(
                "unsupported_block",
                "set operations are not yet hintable",
            ));
        };
        if select.into.is_some() || !query.locks.is_empty() {
            return ControlFlow::Break(AdvisorError::new(
                "unsupported_block",
                "SELECT INTO and row locks are not supported",
            ));
        }
        if self.queries != 1 || query.with.is_some() {
            self.hint_error = Some(AdvisorError::new(
                "unsupported_hint_block",
                "CTEs and subqueries can be optimized, but query-block-aware SQL hints are not supported",
            ));
        }
        for from in &select.from {
            for join in &from.joins {
                if !matches!(
                    join.join_operator,
                    JoinOperator::Join(_) | JoinOperator::Inner(_) | JoinOperator::CrossJoin(_)
                ) {
                    self.hint_error = Some(AdvisorError::new(
                        "unsupported_join",
                        "only inner/cross joins are currently hintable",
                    ));
                }
            }
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        if matches!(factor, TableFactor::Derived { .. }) {
            self.hint_error = Some(AdvisorError::new(
                "unsupported_hint_block",
                "derived tables are not supported by the hint formatter",
            ));
            return ControlFlow::Continue(());
        }
        let TableFactor::Table {
            name,
            alias,
            args: None,
            sample: None,
            version: None,
            ..
        } = factor
        else {
            return ControlFlow::Break(AdvisorError::new(
                "unsupported_relation",
                "only ordinary catalog tables are supported",
            ));
        };
        let parts = match object_parts(name) {
            Ok(parts) => parts,
            Err(error) => return ControlFlow::Break(error),
        };
        if parts.is_empty() || parts.len() > 2 || (parts.len() == 2 && parts[0] != self.schema) {
            return ControlFlow::Break(AdvisorError::new(
                "unsupported_namespace",
                "table must belong to the selected schema",
            ));
        }
        let table = parts.last().unwrap().clone();
        let alias = match alias {
            Some(alias) => {
                if !alias.columns.is_empty() {
                    self.hint_error = Some(AdvisorError::new(
                        "unsupported_alias",
                        "column alias lists are not hintable",
                    ));
                }
                normalized_ident(&alias.name)
            }
            None => Ok(table.clone()),
        };
        let alias = match alias {
            Ok(alias) => alias,
            Err(error) => return ControlFlow::Break(error),
        };
        if alias.contains("/*") || alias.contains("*/") || alias.chars().any(char::is_control) {
            self.hint_error = Some(AdvisorError::new(
                "unsafe_alias",
                "alias cannot be represented safely inside a hint comment",
            ));
        }
        self.bindings.push(ScanBinding {
            query_block: 0,
            occurrence: self.bindings.len(),
            schema: self.schema.into(),
            table,
            alias,
        });
        if self.bindings.len() > MAX_RELATIONS {
            return ControlFlow::Break(AdvisorError::new(
                "relation_limit",
                "at most 32 table references are supported for planning",
            ));
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        self.expressions += 1;
        self.depth += 1;
        if self.expressions > MAX_EXPRESSIONS || self.depth > MAX_EXPRESSION_DEPTH {
            return ControlFlow::Break(AdvisorError::new(
                "expression_limit",
                "query expression budget exceeded",
            ));
        }
        if let Expr::Function(function) = expr {
            let function_name = function.name.to_string().to_ascii_lowercase();
            if function.over.is_some()
                || !matches!(
                    function_name.as_str(),
                    "min"
                        | "max"
                        | "sum"
                        | "avg"
                        | "count"
                        | "abs"
                        | "coalesce"
                        | "nullif"
                        | "substring"
                        | "substr"
                        | "length"
                        | "date_part"
                )
            {
                return ControlFlow::Break(AdvisorError::new(
                    "unsupported_function",
                    "function is outside the planning-only allowlist",
                ));
            }
        }
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, _: &Expr) -> ControlFlow<Self::Break> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }
}

fn object_parts(name: &ObjectName) -> Result<Vec<String>, AdvisorError> {
    name.0
        .iter()
        .map(|part| match part {
            datafusion::sql::sqlparser::ast::ObjectNamePart::Identifier(ident) => {
                normalized_ident(ident)
            }
            _ => Err(AdvisorError::new(
                "unsupported_name",
                "dynamic object names are not supported",
            )),
        })
        .collect()
}
fn normalized_ident(ident: &Ident) -> Result<String, AdvisorError> {
    if ident.quote_style.is_some() {
        return Ok(ident.value.clone());
    }
    if !ident.value.is_ascii() {
        return Err(AdvisorError::new(
            "unsupported_name",
            "non-ASCII identifiers must be quoted",
        ));
    }
    Ok(ident.value.to_ascii_lowercase())
}
fn quote_hint_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}
fn recover_tree(
    op: Operator,
    ctx: &QueryContext,
    alias: Option<&str>,
    bindings: &[ScanBinding],
    seen: &mut BTreeSet<usize>,
) -> Result<JoinTree, AdvisorError> {
    match op.get(ctx) {
        OperatorData::Rename(rename) => {
            recover_tree(rename.input, ctx, Some(&rename.alias), bindings, seen)
        }
        OperatorData::Scan(scan) => {
            let alias = alias.unwrap_or(scan.table.table());
            let binding = bindings
                .iter()
                .find(|binding| binding.alias == alias && binding.table == scan.table.table())
                .ok_or_else(|| {
                    AdvisorError::new(
                        "unmapped_scan",
                        "optimized scan lost its original SQL occurrence",
                    )
                })?;
            if !seen.insert(binding.occurrence) {
                return Err(AdvisorError::new(
                    "duplicate_scan",
                    "optimized plan duplicated a SQL occurrence",
                ));
            }
            Ok(JoinTree::Scan {
                binding: binding.clone(),
            })
        }
        OperatorData::Join(join) if join.join_type == JoinType::Inner && alias.is_none() => {
            Ok(JoinTree::Join {
                outer: Box::new(recover_tree(join.outer, ctx, None, bindings, seen)?),
                inner: Box::new(recover_tree(join.inner, ctx, None, bindings, seen)?),
            })
        }
        OperatorData::CrossProduct(join) if alias.is_none() => Ok(JoinTree::Join {
            outer: Box::new(recover_tree(join.outer, ctx, None, bindings, seen)?),
            inner: Box::new(recover_tree(join.inner, ctx, None, bindings, seen)?),
        }),
        data if data.inputs().len() == 1 => {
            recover_tree(data.inputs()[0], ctx, alias, bindings, seen)
        }
        _ => Err(AdvisorError::new(
            "unhintable_rewrite",
            "optimized operator cannot map to the original join block",
        )),
    }
}

#[derive(Debug)]
struct SchemaOnlyProvider {
    schema: optd_core::catalog::SchemaRef,
}
#[async_trait]
impl TableProvider for SchemaOnlyProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> optd_core::catalog::SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _: &dyn Session,
        _: Option<&Vec<usize>>,
        _: &[DfExpr],
        _: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Execution(
            "schema-only advisor providers must never be executed".into(),
        ))
    }
}
