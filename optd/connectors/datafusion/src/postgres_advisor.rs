//! Planning-only PostgreSQL advisor. No SQL or provider scans are executed.

use std::{collections::BTreeSet, ops::ControlFlow, sync::Arc, time::Duration};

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
                Expr, Ident, JoinOperator, ObjectName, ObjectNamePart, Query, SetExpr, Statement,
                TableFactor, Visit, Visitor,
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
use tokio::time::{Instant, timeout_at};

use crate::runner::{default_pass_manager, optimizer_context_from_logical_plan_with_catalog};

const MAX_SQL_BYTES: usize = 32 * 1024;
const MAX_RELATIONS: usize = 8;
const MAX_EXPRESSIONS: usize = 1024;
const MAX_EXPRESSION_DEPTH: usize = 48;
const MAX_IDENTIFIER_BYTES: usize = 63;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Immutable, caller-selected metadata input. Version is an artifact identity,
/// not a promise that external PostgreSQL data is frozen at that version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanningSnapshot {
    /// Identity of the supplied metadata version.
    pub version: String,
    /// Request-local DataFusion catalog name.
    pub catalog: String,
    /// PostgreSQL schema used for qualified and unqualified table references.
    pub schema: String,
    pub tables: Vec<PlanningTable>,
}

/// One ordinary table in the snapshot. Names use their stored PostgreSQL spelling.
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

/// Serializable recommendation and optimizer trace. Row counts and costs are estimates.
#[derive(Debug, Clone, Serialize)]
pub struct PlanningResponse {
    pub catalog_version: String,
    pub original_sql: String,
    pub hinted_sql: String,
    pub hints: Vec<String>,
    pub join_tree: JoinTree,
    pub passes: Vec<OptimizerVisualizerPass>,
    pub warnings: Vec<String>,
}

/// Owns the optimized logical IR and its recommendation.
pub struct PlanningOutput {
    pub plan: PlannedQuery,
    pub response: PlanningResponse,
}

/// A rejected request. Match on `code` rather than the diagnostic message.
#[derive(Debug)]
pub struct AdvisorError {
    pub code: &'static str,
    pub message: String,
}
impl AdvisorError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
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

/// Plan one SELECT block against supplied metadata. Never executes the query.
///
/// Requires a Tokio runtime with time enabled. The request returns an error at the
/// 60-second deadline. A synchronous pass already running may finish in the background.
pub async fn plan_sql(
    snapshot: &PlanningSnapshot,
    sql: &str,
) -> Result<PlanningOutput, AdvisorError> {
    plan_before(snapshot, sql, Instant::now() + REQUEST_TIMEOUT).await
}

async fn plan_before(
    snapshot: &PlanningSnapshot,
    sql: &str,
    deadline: Instant,
) -> Result<PlanningOutput, AdvisorError> {
    check_deadline(deadline)?;
    if sql.len() > MAX_SQL_BYTES {
        return Err(AdvisorError::new("sql_limit", "SQL exceeds 32 KiB"));
    }
    if sql.contains('\0') {
        return Err(AdvisorError::new("invalid_sql", "SQL contains a NUL byte"));
    }
    validate_snapshot(snapshot)?;
    let runtime = tokio::runtime::Handle::try_current()
        .map_err(|e| AdvisorError::new("planning_failed", e.to_string()))?;
    let snapshot = snapshot.clone();
    let sql = sql.to_owned();
    let mut job = tokio::task::spawn_blocking(move || {
        runtime.block_on(plan_request(&snapshot, &sql, deadline))
    });
    match timeout_at(deadline, &mut job).await {
        Ok(result) => {
            check_deadline(deadline)?;
            result.map_err(|e| AdvisorError::new("planning_failed", e.to_string()))?
        }
        Err(_) => {
            job.abort();
            Err(timeout_error())
        }
    }
}

fn timeout_error() -> AdvisorError {
    AdvisorError::new(
        "planning_timeout",
        "planning exceeded the 60-second deadline",
    )
}

fn check_deadline(deadline: Instant) -> Result<(), AdvisorError> {
    if Instant::now() >= deadline {
        Err(timeout_error())
    } else {
        Ok(())
    }
}

async fn plan_request(
    snapshot: &PlanningSnapshot,
    sql: &str,
    deadline: Instant,
) -> Result<PlanningOutput, AdvisorError> {
    check_deadline(deadline)?;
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
            4 * MAX_EXPRESSION_DEPTH,
        );
    let session = SessionContext::new_with_config(config);
    let state = session.state();
    let statement = state
        .sql_to_statement(sql, &state.config_options().sql_parser.dialect)
        .map_err(|e| AdvisorError::new("invalid_sql", e.to_string()))?;
    let DfStatement::Statement(query) = &statement else {
        return Err(AdvisorError::new(
            "unsupported_statement",
            "only SELECT queries are supported",
        ));
    };
    if !matches!(query.as_ref(), Statement::Query(_)) {
        return Err(AdvisorError::new(
            "unsupported_statement",
            "only SELECT queries are supported",
        ));
    }
    let mut validator = QueryValidator::new(&snapshot.schema);
    if let ControlFlow::Break(error) = Visit::visit(query.as_ref(), &mut validator) {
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
        if !aliases.insert(binding.alias.as_str()) {
            return Err(AdvisorError::new(
                "ambiguous_alias",
                "each table occurrence needs a distinct alias",
            ));
        }
    }
    check_deadline(deadline)?;
    let catalog = Arc::new(MemoryCatalog::new(&snapshot.catalog, &snapshot.schema));
    let mut warnings = vec!["Only join order is recommended. PostgreSQL chooses access paths and join methods. optd costs do not measure PostgreSQL work or time.".into()];
    for table in &snapshot.tables {
        let reference = TableRef::partial(snapshot.schema.as_str(), table.name.as_str());
        catalog
            .create_table(reference.clone(), table.schema.clone(), None)
            .map_err(|e| AdvisorError::new("invalid_catalog", e.to_string()))?;
        if let Some(statistics) = &table.statistics {
            catalog
                .set_table_statistics(reference, statistics.clone())
                .map_err(|e| AdvisorError::new("invalid_catalog", e.to_string()))?;
        } else if validator
            .bindings
            .iter()
            .any(|binding| binding.table == table.name)
        {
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
        .statement_to_plan(statement)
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
    check_deadline(deadline)?;
    let traces = default_pass_manager()
        .run_with_trace(&mut optimizer)
        .map_err(|e| AdvisorError::new("optimization_failed", e.to_string()))?;
    for trace in traces {
        check_deadline(deadline)?;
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
    let join_tree = recover_tree(root, &optimizer.query, None, &validator.bindings, &mut seen)?;
    if seen.len() != validator.bindings.len() {
        return Err(AdvisorError::new(
            "unhintable_rewrite",
            "optimized scans do not cover original table occurrences",
        ));
    }
    let (hints, hinted_sql) = match &join_tree {
        JoinTree::Join { .. } => {
            let hint = format!("Leading({})", join_tree.hint_pair());
            let hinted_sql = format!("/*+ {hint} */\n{sql}");
            (vec![hint], hinted_sql)
        }
        JoinTree::Scan { .. } => (Vec::new(), sql.to_owned()),
    };
    Ok(PlanningOutput {
        plan: optimizer.into_planned_query(),
        response: PlanningResponse {
            catalog_version: snapshot.version.clone(),
            original_sql: sql.into(),
            hinted_sql,
            hints,
            join_tree,
            passes,
            warnings,
        },
    })
}

fn validate_snapshot(snapshot: &PlanningSnapshot) -> Result<(), AdvisorError> {
    if snapshot.version.trim().is_empty()
        || snapshot.catalog.is_empty()
        || snapshot.catalog.contains('\0')
        || !valid_pg_name(&snapshot.schema)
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
        if !valid_pg_name(&table.name)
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
            if !valid_pg_name(field.name()) || !columns.insert(field.name()) {
                return Err(AdvisorError::new(
                    "invalid_catalog",
                    "invalid or duplicate column name",
                ));
            }
        }
        if let Some(stats) = &table.statistics {
            for (name, column) in &stats.column_statistics {
                if table.schema.field_with_name(name).is_err()
                    || stats
                        .row_count
                        .zip(column.distinct)
                        .is_some_and(|(rows, distinct)| distinct > rows)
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
}
impl<'a> QueryValidator<'a> {
    fn new(schema: &'a str) -> Self {
        Self {
            schema,
            bindings: vec![],
            queries: 0,
            expressions: 0,
            depth: 0,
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
        if self.queries != 1
            || query.with.is_some()
            || select.into.is_some()
            || !query.locks.is_empty()
        {
            return ControlFlow::Break(AdvisorError::new(
                "unsupported_block",
                "CTEs, subqueries, SELECT INTO, and row locks are not supported",
            ));
        }
        for from in &select.from {
            for join in &from.joins {
                if !matches!(
                    join.join_operator,
                    JoinOperator::Join(_) | JoinOperator::Inner(_) | JoinOperator::CrossJoin(_)
                ) {
                    return ControlFlow::Break(AdvisorError::new(
                        "unsupported_join",
                        "only inner/cross joins are currently hintable",
                    ));
                }
            }
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            sample: None,
            version: None,
            with_ordinality: false,
            json_path: None,
            with_hints,
            index_hints,
            partitions,
        } = factor
        else {
            return ControlFlow::Break(AdvisorError::new(
                "unsupported_relation",
                "only ordinary catalog tables are supported",
            ));
        };
        if !(with_hints.is_empty() && index_hints.is_empty() && partitions.is_empty()) {
            return ControlFlow::Break(AdvisorError::new(
                "unsupported_relation",
                "table modifiers are not supported",
            ));
        }
        // sqlparser can read `ONLY a` as table `ONLY` with alias `a`.
        if let [ObjectNamePart::Identifier(ident)] = name.0.as_slice()
            && ident.quote_style.is_none()
            && ident.value.eq_ignore_ascii_case("ONLY")
        {
            return ControlFlow::Break(AdvisorError::new(
                "unsupported_relation",
                "PostgreSQL ONLY relation modifiers are not supported",
            ));
        }
        let parts = match object_parts(name) {
            Ok(parts) => parts,
            Err(error) => return ControlFlow::Break(error),
        };
        let table = match parts.as_slice() {
            [table] => table.clone(),
            [schema, table] if schema == self.schema => table.clone(),
            _ => {
                return ControlFlow::Break(AdvisorError::new(
                    "unsupported_namespace",
                    "table must belong to the selected schema",
                ));
            }
        };
        let alias = match alias {
            Some(alias) if alias.columns.is_empty() => normalized_ident(&alias.name),
            None => Ok(table.clone()),
            _ => Err(AdvisorError::new(
                "unsupported_alias",
                "column alias lists are not supported",
            )),
        };
        let alias = match alias {
            Ok(alias) => alias,
            Err(error) => return ControlFlow::Break(error),
        };
        if alias.contains("/*") || alias.contains("*/") || alias.chars().any(char::is_control) {
            return ControlFlow::Break(AdvisorError::new(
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
                "at most eight table occurrences are supported",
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
            ObjectNamePart::Identifier(ident) => normalized_ident(ident),
            _ => Err(AdvisorError::new(
                "unsupported_name",
                "dynamic object names are not supported",
            )),
        })
        .collect()
}
fn valid_pg_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= MAX_IDENTIFIER_BYTES && !name.contains('\0')
}

fn normalized_ident(ident: &Ident) -> Result<String, AdvisorError> {
    if !valid_pg_name(&ident.value) {
        return Err(AdvisorError::new(
            "unsupported_name",
            "relation identifiers must contain 1–63 bytes",
        ));
    }
    if ident.quote_style == Some('"') {
        return Ok(ident.value.clone());
    }
    if ident.quote_style.is_some() {
        return Err(AdvisorError::new(
            "unsupported_name",
            "unsupported identifier quote",
        ));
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
    let data = op.get(ctx);
    if !data.is_logical() {
        return Err(AdvisorError::new(
            "unhintable_rewrite",
            "the advisor requires a logical plan",
        ));
    }
    match data {
        OperatorData::Rename(rename) if alias.is_none() => {
            recover_tree(rename.input, ctx, Some(&rename.alias), bindings, seen)
        }
        OperatorData::Scan(scan) => {
            let alias = alias.unwrap_or(scan.table.table());
            let binding = bindings
                .iter()
                .find(|binding| {
                    binding.alias == alias
                        && binding.table == scan.table.table()
                        && scan
                            .table
                            .schema()
                            .is_none_or(|schema| schema == binding.schema)
                })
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
        OperatorData::Rename(_) => Err(AdvisorError::new(
            "unhintable_rewrite",
            "optimized scan has multiple aliases",
        )),
        data if let [input] = data.inputs().as_slice() => {
            recover_tree(*input, ctx, alias, bindings, seen)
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
    fn schema(&self) -> optd_core::catalog::SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _: &dyn Session,
        _: Option<&[usize]>,
        _: &[DfExpr],
        _: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        #[cfg(test)]
        tests::SCAN_CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Err(DataFusionError::Execution(
            "schema-only advisor providers must never be executed".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    pub(super) static SCAN_CALLS: AtomicUsize = AtomicUsize::new(0);

    fn snapshot() -> PlanningSnapshot {
        PlanningSnapshot {
            version: "no-scans".into(),
            catalog: "pg".into(),
            schema: "public".into(),
            tables: vec![PlanningTable {
                name: "a".into(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                statistics: None,
            }],
        }
    }

    #[tokio::test]
    async fn planning_a_self_join_never_calls_scan() {
        let sql = "SELECT p.id FROM public.a p JOIN public.a c ON p.id=c.id";
        assert_eq!(
            plan_sql(&snapshot(), sql)
                .await
                .unwrap()
                .response
                .hints
                .len(),
            1
        );
        assert_eq!(SCAN_CALLS.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn deadline_includes_time_queued_for_the_blocking_pool() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (release, occupy) = std::sync::mpsc::channel();
            let worker = tokio::task::spawn_blocking(move || occupy.recv());
            let deadline = Instant::now() + Duration::from_millis(25);
            let result = plan_before(&snapshot(), "SELECT * FROM a", deadline).await;
            release.send(()).unwrap();
            worker.await.unwrap().unwrap();
            assert_eq!(result.err().unwrap().code, "planning_timeout");
        });
    }
}
