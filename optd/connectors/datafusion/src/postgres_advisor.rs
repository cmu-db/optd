//! Planning-only PostgreSQL advisor. No SQL or provider scans are executed.

mod heap_pages;

use std::{collections::BTreeSet, ops::ControlFlow, sync::Arc, time::Duration};

pub use crate::postgres_physical::{PhysicalAdvice, PhysicalAdviceScope};
use crate::{
    postgres_import::{PgPhysicalSettings, ValidatedImport},
    postgres_physical::{join_hint, scan_hint},
};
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
    AnalysisContext, BaseFilterPolicy, Catalog, JoinType, MemoryCatalog, Operator, OperatorData,
    OperatorRewriteAdaptor, OptimizerVisualizerNode, OptimizerVisualizerPass, PhysicalDecision,
    PhysicalPlanningResult, PlannedQuery, QueryContext, Relation, TableRef, TableStatistics,
    optimize::predicate_pushdown::PushFilterThroughScanRename,
    physical::postgres::search::{PostgresPhysicalPlanning, SearchOptions},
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
    /// Absent when no physical planner was requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub physical: Option<PhysicalAdvice>,
    pub warnings: Vec<String>,
}

/// Owns the optimized IR and its recommendation. A full physical winner stays
/// active. A join-subtree winner is retained separately from the active logical root.
pub struct PlanningOutput {
    pub plan: PlannedQuery,
    /// Logical root and terminal decision in the same arena as `plan`.
    pub physical: Option<PhysicalPlanningResult>,
    pub response: PlanningResponse,
}

/// A rejected request. Match on `code` rather than the diagnostic message.
#[derive(Debug)]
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

/// Plan one SELECT block against supplied metadata. Never executes the query.
///
/// Requires a Tokio runtime with time enabled. The request returns an error at the
/// 60-second deadline. A synchronous pass already running may finish in the background.
pub async fn plan_sql(
    snapshot: &PlanningSnapshot,
    sql: &str,
) -> Result<PlanningOutput, AdvisorError> {
    plan_before(snapshot, sql, Instant::now() + REQUEST_TIMEOUT, None).await
}

/// Plan against one validated export. Format 2 opts into serial fixed-tree search;
/// format 1 retains logical-only advice. No catalog files or database are needed.
pub async fn plan_imported_sql(
    import: &ValidatedImport,
    sql: &str,
) -> Result<PlanningOutput, AdvisorError> {
    plan_export(import, sql, ExportRoute::Registered).await
}

/// Plan a bounded web upload. Compare eligible hash orientations using the exported
/// worker limits, but leave worker selection to PostgreSQL and report serial costs.
pub async fn plan_upload_sql(
    import: &ValidatedImport,
    sql: &str,
) -> Result<PlanningOutput, AdvisorError> {
    plan_export(import, sql, ExportRoute::Upload).await
}

enum ExportRoute {
    Registered,
    Upload,
}

fn parallel_settings(import: &ValidatedImport) -> Option<&PgPhysicalSettings> {
    import
        .bundle()
        .settings
        .physical
        .as_ref()
        .filter(|p| p.max_parallel_workers > 0 && p.max_worker_processes > 0)
}

fn upload_search_options(import: &ValidatedImport) -> SearchOptions {
    let options = SearchOptions::default();
    match parallel_settings(import) {
        Some(physical) if import.parallel_worker_limit() > 0 => {
            outer_degree_options(import, options, physical)
        }
        _ => options,
    }
}

fn outer_degree_options(
    import: &ValidatedImport,
    options: SearchOptions,
    physical: &PgPhysicalSettings,
) -> SearchOptions {
    let pool = physical
        .max_parallel_workers
        .min(physical.max_worker_processes);
    options
        .with_hash_comparison(import.hash_column_widths())
        .with_outer_degree_guard(
            physical.min_parallel_table_scan_bytes,
            import.parallel_worker_overrides(),
            pool as usize,
        )
}

async fn plan_export(
    import: &ValidatedImport,
    sql: &str,
    route: ExportRoute,
) -> Result<PlanningOutput, AdvisorError> {
    let deadline = Instant::now() + REQUEST_TIMEOUT;
    let planner = if import.bundle().format_version == 2 {
        let planner = PostgresPhysicalPlanning {
            metadata: import
                .planning_metadata()
                .map_err(|e| AdvisorError::new(e.code, e.message))?,
            required: Default::default(),
        };
        let options = match route {
            ExportRoute::Registered => SearchOptions::default(),
            ExportRoute::Upload => upload_search_options(import),
        };
        Some((planner, options))
    } else {
        None
    };
    let mut output = plan_before(import.snapshot(), sql, deadline, planner).await?;
    output
        .response
        .warnings
        .extend_from_slice(import.warnings());
    Ok(output)
}

/// Logical search for a trusted local benchmark. Never switch based on query size.
#[derive(Clone, Copy, Debug, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkSearch {
    /// Use the same normalization and DPhyp passes as the public advisor.
    #[default]
    Dphyp,
    /// Separate heuristic configuration, never a fallback from DPhyp.
    Greedy,
}

/// Trusted local benchmarks only. Returns no hints unless the entire physical plan was selected.
/// Run in a supervised one-shot process, not in an HTTP handler.
pub async fn plan_benchmark_sql(
    import: &ValidatedImport,
    sql: &str,
    search: BenchmarkSearch,
) -> Result<PlanningOutput, AdvisorError> {
    plan_benchmark_sql_with_options(import, sql, search, BenchmarkJoinPolicies::default()).await
}

/// Independent physical opt-ins for the local benchmark. The default enables none.
#[derive(Clone, Copy, Debug, Default)]
pub struct BenchmarkJoinPolicies {
    /// Use page-based estimates for missing unique B-tree heights.
    pub estimate_missing_index_heights: bool,
    /// Consider a parameterized unique B-tree probe in the opposite direction.
    pub bidirectional_index_probes: bool,
    /// Reprice selected spilling private hash joins with the other build side.
    pub reverse_spilling_hash_builds: bool,
}

/// Optional pre-pruning comparison for the local benchmark.
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub enum HashComparison {
    /// Leave the existing benchmark policies unchanged.
    #[default]
    Disabled,
    /// Price both projected private hash orientations.
    Private,
    /// Experimentally protect partial inputs for single-use shared hash builds.
    PreserveShared,
    /// Also price the winning root hash and its reverse at the predicted Gather degree.
    OuterDegree,
    /// Try a unique probe before an adjacent inner join. Requires bidirectional probes.
    PreserveSharedWithProbeRotation,
    /// Try probe rotation before root degree comparison. Requires bidirectional probes.
    OuterDegreeWithProbeRotation,
}

/// Plan a trusted local benchmark with explicit physical opt-ins.
/// Still requires a complete physical plan and never changes the logical search mode.
pub async fn plan_benchmark_sql_with_options(
    import: &ValidatedImport,
    sql: &str,
    search: BenchmarkSearch,
    policies: BenchmarkJoinPolicies,
) -> Result<PlanningOutput, AdvisorError> {
    plan_benchmark_sql_with_hash_comparison(import, sql, search, policies, HashComparison::Disabled)
        .await
}

/// Compare projected builds instead of reversing a selected spilling build.
/// Passing both policies is an error.
pub async fn plan_benchmark_sql_with_hash_comparison(
    import: &ValidatedImport,
    sql: &str,
    search: BenchmarkSearch,
    policies: BenchmarkJoinPolicies,
    comparison: HashComparison,
) -> Result<PlanningOutput, AdvisorError> {
    plan_benchmark_sql_with_policies(
        import,
        sql,
        search,
        policies,
        comparison,
        BaseFilterPolicy::default(),
    )
    .await
}

/// Plans a local benchmark with explicit physical and base-filter estimation policies.
pub async fn plan_benchmark_sql_with_policies(
    import: &ValidatedImport,
    sql: &str,
    search: BenchmarkSearch,
    policies: BenchmarkJoinPolicies,
    comparison: HashComparison,
    filters: BaseFilterPolicy,
) -> Result<PlanningOutput, AdvisorError> {
    if !matches!(comparison, HashComparison::Disabled) && policies.reverse_spilling_hash_builds {
        return Err(AdvisorError::new(
            "invalid_options",
            "hash comparison conflicts with spill reversal",
        ));
    }
    let deadline = Instant::now() + Duration::from_secs(300);
    let planner = PostgresPhysicalPlanning {
        metadata: import
            .planning_metadata()
            .map_err(|e| AdvisorError::new(e.code, e.message))?,
        required: Default::default(),
    };
    let mut options = SearchOptions::default();
    if policies.estimate_missing_index_heights {
        options = options.with_estimated_heights();
    }
    if policies.bidirectional_index_probes {
        options = options.with_bidirectional_index_probes();
    }
    if !matches!(comparison, HashComparison::Disabled) {
        let (comparison, rotate) = match comparison {
            HashComparison::PreserveSharedWithProbeRotation => {
                (HashComparison::PreserveShared, true)
            }
            HashComparison::OuterDegreeWithProbeRotation => (HashComparison::OuterDegree, true),
            other => (other, false),
        };
        if rotate {
            if !policies.bidirectional_index_probes {
                return Err(AdvisorError::new(
                    "invalid_options",
                    "probe rotation requires bidirectional index probes",
                ));
            }
            options = options.with_probe_rotation();
        }
        options = match (comparison, parallel_settings(import)) {
            (HashComparison::OuterDegree, Some(physical)) => {
                outer_degree_options(import, options, physical)
            }
            (HashComparison::PreserveShared, Some(physical)) => options
                .with_hash_comparison(import.hash_column_widths())
                .with_shared_build_guard(
                    physical.min_parallel_table_scan_bytes,
                    import.parallel_worker_overrides(),
                ),
            _ => options.with_hash_comparison(import.hash_column_widths()),
        };
    } else if policies.reverse_spilling_hash_builds {
        options = options.with_hash_reversal(import.hash_column_widths());
    }
    let mut output = plan_with_mode(
        import.snapshot(),
        sql,
        deadline,
        Mode::Benchmark(planner, search, options, filters),
    )
    .await
    .map_err(|error| {
        if error.code == "planning_timeout" {
            AdvisorError::new(
                "planning_timeout",
                "planning exceeded the 300-second deadline",
            )
        } else {
            error
        }
    })?;
    output
        .response
        .warnings
        .extend_from_slice(import.warnings());
    Ok(output)
}

enum Mode {
    Standard(Option<(PostgresPhysicalPlanning, SearchOptions)>),
    Benchmark(
        PostgresPhysicalPlanning,
        BenchmarkSearch,
        SearchOptions,
        BaseFilterPolicy,
    ),
}

async fn plan_before(
    snapshot: &PlanningSnapshot,
    sql: &str,
    deadline: Instant,
    planner: Option<(PostgresPhysicalPlanning, SearchOptions)>,
) -> Result<PlanningOutput, AdvisorError> {
    plan_with_mode(snapshot, sql, deadline, Mode::Standard(planner)).await
}

async fn plan_with_mode(
    snapshot: &PlanningSnapshot,
    sql: &str,
    deadline: Instant,
    mode: Mode,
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
        runtime.block_on(plan_request(&snapshot, &sql, deadline, mode))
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
    mode: Mode,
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
    let benchmark = matches!(mode, Mode::Benchmark(..));
    let mut validator = QueryValidator::new(&snapshot.schema, benchmark);
    if let ControlFlow::Break(error) = Visit::visit(query.as_ref(), &mut validator) {
        return Err(error);
    }
    // This single-block advisor feeds one node per occurrence to normalization.
    // Its hypergraph builder asserts that every node fits the native bitset.
    if matches!(mode, Mode::Benchmark(_, BenchmarkSearch::Dphyp, ..))
        && validator.bindings.len() > optd_core::hypergraph::NodeSet::BITS as usize
    {
        return Err(AdvisorError::new(
            "hypergraph_capacity",
            "join group cannot be represented by the native DPhyp node set",
        ));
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
    let mut warnings = Vec::new();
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
    check_deadline(deadline)?;
    let mut passes = Vec::new();
    let failure = |e: optd_core::optimize::OptimizeError| {
        AdvisorError::new("optimization_failed", e.to_string())
    };
    let traces = match mode {
        Mode::Standard(planner) => {
            passes.push(
                optimizer
                    .query
                    .optimizer_visualizer_pass("Initial", AnalysisContext::new(catalog.clone())),
            );
            let mut manager = default_pass_manager();
            if let Some((mut planner, options)) = planner {
                heap_pages::bind(&mut planner.metadata, &validator.bindings)?;
                manager.add_pass(OperatorRewriteAdaptor::new(PushFilterThroughScanRename));
                manager.add_physical_planner(
                    planner.with_options(options.with_join_subtree_fallback()),
                );
            }
            manager.run_with_trace(&mut optimizer).map_err(failure)?
        }
        Mode::Benchmark(mut planner, search, options, filters) => {
            optimizer.analyses.set_base_filter_policy(filters);
            heap_pages::bind(&mut planner.metadata, &validator.bindings)?;
            let mut manager = match search {
                BenchmarkSearch::Dphyp => crate::runner::with_join_ordering(
                    optd_core::JoinOrdering::new().release_losing_estimates(),
                ),
                BenchmarkSearch::Greedy => {
                    warnings.push("Benchmark: greedy left-deep join ordering, not DPhyp.".into());
                    let mut manager = crate::runner::before_join_ordering();
                    manager.add_pass(OperatorRewriteAdaptor::new(
                        optd_core::ProjectionElimination,
                    ));
                    manager.add_pass(
                        optd_core::optimize::greedy_join_ordering::GreedyJoinOrdering::default(),
                    );
                    manager
                }
            };
            manager.add_pass(OperatorRewriteAdaptor::new(PushFilterThroughScanRename));
            manager.add_physical_planner(planner.with_options(options));
            manager.run(&mut optimizer).map_err(failure)?;
            Vec::new()
        }
    };
    let physical = optimizer.take_physical_planning();
    let advice = physical
        .as_ref()
        .map(|result| PhysicalAdvice::render(result, &optimizer.query))
        .transpose()?;
    if benchmark {
        match &advice {
            Some(PhysicalAdvice::Selected {
                scope: PhysicalAdviceScope::Full,
                ..
            }) => (),
            Some(PhysicalAdvice::BudgetExhausted { limit }) => {
                return Err(AdvisorError::new(
                    "physical_budget_exhausted",
                    format!("physical search exhausted {limit} comparisons"),
                ));
            }
            Some(PhysicalAdvice::Unsupported { reason }) => {
                return Err(AdvisorError::new("physical_unsupported", reason));
            }
            _ => {
                return Err(AdvisorError::new(
                    "physical_incomplete",
                    "no full physical winner",
                ));
            }
        }
    }
    for trace in traces {
        check_deadline(deadline)?;
        let profile = trace.profile;
        // Only the two terminal snapshots share the selected root in this append-only arena.
        let pass = if let Some(PhysicalAdvice::Selected {
            plan,
            scope: PhysicalAdviceScope::Full,
            ..
        }) = &advice
            && trace.query.root() == optimizer.query.root()
        {
            OptimizerVisualizerPass::new(
                profile.pass,
                OptimizerVisualizerNode::from_display_node(plan),
            )
        } else {
            trace
                .query
                .optimizer_visualizer_pass(profile.pass, AnalysisContext::new(catalog.clone()))
        };
        passes.push(pass.with_profile(
            profile.iteration,
            profile.pass_index,
            match profile.result {
                Some(optd_core::PassResult::Changed) => "changed",
                Some(optd_core::PassResult::Unchanged) => "unchanged",
                None => "failed",
            },
            profile.duration_ms,
        ));
    }
    let root = optimizer
        .query
        .root()
        .ok_or_else(|| AdvisorError::new("empty_plan", "optimizer produced no root"))?;
    warnings.insert(0, match &advice {
        Some(PhysicalAdvice::Selected { scope: PhysicalAdviceScope::Full, .. }) =>
            "Serial estimates are not timings. Hints request scan and join methods, not exact index conditions, parallelism, aggregate strategy or executor details. Verify the actual PostgreSQL plan.".into(),
        Some(PhysicalAdvice::Selected { scope: PhysicalAdviceScope::JoinSubtree { .. }, .. }) =>
            "Serial estimates cover only the join subtree, not the full query or demand from a LIMIT. PostgreSQL plans the omitted operators. Verify the actual PostgreSQL plan.".into(),
        _ => "Only join order is recommended. PostgreSQL chooses access paths and join methods. optd costs do not measure PostgreSQL work or time.".into(),
    });
    let hint_root = match physical.as_ref().map(|result| &result.decision) {
        Some(PhysicalDecision::SelectedJoinSubtree { cost, .. }) => cost.root(),
        _ => root,
    };
    let mut seen = BTreeSet::new();
    let mut hints = Vec::new();
    let join_tree = recover_tree(
        hint_root,
        &optimizer.query,
        None,
        &validator.bindings,
        &mut seen,
        &mut hints,
    )?;
    if seen.len() != validator.bindings.len() {
        return Err(AdvisorError::new(
            "unhintable_rewrite",
            "optimized scans do not cover original table occurrences",
        ));
    }
    if benchmark && hints.len() != 2 * seen.len() - 1 {
        return Err(AdvisorError::new(
            "physical_incomplete",
            "expected one method hint per scan and join",
        ));
    }
    if matches!(join_tree, JoinTree::Join { .. }) {
        hints.insert(0, format!("Leading({})", join_tree.hint_pair()));
    }
    let hinted_sql = if hints.is_empty() {
        sql.to_owned()
    } else {
        format!("/*+ {} */\n{sql}", hints.join(" "))
    };
    Ok(PlanningOutput {
        plan: optimizer.into_planned_query(),
        physical,
        response: PlanningResponse {
            catalog_version: snapshot.version.clone(),
            original_sql: sql.into(),
            hinted_sql,
            hints,
            join_tree,
            passes,
            physical: advice,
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
    benchmark: bool,
    bindings: Vec<ScanBinding>,
    queries: usize,
    expressions: usize,
    depth: usize,
}
impl<'a> QueryValidator<'a> {
    fn new(schema: &'a str, benchmark: bool) -> Self {
        Self {
            schema,
            benchmark,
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
        if !safe_hint_identifier(&alias) {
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
        if !self.benchmark && self.bindings.len() > MAX_RELATIONS {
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
pub(crate) fn safe_hint_identifier(value: &str) -> bool {
    !value.contains("/*") && !value.contains("*/") && !value.chars().any(char::is_control)
}

pub(crate) fn quote_hint_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}
fn recover_tree(
    op: Operator,
    ctx: &QueryContext,
    alias: Option<&str>,
    bindings: &[ScanBinding],
    seen: &mut BTreeSet<usize>,
    hints: &mut Vec<String>,
) -> Result<JoinTree, AdvisorError> {
    match op.get(ctx) {
        OperatorData::Rename(rename) if alias.is_none() => recover_tree(
            rename.input,
            ctx,
            Some(&rename.alias),
            bindings,
            seen,
            hints,
        ),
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
            scan_hint(scan, &binding.alias, hints)?;
            Ok(JoinTree::Scan {
                binding: binding.clone(),
            })
        }
        OperatorData::Join(join) if join.join_type == JoinType::Inner && alias.is_none() => {
            let tree = JoinTree::Join {
                outer: Box::new(recover_tree(join.outer, ctx, None, bindings, seen, hints)?),
                inner: Box::new(recover_tree(join.inner, ctx, None, bindings, seen, hints)?),
            };
            join_hint(join, &tree, hints);
            Ok(tree)
        }
        OperatorData::CrossProduct(join) if alias.is_none() => Ok(JoinTree::Join {
            outer: Box::new(recover_tree(join.outer, ctx, None, bindings, seen, hints)?),
            inner: Box::new(recover_tree(join.inner, ctx, None, bindings, seen, hints)?),
        }),
        OperatorData::Rename(_) => Err(AdvisorError::new(
            "unhintable_rewrite",
            "optimized scan has multiple aliases",
        )),
        data if let [input] = data.inputs().as_slice() => {
            recover_tree(*input, ctx, alias, bindings, seen, hints)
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

    #[tokio::test]
    async fn comparison_exhaustion_preserves_logical_advice_instead_of_timing_out() {
        use crate::postgres_import::validate_bundle;
        use optd_core::physical::postgres::search::RequiredProperties;
        use serde_json::json;

        let bundle = serde_json::from_str(include_str!("../tests/advisor_http/pg19.json")).unwrap();
        let import = validate_bundle(bundle, "fixture".into()).unwrap();
        for (sql, hints) in [
            (" SELECT x FROM t WHERE x = 42;\r\n", vec![]),
            (
                "SELECT a.x FROM t a JOIN t b ON a.x=b.x WHERE b.x=42;  \n",
                vec![r#"Leading(("a" "b"))"#],
            ),
        ] {
            let planner = PostgresPhysicalPlanning {
                metadata: import.planning_metadata().unwrap(),
                required: RequiredProperties {
                    comparison_budget: 1,
                    ..Default::default()
                },
            };
            let output = plan_before(
                import.snapshot(),
                sql,
                Instant::now() + REQUEST_TIMEOUT,
                Some((planner, SearchOptions::default())),
            )
            .await
            .unwrap();
            let logical = output.physical.unwrap().logical_root;
            assert_eq!(output.plan.query.root(), Some(logical));
            assert!(logical.get(&output.plan.query).is_logical());
            let response = output.response;
            assert_eq!(
                serde_json::to_value(response.physical).unwrap(),
                json!({"status":"budget_exhausted","limit":1})
            );
            assert_eq!(response.hints, hints);
            let prefix = hints
                .first()
                .map(|hint| format!("/*+ {hint} */\n"))
                .unwrap_or_default();
            assert_eq!(response.hinted_sql, format!("{prefix}{sql}"));
            let terminal = response.passes.last().unwrap();
            assert_eq!(terminal.pass_name, "PostgresPhysicalPlanning");
            assert_eq!(terminal.iteration, Some(1));
            assert_eq!(terminal.result.as_deref(), Some("unchanged"));
            assert!(!terminal.root.properties.contains_key("total"));
        }
    }

    #[tokio::test]
    async fn native_benchmark_matches_standard_search_and_hint_direction() {
        use crate::postgres_import::validate_bundle;
        let bundle = serde_json::from_str(include_str!("../tests/advisor_http/pg19.json")).unwrap();
        let import = validate_bundle(bundle, "fixture".into()).unwrap();
        let sql = "SELECT MIN(a.x) FROM t a, t b, t c, t d WHERE a.x=b.x AND b.x=c.x AND c.x=d.x";
        let standard = plan_imported_sql(&import, sql).await.unwrap().response;
        let native = plan_benchmark_sql(&import, sql, BenchmarkSearch::default())
            .await
            .unwrap()
            .response;
        assert_eq!(standard.join_tree, native.join_tree);
        assert_eq!(standard.hinted_sql, native.hinted_sql);
        assert_eq!(
            serde_json::to_value(standard.physical).unwrap(),
            serde_json::to_value(native.physical).unwrap()
        );
    }

    #[test]
    fn zero_worker_override_survives_all_table_qualifications() {
        let mut bundle: crate::postgres_import::PgExportBundle =
            serde_json::from_str(include_str!("../tests/advisor_http/pg19.json")).unwrap();
        bundle.relations[0].parallel_workers = Some(0);
        let import = crate::postgres_import::validate_bundle(bundle, "fixture".into()).unwrap();
        let overrides = import.parallel_worker_overrides();
        assert_eq!(overrides.len(), 3);
        assert!(overrides.values().all(|n| *n == 0));
    }

    #[tokio::test]
    async fn projected_comparison_accepts_original_policy_literals_and_rejects_spill_reversal() {
        let bundle = serde_json::from_str(include_str!("../tests/advisor_http/pg19.json")).unwrap();
        let import = crate::postgres_import::validate_bundle(bundle, "fixture".into()).unwrap();
        let mut policies = BenchmarkJoinPolicies {
            estimate_missing_index_heights: false,
            bidirectional_index_probes: false,
            reverse_spilling_hash_builds: false,
        };
        let run = |policies| {
            plan_benchmark_sql_with_hash_comparison(
                &import,
                "SELECT a.x FROM t a JOIN t b ON a.x=b.x",
                BenchmarkSearch::Dphyp,
                policies,
                HashComparison::Private,
            )
        };
        let response = run(policies).await.unwrap().response;
        assert!(response.hints.iter().any(|h| h.starts_with("Leading(")));
        policies.reverse_spilling_hash_builds = true;
        assert_eq!(run(policies).await.err().unwrap().code, "invalid_options");
    }

    #[tokio::test]
    async fn benchmark_requires_full_physical_advice() {
        use crate::postgres_import::validate_bundle;
        let bundle = serde_json::from_str(include_str!("../tests/advisor_http/pg19.json")).unwrap();
        let import = validate_bundle(bundle, "fixture".into()).unwrap();
        let sql = "SELECT a.x FROM t a JOIN t b ON a.x=b.x";
        let mut planner = PostgresPhysicalPlanning {
            metadata: import.planning_metadata().unwrap(),
            required: Default::default(),
        };
        planner.required.comparison_budget = 1;
        let exhausted = plan_with_mode(
            import.snapshot(),
            sql,
            Instant::now() + REQUEST_TIMEOUT,
            Mode::Benchmark(
                planner,
                BenchmarkSearch::Dphyp,
                SearchOptions::default(),
                BaseFilterPolicy::default(),
            ),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(exhausted.code, "physical_budget_exhausted");
        let unsupported =
            plan_benchmark_sql(&import, &format!("{sql} LIMIT 1"), BenchmarkSearch::Dphyp)
                .await
                .err()
                .unwrap();
        assert_eq!(unsupported.code, "physical_unsupported");
        let tables = (0..65)
            .map(|i| format!("t a{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let capacity = plan_benchmark_sql(
            &import,
            &format!("SELECT * FROM {tables}"),
            BenchmarkSearch::Dphyp,
        )
        .await
        .err()
        .unwrap();
        assert_eq!(capacity.code, "hypergraph_capacity");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn benchmark_exports_every_occurrence_and_method_beyond_upload_limit() {
        use crate::postgres_import::validate_bundle;
        let bundle = serde_json::from_str(include_str!("../tests/advisor_http/pg19.json")).unwrap();
        let import = validate_bundle(bundle, "fixture".into()).unwrap();
        for (search, n) in [
            (BenchmarkSearch::Dphyp, 9),
            (BenchmarkSearch::Dphyp, 18),
            (BenchmarkSearch::Greedy, 18),
        ] {
            let mut sql = String::from(
                "SELECT MIN(\"Seed\".x) FROM public.t AS \"Seed\" JOIN t AS A1 ON \"Seed\".x=a1.x",
            );
            for i in 2..n {
                sql.push_str(&format!(" JOIN t AS A{i} ON a{}.x=a{i}.x", i - 1));
            }
            assert_eq!(
                plan_imported_sql(&import, &sql).await.err().unwrap().code,
                "relation_limit"
            );
            let response = plan_benchmark_sql(&import, &sql, search)
                .await
                .unwrap()
                .response;
            assert!(matches!(
                response.physical,
                Some(PhysicalAdvice::Selected {
                    scope: PhysicalAdviceScope::Full,
                    ..
                })
            ));
            assert!(response.hints[0].starts_with("Leading("));
            assert_eq!(response.hints.len(), 2 * n);
            assert_eq!(
                response.hinted_sql,
                format!("/*+ {} */\n{sql}", response.hints.join(" "))
            );
            for i in 0..n {
                let alias = if i == 0 {
                    "Seed".to_string()
                } else {
                    format!("a{i}")
                };
                assert_eq!(
                    response
                        .hints
                        .iter()
                        .filter(|h| h.contains(&format!("Scan(\"{alias}\"")))
                        .count(),
                    1
                );
            }
            assert_eq!(
                response
                    .hints
                    .iter()
                    .filter(|h| h.starts_with("HashJoin(") || h.starts_with("NestLoop("))
                    .count(),
                n - 1
            );
        }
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
            let result = plan_before(&snapshot(), "SELECT * FROM a", deadline, None).await;
            release.send(()).unwrap();
            worker.await.unwrap().unwrap();
            assert_eq!(result.err().unwrap().code, "planning_timeout");
        });
    }
}
