use std::{fs, path::Path, time::Instant};
use datafusion::{datasource::empty::EmptyTable, prelude::{SessionConfig, SessionContext}, sql::{sqlparser::{dialect::PostgreSqlDialect, parser::Parser}, unparser::{Unparser, dialect::PostgreSqlDialect as PgUnparseDialect}}};
use optd_datafusion::{postgres_advisor::{PlanningSnapshot, plan_sql}, to_df_logical::to_logical_plan};
use serde_json::json;

fn check_join_scopes(plan: &datafusion::logical_expr::LogicalPlan) -> Result<(), (&'static str, String)> {
    use datafusion::logical_expr::LogicalPlan;
    if let LogicalPlan::Join(join) = plan {
        let left = join.left.schema();
        let right = join.right.schema();
        for (expr, other) in &join.on {
            for (side, schema) in [(expr, left), (other, right)] {
                for column in side.column_refs() {
                    if schema.index_of_column(column).is_err() {
                        return Err(("join_scope", format!("Join key {column} not in its input: {side}")));
                    }
                }
            }
        }
        if let Some(filter) = &join.filter {
            for column in filter.column_refs() {
                if left.index_of_column(column).is_err() && right.index_of_column(column).is_err() {
                    return Err(("join_scope", format!("Join filter {column} missing in both inputs: {filter}")));
                }
            }
        }
    }
    for input in plan.inputs() { check_join_scopes(input)?; }
    Ok(())
}

#[tokio::test]
async fn job_deparse_census() {
    let dir = std::env::var("OPTD_DEPARSE_EVIDENCE").unwrap();
    let dir = Path::new(&dir);
    fs::create_dir_all(dir.join("sql")).unwrap();
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let snapshot: PlanningSnapshot = serde_json::from_slice(&fs::read(crate_dir.join("fixtures/postgres/job-all-basic.json")).unwrap()).unwrap();
    let mut files: Vec<_> = fs::read_dir(crate_dir.join("tests/slt/job/explain_flat")).unwrap().map(|entry| entry.unwrap().path()).filter(|path| {
        let name = path.file_stem().unwrap().to_str().unwrap();
        path.extension().is_some_and(|ext| ext == "slt") && name.len() >= 2 && name[..name.len()-1].bytes().all(|b| b.is_ascii_digit()) && name.as_bytes().last().unwrap().is_ascii_lowercase()
    }).collect();
    files.sort();
    assert_eq!(files.len(), 113);
    if let Ok(id) = std::env::var("OPTD_DEPARSE_QUERY") {
        files.retain(|file| file.file_stem().unwrap() == id.as_str());
        assert_eq!(files.len(), 1);
    }
    let mut outcomes = Vec::new();
    for file in files {
        let id = file.file_stem().unwrap().to_str().unwrap();
        let original = fs::read_to_string(&file).unwrap();
        let sql = original.split_once("SELECT explain_flat('").unwrap().1.split_once("');\n----").unwrap().0.replace("''", "'");
        let snapshot = snapshot.clone();
        let start = Instant::now();
        let logical_path = dir.join(format!("{id}.logical.txt"));
        let outcome = tokio::spawn(async move {
            let mode = std::env::var("OPTD_DEPARSE_MODE").unwrap_or_default();
            // Schema-only sources: never execute a plan or connect to a database.
            let session = SessionContext::new_with_config(SessionConfig::new().with_default_catalog_and_schema(&snapshot.catalog, &snapshot.schema).set_str("datafusion.sql_parser.dialect", "PostgreSQL"));
            for table in &snapshot.tables {
                session.register_table(table.name.clone(), std::sync::Arc::new(EmptyTable::new(table.schema.clone()))).map_err(|e| ("schema_setup", e.to_string()))?;
            }
            let logical = if mode == "datafusion" {
                session.state().create_logical_plan(&sql).await.map_err(|e| ("df_plan", e.to_string()))?
            } else {
                let planned = plan_sql(&snapshot, &sql).await.map_err(|e| ("optd_plan", e.to_string()))?;
                to_logical_plan(&planned.plan, &session).await.map_err(|e| ("to_datafusion", e.to_string()))?
            };
            fs::write(logical_path, logical.display_indent_schema().to_string()).unwrap();
            check_join_scopes(&logical)?;
            let statement = Unparser::new(&PgUnparseDialect {}).plan_to_sql(&logical).map_err(|e| ("unparse", e.to_string()))?;
            let generated = statement.to_string();
            let parsed = Parser::parse_sql(&PostgreSqlDialect {}, &generated).map_err(|e| ("reparse", e.to_string()));
            let reparse = match parsed { Ok(stmts) if stmts.len() == 1 => Ok(()), Ok(stmts) => Err(("reparse", format!("{} statements", stmts.len()))), Err(e) => Err(e) };
            Ok::<_, (&str, String)>((generated, reparse))
        }).await;
        let (stage, error, emitted) = match outcome {
            Ok(Ok((sql, parsed))) => {
                fs::write(dir.join("sql").join(format!("{id}.sql")), sql).unwrap();
                match parsed { Ok(()) => ("ok", None, true), Err((stage, error)) => (stage, Some(error), true) }
            }
            Ok(Err((stage, error))) => (stage, Some(error), false),
            Err(error) => ("panic", Some(error.to_string()), false),
        };
        let row = json!({"id":id,"stage":stage,"emitted":emitted,"error":error,"elapsed_ms":start.elapsed().as_millis()});
        println!("{row}");
        outcomes.push(row);
        fs::write(dir.join("census.json"), serde_json::to_vec_pretty(&outcomes).unwrap()).unwrap();
    }
    let mut counts = std::collections::BTreeMap::new();
    for row in &outcomes { *counts.entry(row["stage"].as_str().unwrap()).or_insert(0) += 1; }
    println!("summary: {}", serde_json::to_string(&counts).unwrap());
}
