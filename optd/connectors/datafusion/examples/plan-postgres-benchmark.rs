//! One trusted local query per process. Reads SQL on stdin and never contacts PostgreSQL.
use std::{
    error::Error,
    fs::File,
    io::{self, Read},
    path::PathBuf,
    process::ExitCode,
};

use clap::Parser;
use optd_datafusion::{
    postgres_advisor::{BenchmarkSearch, PlanningResponse, plan_benchmark_sql},
    postgres_import::validate_bundle,
};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};

#[derive(Parser)]
struct Args {
    catalog: PathBuf,
    /// Explicitly select greedy ordering instead of native DPhyp.
    #[arg(long)]
    greedy: bool,
}

#[derive(Serialize)]
struct Output<'a> {
    search: BenchmarkSearch,
    order_only_sql: String,
    #[serde(flatten)]
    advice: &'a PlanningResponse,
}

fn main() -> Result<ExitCode, Box<dyn Error>> {
    let Args { catalog, greedy } = Args::parse();
    let search = if greedy {
        BenchmarkSearch::Greedy
    } else {
        BenchmarkSearch::Dphyp
    };
    const MAX_BYTES: u64 = 32 * 1024 * 1024;
    let mut bytes = Vec::new();
    File::open(catalog)?
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err("catalog exceeds 32 MiB".into());
    }
    let version = format!("{:x}", Sha256::digest(&bytes));
    let import = validate_bundle(serde_json::from_slice(&bytes)?, version)?;
    let mut sql = String::new();
    io::stdin().take(32 * 1024 + 1).read_to_string(&mut sql)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .thread_stack_size(16 * 1024 * 1024)
        .build()?;
    let result = runtime.block_on(plan_benchmark_sql(&import, &sql, search));
    // The deadline may have expired during a synchronous pass. Do not wait for
    // that worker on shutdown; the process owns only this query.
    runtime.shutdown_background();
    match result {
        Ok(output) => {
            let advice = &output.response;
            let order_only_sql = match advice.hints.first() {
                Some(leading) if leading.starts_with("Leading(") => {
                    format!("/*+ {leading} */\n{sql}")
                }
                _ => sql,
            };
            serde_json::to_writer(
                io::stdout(),
                &Output {
                    search,
                    order_only_sql,
                    advice,
                },
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Err(error) => {
            println!(
                "{}",
                json!({"search":search,"code":error.code,"message":error.message})
            );
            Ok(ExitCode::FAILURE)
        }
    }
}
