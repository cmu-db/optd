//! One trusted local query per process. Reads SQL on stdin and never contacts PostgreSQL.
use std::{
    error::Error,
    fs::File,
    io::{self, Read},
    path::PathBuf,
    process::ExitCode,
};

use clap::Parser;
use optd_core::BaseFilterPolicy;
use optd_datafusion::{
    postgres_advisor::{
        BenchmarkJoinPolicies, BenchmarkSearch, HashComparison, PlanningResponse,
        plan_benchmark_sql_with_policies,
    },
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
    /// Dampen additional column selectivities in base-scan conjunctions.
    #[arg(long)]
    base_filter_backoff: bool,
    /// Estimate missing B-tree heights from index pages.
    #[arg(long)]
    estimate_missing_index_heights: bool,
    /// Consider parameterized unique B-tree probes in either join direction.
    #[arg(long)]
    bidirectional_index_probes: bool,
    /// Try reversing selected spilling hash joins using live projected widths.
    #[arg(long)]
    reverse_spilling_hash_builds: bool,
    /// Compare both projected hash builds before pruning join alternatives.
    #[arg(long, conflicts_with = "reverse_spilling_hash_builds")]
    compare_hash_builds: bool,
    /// Experimentally protect partial inputs for single-use shared hash builds.
    #[arg(long, requires = "compare_hash_builds")]
    preserve_shared_builds: bool,
    /// Compare the selected root hash with its reverse at the outer scan degree.
    #[arg(long, requires = "preserve_shared_builds")]
    price_outer_degree: bool,
    /// Try probing a unique key before an adjacent inner join.
    #[arg(long, requires_all = ["preserve_shared_builds", "bidirectional_index_probes"])]
    rotate_index_probes: bool,
}

#[derive(Serialize)]
struct Output<'a> {
    search: BenchmarkSearch,
    order_only_sql: String,
    #[serde(flatten)]
    advice: &'a PlanningResponse,
}

fn main() -> Result<ExitCode, Box<dyn Error>> {
    let Args {
        catalog,
        greedy,
        base_filter_backoff,
        estimate_missing_index_heights,
        bidirectional_index_probes,
        reverse_spilling_hash_builds,
        compare_hash_builds,
        preserve_shared_builds,
        price_outer_degree,
        rotate_index_probes,
    } = Args::parse();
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
    let result = runtime.block_on(plan_benchmark_sql_with_policies(
        &import,
        &sql,
        search,
        BenchmarkJoinPolicies {
            estimate_missing_index_heights,
            bidirectional_index_probes,
            reverse_spilling_hash_builds,
        },
        match (price_outer_degree, rotate_index_probes) {
            (true, true) => HashComparison::OuterDegreeWithProbeRotation,
            (true, false) => HashComparison::OuterDegree,
            (false, true) => HashComparison::PreserveSharedWithProbeRotation,
            (false, false) if preserve_shared_builds => HashComparison::PreserveShared,
            (false, false) if compare_hash_builds => HashComparison::Private,
            (false, false) => HashComparison::Disabled,
        },
        if base_filter_backoff {
            BaseFilterPolicy::ExponentialBackoff
        } else {
            BaseFilterPolicy::Independence
        },
    ));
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
