//! A downstream crate can construct the public metadata with an exhaustive literal.

use optd_core::physical::postgres::PgPlanningMetadata;
use std::collections::BTreeMap;

#[test]
fn external_exhaustive_pg_planning_metadata_literal() {
    let _ = PgPlanningMetadata {
        relations: BTreeMap::new(),
        hash_keys: BTreeMap::new(),
        unique_btrees: BTreeMap::new(),
        total_table_pages: None,
        effective_cache_bytes: 4 * 1024 * 1024 * 1024,
        cpu_index_tuple_cost: 0.005,
        seq_page_cost: 1.0,
        random_page_cost: 4.0,
        cpu_tuple_cost: 0.01,
        cpu_operator_cost: 0.0025,
        work_mem_bytes: 4 * 1024 * 1024,
        hash_mem_multiplier: 2.0,
        block_size_bytes: 8192,
        max_parallel_workers_per_gather: 2,
        parallel_leader_participation: true,
        parallel_setup_cost: 1000.0,
        parallel_tuple_cost: 0.1,
    };
}
