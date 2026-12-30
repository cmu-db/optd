//! Downstream crates can construct and destructure the original planner options.

use optd_core::{
    PassManager,
    physical::postgres::search::{PostgresPhysicalPlanning, RequiredProperties, SearchOptions},
};

#[test]
fn external_exhaustive_required_properties_literal() {
    let required = RequiredProperties {
        workers_planned: None,
        comparison_budget: 2_000_000,
    };
    let planner = || PostgresPhysicalPlanning {
        metadata: Default::default(),
        required,
    };
    PassManager::new().add_physical_planner(planner());
    PassManager::new().add_physical_planner(planner().with_estimated_heights());
    PassManager::new().add_physical_planner(planner().with_join_subtree_fallback());
    PassManager::new().add_physical_planner(planner().with_hash_reversal(Default::default()));
    PassManager::new().add_physical_planner(
        planner().with_join_subtree_fallback_and_hash_widths(Default::default()),
    );
    PassManager::new().add_physical_planner(
        planner().with_options(
            SearchOptions::default()
                .with_estimated_heights()
                .with_hash_reversal(Default::default()),
        ),
    );
    let PostgresPhysicalPlanning { metadata, required } = planner();
    assert_eq!(required.comparison_budget, 2_000_000);
    assert!(metadata.relations.is_empty());
}

#[test]
fn external_exhaustive_required_properties_pattern() {
    let RequiredProperties {
        workers_planned,
        comparison_budget,
    } = RequiredProperties::default();
    assert_eq!(workers_planned, None);
    assert_eq!(comparison_budget, 2_000_000);
}
