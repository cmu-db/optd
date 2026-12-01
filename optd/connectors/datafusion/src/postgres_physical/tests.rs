use super::{
    cost::{self, PathCost, RelationWork},
    indexes::eligible_index,
    search::{self, Candidate, OrderKey, PhysicalTree},
};
use crate::postgres_import::{PgExportBundle, PgIndex};
use serde_json::json;

fn bundle() -> PgExportBundle {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/synthetic-pg-export.json"
    ))
    .unwrap()
}
fn key() -> OrderKey {
    OrderKey {
        relation: 0,
        column: "x".into(),
        descending: false,
        nulls_first: false,
    }
}
fn scan(binding: usize, startup: f64, total: f64) -> Candidate {
    Candidate {
        relations: 1 << binding,
        required_outer: 0,
        ordering: vec![],
        cost: PathCost::new(startup, total, 0.0),
        rows: 100000.0,
        width: 32.0,
        tree: PhysicalTree::Sequential { binding },
        probe_keys: vec![],
    }
}
fn index() -> PgIndex {
    serde_json::from_value(json!({"name":"t_x_idx","method":"btree","kind":"i","valid":true,"ready":true,"live":true,"unique":false,"nulls_not_distinct":false,"pages":32,"rows":1000,"predicate":null,"expressions":null,"definition":"CREATE INDEX t_x_idx ON t(x)","keys":[{"column":"x","expression":null,"descending":false,"nulls_first":false,"opclass":"int8_ops","opclass_namespace":"pg_catalog","opclass_default":true,"collation":null,"collation_namespace":null,"collation_deterministic":null}],"includes":[]})).unwrap()
}
#[test]
fn unsupported_index_metadata_never_becomes_an_access_path() {
    let relation = &bundle().relations[0];
    let original = index();
    assert!(eligible_index(relation, &original, 0).is_ok());
    for flag in 0..3 {
        let mut invalid = original.clone();
        match flag {
            0 => invalid.valid = false,
            1 => invalid.ready = false,
            _ => invalid.live = false,
        }
        assert!(eligible_index(relation, &invalid, 0).is_err());
    }
    let mut invalid = original.clone();
    invalid.predicate = Some("x>0".into());
    assert!(eligible_index(relation, &invalid, 0).is_err());
    let mut invalid = original.clone();
    invalid.expressions = Some("x+1".into());
    assert!(eligible_index(relation, &invalid, 0).is_err());
    let mut invalid = original.clone();
    invalid.method = "hash".into();
    assert!(eligible_index(relation, &invalid, 0).is_err());
    let mut invalid = original.clone();
    invalid.keys[0].opclass_default = Some(false);
    assert!(eligible_index(relation, &invalid, 0).is_err());
    let mut invalid = original;
    invalid.name = "x*/SeqScan(t)/*".into();
    assert!(eligible_index(relation, &invalid, 0).is_err());
}
#[test]
fn covering_is_not_a_heap_free_execution_claim() {
    let bundle = bundle();
    let eligible = eligible_index(&bundle.relations[0], &index(), 0).unwrap();
    assert!(eligible.covers(&["x".into()].into_iter().collect()));
    assert!(!eligible.covers(&["missing".into()].into_iter().collect()));
    let table = RelationWork {
        rows: 100000.0,
        pages: 2000.0,
        all_visible: 0.0,
    };
    let heap = cost::index(table, 50.0, 100.0, 0.0, true, 1, &bundle.settings);
    let visible = cost::index(
        RelationWork {
            all_visible: 1.0,
            ..table
        },
        50.0,
        100.0,
        0.0,
        true,
        1,
        &bundle.settings,
    );
    assert!(heap.total > visible.total);
    let backwards = eligible.backward_order();
    assert!(backwards[0].descending && backwards[0].nulls_first);
}
#[test]
fn ordering_alternative_survives_a_cheaper_unordered_subset_path() {
    let bundle = bundle();
    let sequential = scan(0, 0.0, 10.0);
    let mut ordered = scan(0, 1.0, 100.0);
    ordered.ordering = vec![key()];
    ordered.tree = PhysicalTree::Index {
        binding: 0,
        index: "ordered".into(),
        covering: false,
        parameterized: false,
    };
    let (chosen, _) = search::search(
        vec![vec![sequential, ordered]],
        &bundle.settings,
        (&[key()], None),
        |_| 100000.0,
        |_, _| 0,
        None,
        |_, _| 1.0,
    )
    .unwrap();
    assert!(matches!(chosen.tree, PhysicalTree::Index { .. }));
}
#[test]
fn startup_and_total_pareto_frontier_changes_the_limit_choice() {
    let bundle = bundle();
    let cheap_startup = scan(0, 1.0, 100.0);
    let expensive_startup = scan(0, 10.0, 50.0);
    let leaves = vec![vec![cheap_startup, expensive_startup]];
    let (full, _) = search::search(
        leaves.clone(),
        &bundle.settings,
        (&[], None),
        |_| 100000.0,
        |_, _| 0,
        None,
        |_, _| 1.0,
    )
    .unwrap();
    let (limited, _) = search::search(
        leaves,
        &bundle.settings,
        (&[], Some(1.0)),
        |_| 100000.0,
        |_, _| 0,
        None,
        |_, _| 1.0,
    )
    .unwrap();
    assert_eq!(full.cost.startup, 10.0);
    assert_eq!(limited.cost.startup, 1.0);
}
#[test]
fn parameterized_inner_requires_its_actual_outer_and_never_stands_alone() {
    let bundle = bundle();
    let mut parameterized = scan(1, 0.1, 0.2);
    parameterized.rows = 1.0;
    parameterized.required_outer = 1;
    parameterized.tree = PhysicalTree::Index {
        binding: 1,
        index: "inner_idx".into(),
        covering: false,
        parameterized: true,
    };
    parameterized.probe_keys = vec![(0, "x".into())];
    assert!(
        search::search(
            vec![vec![parameterized.clone()]],
            &bundle.settings,
            (&[], None),
            |_| 1.0,
            |_, _| 0,
            None,
            |_, _| 1.0
        )
        .is_err()
    );
    let mut outer = scan(0, 0.0, 1.0);
    outer.rows = 2.0;
    let mut inner = scan(1, 0.0, 5000.0);
    inner.rows = 100000.0;
    let (chosen, _) = search::search(
        vec![vec![outer], vec![inner, parameterized]],
        &bundle.settings,
        (&[], None),
        |_| 2.0,
        |_, _| 1,
        Some(&[(1, 2)]),
        |_, _| 2.0,
    )
    .unwrap();
    assert_eq!(chosen.required_outer, 0);
    assert!(
        matches!(chosen.tree,PhysicalTree::NestedLoop{inner,..} if matches!(*inner,PhysicalTree::Index{parameterized:true,..}))
    );
}
#[test]
fn hash_spill_and_repeated_probe_costs_are_explicit() {
    let mut bundle = bundle();
    let input = PathCost::new(0.0, 100.0, 100.0);
    let work = cost::JoinWork {
        outer_rows: 100000.0,
        inner_rows: 100000.0,
        outer_width: 32.0,
        inner_width: 128.0,
        output_rows: 100000.0,
        keys: 1,
    };
    let ample = cost::hash(input, input, work, &bundle.settings);
    bundle.settings.work_mem_bytes = 8192;
    let spilled = cost::hash(input, input, work, &bundle.settings);
    assert!(spilled.io > ample.io);
    let work = cost::JoinWork {
        outer_rows: 1000.0,
        inner_rows: 1.0,
        output_rows: 1000.0,
        ..work
    };
    let distinct = cost::nested_loop(input, input, work, true, 1000.0, &bundle.settings);
    let repeated = cost::nested_loop(input, input, work, true, 1.0, &bundle.settings);
    assert!(repeated.io < distinct.io);
    assert_eq!(repeated.cpu, distinct.cpu);
}
