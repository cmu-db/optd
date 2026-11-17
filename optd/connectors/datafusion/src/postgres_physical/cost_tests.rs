use super::cost::*;
use crate::postgres_import::PgExportBundle;
#[test]
fn zero_and_fractional_outer_do_not_invent_inner_work_or_startup_above_total() {
    let bundle: PgExportBundle = serde_json::from_str(include_str!(
        "../../tests/fixtures/synthetic-pg-export.json"
    ))
    .unwrap();
    let outer = PathCost::new(0.0, 1.0, 1.0);
    let inner = PathCost::new(10.0, 10.0, 1.0);
    for rows in [0.0, 0.1, 1.0] {
        let work = JoinWork {
            outer_rows: rows,
            inner_rows: 1.0,
            outer_width: 8.0,
            inner_width: 8.0,
            output_rows: rows,
            keys: 1,
        };
        let cost = nested_loop(outer, inner, work, true, rows, &bundle.settings);
        assert!(cost.startup <= cost.total);
        assert_eq!(cost.total, cost.io + cost.cpu);
        if rows == 0.0 {
            assert_eq!(cost.total, outer.total);
        }
    }
}
#[test]
fn full_uncorrelated_noncovering_index_cannot_win_from_cache_discount_alone() {
    let mut bundle: PgExportBundle = serde_json::from_str(include_str!(
        "../../tests/fixtures/synthetic-pg-export.json"
    ))
    .unwrap();
    let table = RelationWork {
        rows: 150000.0,
        pages: 2000.0,
        all_visible: 0.0,
    };
    for cache in [0, u64::MAX] {
        bundle.settings.effective_cache_bytes = cache;
        let scan = sequential(table, 1, &bundle.settings);
        let indexed = index(table, 400.0, table.rows, 0.0, false, 1, &bundle.settings);
        assert!(
            indexed.total > scan.total,
            "cache assumption must not erase random heap/index traversal work"
        );
    }
}
