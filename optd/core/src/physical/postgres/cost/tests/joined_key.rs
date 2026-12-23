use super::*;
use crate::physical::postgres::PgHashKeyStats;
use crate::{Column, Expr, Join, JoinType, Operator, Rename};

#[test]
fn joined_key_requires_two_unique_indexes_and_unambiguous_integer_equalities() {
    let q = &mut QueryContext::new();
    let mut column = |name, ty| ColumnData::new(name, ty).add(q);
    let probe = column("probe", DataType::Int64);
    let id = column("id", DataType::Int64);
    let f = column("f", DataType::Int32);
    let k = column("k", DataType::Int32);
    let other = column("other", DataType::Int32);
    let probe32 = column("probe32", DataType::Int32);
    let flag = column("flag", DataType::Boolean);
    let probe_flag = column("probe_flag", DataType::Boolean);
    let mut scan = |name, columns| {
        OperatorData::Scan(Scan {
            execution: Execution::Physical {
                method: ScanMethod::Sequential {
                    parallel_aware: false,
                },
                parallelism: NonZeroUsize::MIN,
            },
            table: TableRef::bare(name),
            columns,
        })
        .add(q)
    };
    let outer = scan("probe", vec![probe, probe32, probe_flag]);
    let r = scan("r", vec![id, f, flag]);
    let s = scan("s", vec![k, other]);
    let shared = scan("s", vec![k, f]);
    let ambiguous = OperatorData::Rename(Rename {
        execution: Execution::Logical,
        input: s,
        alias: "s".into(),
        defs: vec![(k, k), (k, other)],
    })
    .add(q);
    let [fk, sk, rid, extra] = [f, k, id, other].map(|c| ExprData::ColumnRef(c).add(q));
    let mut binary = |op, left, right| ExprData::Binary { op, left, right }.add(q);
    let eq = binary(BinaryOp::Eq, fk, sk);
    let different_types = binary(BinaryOp::Eq, rid, sk);
    let null_safe = binary(BinaryOp::IsNotDistinctFrom, fk, sk);
    let expression = binary(BinaryOp::Add, sk, extra);
    let computed = binary(BinaryOp::Eq, fk, expression);
    let same_side = binary(BinaryOp::Eq, extra, sk);
    let residual = binary(BinaryOp::Gt, fk, extra);
    let [and, or] = [NaryOp::And, NaryOp::Or].map(|op| {
        ExprData::Nary {
            op,
            exprs: vec![residual, eq],
        }
        .add(q)
    });
    let mut pg = PgPlanningMetadata {
        work_mem_bytes: 65536,
        hash_mem_multiplier: 1.0,
        ..Default::default()
    };
    for (table, name) in [("r", "id"), ("s", "k")] {
        let index = PgUniqueBTree {
            column: name.into(),
            pages: 10.0,
            rows: 4096.0,
            tree_height: None,
        };
        pg.unique_btrees
            .insert(TableRef::bare(table), [("key".into(), index)].into());
        pg.hash_keys.insert(
            TableRef::bare(table),
            [(name.into(), PgHashKeyStats::Unique)].into(),
        );
    }
    let mut boolean = pg.clone();
    boolean
        .unique_btrees
        .get_mut(&TableRef::bare("r"))
        .unwrap()
        .get_mut("key")
        .unwrap()
        .column = "flag".into();
    let catalog = MemoryCatalog::new("memory", "public");
    let mut disabled =
        |pg: &PgPlanningMetadata, inner: Operator, on: Expr, probe_key: Column, target: Column| {
            let child = OperatorData::Join(Join {
                execution: Execution::Physical {
                    method: JoinMethod::NestedLoop,
                    parallelism: NonZeroUsize::MIN,
                },
                join_type: JoinType::Inner,
                outer: r,
                inner,
                on,
            })
            .add(q);
            let [left, right] = [probe_key, target].map(|c| ExprData::ColumnRef(c).add(q));
            let parent = OperatorData::Join(Join {
                execution: Execution::Physical {
                    method: JoinMethod::Hash {
                        keys: vec![(left, right)],
                        build: HashBuild::Private,
                    },
                    parallelism: NonZeroUsize::MIN,
                },
                join_type: JoinType::Inner,
                outer: if probe_key == id { r } else { outer },
                inner: child,
                on: ExprData::Binary {
                    op: BinaryOp::Eq,
                    left,
                    right,
                }
                .add(q),
            });
            let stats = [
                CardinalityProfile::unknown_for_columns(4096.0, [probe_key]),
                CardinalityProfile::unknown_for_columns(4096.0, [id, f, k, other, flag]),
            ];
            let inputs = stats.each_ref().map(|statistics| InputEstimate {
                statistics,
                rows: 4096.0,
                width: 8.0,
                cost: repeat(Cost {
                    startup: 0.0,
                    total: 1.0,
                }),
            });
            PostgresCostModel::new(pg)
                .unwrap()
                .cost(&parent, &inputs, &stats[0], &CostContext::new(q, &catalog))
                .unwrap()
                .first
                .startup
                >= 1e10
        };
    assert!(!disabled(&pg, s, and, probe, id));
    for on in [or, null_safe, computed, same_side, different_types] {
        assert!(disabled(&pg, s, on, probe, id));
    }
    assert!(disabled(&pg, shared, eq, probe, id));
    assert!(disabled(&pg, ambiguous, eq, probe, id));
    assert!(disabled(&pg, s, eq, id, id));
    assert!(disabled(&pg, s, eq, probe32, id));
    assert!(disabled(&boolean, s, eq, probe_flag, flag));
    // S.k itself can repeat, since R.f is not unique.
    assert!(disabled(&pg, s, eq, probe32, k));
    for table in ["r", "s"] {
        let mut missing = pg.clone();
        missing.unique_btrees.remove(&TableRef::bare(table));
        assert!(disabled(&missing, s, eq, probe, id));
    }
}
