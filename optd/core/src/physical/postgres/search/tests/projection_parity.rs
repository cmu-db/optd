use super::*;

#[test]
fn default_hash_cost_does_not_look_through_an_ordinary_projection() {
    let (mut ctx, seed, id, mut pg) = items(512);
    add_index(&mut pg, None); // Uniqueness evidence, but not a usable probe.
    pg.work_mem_bytes = 65_536;
    pg.hash_mem_multiplier = 1.0;
    let q = &mut ctx.query;
    let a = ColumnData::new("id", DataType::Int32).add(q);
    let b = ColumnData::new("id", DataType::Int32).add(q);
    let left = q.add_scan(TableRef::bare("items"), vec![a]);
    let right = q.add_scan(TableRef::bare("items"), vec![b]);
    let mut eq = |l, r| {
        let left = ExprData::ColumnRef(l).add(q);
        let right = ExprData::ColumnRef(r).add(q);
        let on = ExprData::Binary {
            op: BinaryOp::Eq,
            left,
            right,
        }
        .add(q);
        (on, (left, right))
    };
    let (lower_on, _) = eq(a, b);
    let (on, keys) = eq(id, a);
    let lower = joined(q, left, right, lower_on);
    let reordered = OperatorData::Projection(Projection {
        execution: Execution::Logical,
        columns: vec![b, a],
        input: lower,
    })
    .add(q);
    let inputs = [joined(q, seed, lower, on), joined(q, seed, reordered, on)];
    let mut startups = Vec::new();
    for (root, projected) in inputs.into_iter().zip([false, true]) {
        ctx.query.set_root(root);
        let (winner, _) = select(&mut ctx, &pg, RequiredProperties::default());
        let q = &ctx.query;
        let OperatorData::Join(join) = winner.root().get(q) else {
            panic!()
        };
        if projected {
            let OperatorData::Projection(p) = join.inner.get(q) else {
                panic!()
            };
            assert_eq!(p.columns, [b, a]);
        }
        let hash = JoinMethod::Hash {
            keys: vec![keys],
            build: HashBuild::Private,
        };
        let forced = serial_join(join.outer, join.inner, on, hash.clone());
        let mut plan = crate::PlannedQuery::new(q.clone(), Arc::clone(ctx.analyses.catalog()));
        let forced = forced.add(&mut plan.query);
        let independent = PostgresCostModel::new(&pg)
            .unwrap()
            .cost_plan(&plan, forced)
            .unwrap();
        let startup = independent.get(forced).unwrap().cost.first.startup;
        let Execution::Physical { method, .. } = &join.execution else {
            panic!()
        };
        let expected = if projected {
            JoinMethod::NestedLoop
        } else {
            hash
        };
        assert_eq!(
            *method, expected,
            "projected={projected}; forced hash startup={startup}"
        );
        startups.push(startup);
    }
    assert_eq!(startups[1], startups[0] + 1e10);
}
