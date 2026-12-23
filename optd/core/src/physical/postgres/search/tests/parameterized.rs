use super::*;

fn eq(q: &mut QueryContext, left: Column, right: Column) -> Expr {
    ExprData::Binary {
        op: BinaryOp::Eq,
        left: ExprData::ColumnRef(left).add(q),
        right: ExprData::ColumnRef(right).add(q),
    }
    .add(q)
}

#[test]
fn direct_probe_uses_the_outer_loop_count_and_only_competes_with_known_storage() {
    for (rows, height, pages, estimate, expected) in [
        (1, Some(0), None, false, true),
        (64, Some(1), Some(2596.0), false, true),
        (64, Some(1), None, false, false),
        (64, Some(1), Some(1.0), false, false),
        (1, None, None, false, false),
        (64, None, Some(2596.0), true, true),
        (64, None, None, true, false),
        (64, None, Some(1.0), true, false),
    ] {
        let (mut ctx, outer, left, mut pg) = items(rows);
        add_index(&mut pg, height);
        pg.total_table_pages = pages;
        let q = &mut ctx.query;
        let right = ColumnData::new("id", DataType::Int32).add(q);
        let inner = q.add_scan(TableRef::bare("items"), vec![right]);
        let on = eq(q, left, right);
        let root = joined(q, outer, inner, on);
        q.set_root(root);
        let (cost, count) =
            select_with_policy(&mut ctx, &pg, RequiredProperties::default(), estimate);
        assert_eq!(count, if expected { 7 } else { 5 });
        let OperatorData::Join(join) = cost.root().get(&ctx.query) else {
            panic!()
        };
        if !expected {
            assert_serial_scan(&ctx.query, join.inner);
            continue;
        }
        let OperatorData::Scan(scan) = join.inner.get(&ctx.query) else {
            panic!()
        };
        let Execution::Physical {
            method: ScanMethod::BTree(path),
            ..
        } = &scan.execution
        else {
            panic!()
        };
        assert_eq!(
            path.bounds,
            [IndexBound {
                key: 0,
                predicate: on,
                recheck: false
            }]
        );
        let probe = cost.get(join.inner).unwrap();
        assert_eq!(probe.rows, 1.0);
        let io = probe.cost.first.total
            - probe.cost.first.startup
            - pg.cpu_index_tuple_cost
            - pg.cpu_operator_cost
            - pg.cpu_tuple_cost;
        if rows == 1 {
            assert!((io - 2.0 * pg.random_page_cost).abs() < 1e-10);
        } else {
            assert!(io < 2.0 * pg.random_page_cost);
        }
    }
}

#[test]
fn only_a_top_level_cross_input_key_can_bind_the_filtered_inner() {
    let (mut ctx, _, left, mut pg) = items(1);
    add_index(&mut pg, Some(0));
    let q = &mut ctx.query;
    let right = ColumnData::new("id", DataType::Int32).add(q);
    let a = ColumnData::new("payload", DataType::FixedSizeBinary(65536)).add(q);
    let b = ColumnData::new("payload", DataType::FixedSizeBinary(65536)).add(q);
    let outer = q.add_scan(TableRef::bare("items"), vec![left, a]);
    let scan = q.add_scan(TableRef::bare("items"), vec![right, b]);
    let local = eq(q, right, right);
    let inner = filter(q, scan, local);
    let hash = eq(q, a, b);
    let key = eq(q, left, right);
    let disjunction = ExprData::Nary {
        op: NaryOp::Or,
        exprs: vec![key, local],
    }
    .add(q);
    let mismatch = eq(q, a, right);
    for clause in [local, disjunction, mismatch, key] {
        let q = &mut ctx.query;
        let on = ExprData::Nary {
            op: NaryOp::And,
            exprs: vec![hash, clause],
        }
        .add(q);
        let root = joined(q, outer, inner, on);
        q.set_root(root);
        let (cost, count) = select(&mut ctx, &pg, RequiredProperties::default());
        let OperatorData::Join(join) = cost.root().get(&ctx.query) else {
            panic!()
        };
        assert_eq!(join.on, on);
        let OperatorData::Selection(filter) = join.inner.get(&ctx.query) else {
            panic!()
        };
        assert_eq!(filter.predicate, local);
        if clause == key {
            assert_eq!(count, 10);
            assert_eq!(cost.get(filter.input).unwrap().rows, 1.0);
            assert!(cost.get(filter.input).unwrap().cost.first.total < 10.0);
        } else {
            assert_eq!(count, 7);
            assert_serial_scan(&ctx.query, filter.input);
        }
    }
}

#[test]
fn a_shared_base_column_is_not_an_outer_binding_at_the_scan() {
    let (mut ctx, scan, id, mut pg) = items(1);
    add_index(&mut pg, Some(1));
    let q = &mut ctx.query;
    let (inner, right) = alias(q, scan, id, "b");
    let on = eq(q, id, right);
    let root = joined(q, scan, inner, on);
    q.set_root(root);
    let (cost, count) = select(&mut ctx, &pg, RequiredProperties::default());
    assert_eq!(count, 7);
    let OperatorData::Join(join) = cost.root().get(&ctx.query) else {
        panic!()
    };
    let OperatorData::Rename(rename) = join.inner.get(&ctx.query) else {
        panic!()
    };
    assert_serial_scan(&ctx.query, rename.input);
}

#[test]
fn renamed_probe_keeps_the_outer_occurrence_and_charges_only_the_residual() {
    let (mut ctx, scan, id, mut pg) = items(8);
    add_index(&mut pg, Some(0));
    pg.total_table_pages = Some(2596.0);
    let q = &mut ctx.query;
    let (outer, left) = alias(q, scan, id, "a");
    let (inner, right) = alias(q, scan, id, "b");
    let (inner, right) = alias(q, inner, right, "c");
    let inner = OperatorData::Projection(Projection {
        execution: Execution::Logical,
        columns: vec![right],
        input: inner,
    })
    .add(q);
    let outer_key = ExprData::ColumnRef(left).add(q);
    let inner_key = ExprData::ColumnRef(right).add(q);
    let key = ExprData::Binary {
        op: BinaryOp::Eq,
        left: inner_key,
        right: outer_key,
    }
    .add(q);
    let residual = ExprData::Binary {
        op: BinaryOp::GtEq,
        left: outer_key,
        right: inner_key,
    }
    .add(q);
    let on = ExprData::Nary {
        op: NaryOp::And,
        exprs: vec![residual, key],
    }
    .add(q);
    let root = joined(q, outer, inner, on);
    q.set_root(root);
    let (cost, comparisons) = select(&mut ctx, &pg, RequiredProperties::default());
    assert_eq!(comparisons, 17);
    let q = &ctx.query;
    let OperatorData::Join(join) = cost.root().get(q) else {
        panic!()
    };
    assert_eq!(join.on, on);
    assert!(matches!(
        join.execution,
        Execution::Physical {
            method: JoinMethod::NestedLoop,
            ..
        }
    ));
    let OperatorData::Projection(p) = join.inner.get(q) else {
        panic!()
    };
    let OperatorData::Rename(c) = p.input.get(q) else {
        panic!()
    };
    let OperatorData::Rename(b) = c.input.get(q) else {
        panic!()
    };
    let OperatorData::Scan(scan) = b.input.get(q) else {
        panic!()
    };
    let Execution::Physical {
        method: ScanMethod::BTree(path),
        ..
    } = &scan.execution
    else {
        panic!()
    };
    assert_eq!(path.index.name, "items_pkey");
    assert_eq!(
        path.index.keys[0].order.expr.get(q),
        &ExprData::ColumnRef(id)
    );
    let props = derive_properties(q, &mut ctx.analyses, b.input.get(q)).unwrap();
    assert_eq!(props.required_outer, [left].into());
    let probe = cost.get(b.input).unwrap();
    assert_eq!(probe.rows, 1.0);
    let expected = cost.get(join.outer).unwrap().cost.first.total
        + probe.cost.first.total
        + 7.0 * probe.cost.rescan.total
        + 8.0 * (pg.cpu_tuple_cost + pg.cpu_operator_cost);
    assert_eq!(cost.get(cost.root()).unwrap().cost.first.total, expected);
    for limit in [16, 17] {
        ctx.query.set_root(root);
        let required = RequiredProperties {
            comparison_budget: limit,
            ..Default::default()
        };
        if limit == 16 {
            assert_eq!(
                run(&mut ctx, &pg, required).unwrap(),
                PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted { limit })
            );
        } else {
            assert_eq!(select(&mut ctx, &pg, required).1, limit);
        }
    }
}
