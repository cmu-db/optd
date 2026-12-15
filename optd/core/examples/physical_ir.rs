//! Run with `cargo run -p optd-core --example physical_ir`.

mod grouped_sum;

use optd_core::{Operator, OperatorData, QueryContext, Relation};

fn print_tree(query: &QueryContext, root: Operator, depth: usize) {
    let node = root.get(query);
    println!("{:depth$}{root} {node:?}", "");
    for child in node.inputs() {
        print_tree(query, child, depth + 2);
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let grouped_sum::GroupedSum {
        plan,
        serial,
        parallel,
        worker_only,
    } = grouped_sum::grouped_sum()?;
    let query = &plan.query;
    for (name, root) in [
        ("Serial", serial),
        ("Two workers and leader", parallel),
        ("One worker, leader off", worker_only),
    ] {
        println!("{name}:");
        print_tree(query, root, 0);
    }
    println!(
        "Logical root unchanged: {}\n{}",
        query.root().unwrap(),
        query.pretty()
    );
    println!(
        "OperatorData: {} bytes; arena: {} operators, {} expressions, {} columns",
        size_of::<OperatorData>(),
        query.operator_count(),
        query.expr_count(),
        query.column_count()
    );
    Ok(())
}
