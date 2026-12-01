//! Owned formatter: every method hint originates from a chosen physical node.
use super::{input::quote, search::PhysicalTree};
use crate::postgres_advisor::{JoinTree, ScanBinding};
use optd_core::{OptimizerVisualizerNode, OptimizerVisualizerValue};
use std::collections::BTreeMap;

pub fn bindings_and_splits(
    tree: &JoinTree,
    output: &mut Vec<ScanBinding>,
    splits: &mut Vec<(u64, u64)>,
) -> u64 {
    match tree {
        JoinTree::Scan { binding } => {
            output.push(binding.clone());
            1 << binding.occurrence
        }
        JoinTree::Join { outer, inner } => {
            let left = bindings_and_splits(outer, output, splits);
            let right = bindings_and_splits(inner, output, splits);
            splits.push((left, right));
            left | right
        }
    }
}
pub fn join_tree(tree: &PhysicalTree, bindings: &[ScanBinding]) -> JoinTree {
    match tree {
        PhysicalTree::Sequential { binding } | PhysicalTree::Index { binding, .. } => {
            JoinTree::Scan {
                binding: bindings[*binding].clone(),
            }
        }
        PhysicalTree::Hash { outer, inner } | PhysicalTree::NestedLoop { outer, inner } => {
            JoinTree::Join {
                outer: Box::new(join_tree(outer, bindings)),
                inner: Box::new(join_tree(inner, bindings)),
            }
        }
        PhysicalTree::Sort { input } => join_tree(input, bindings),
    }
}
fn pair(tree: &JoinTree) -> String {
    match tree {
        JoinTree::Scan { binding } => quote(&binding.alias),
        JoinTree::Join { outer, inner } => format!("({} {})", pair(outer), pair(inner)),
    }
}
pub fn hints(tree: &PhysicalTree, bindings: &[ScanBinding]) -> Vec<String> {
    fn methods(
        tree: &PhysicalTree,
        bindings: &[ScanBinding],
        output: &mut Vec<String>,
    ) -> Vec<String> {
        match tree {
            PhysicalTree::Sequential { binding } => {
                let alias = quote(&bindings[*binding].alias);
                output.push(format!("SeqScan({alias})"));
                vec![alias]
            }
            PhysicalTree::Index {
                binding,
                index,
                covering,
                ..
            } => {
                let alias = quote(&bindings[*binding].alias);
                let method = if *covering {
                    "IndexOnlyScan"
                } else {
                    "IndexScan"
                };
                output.push(format!("{method}({alias} {})", quote(index)));
                vec![alias]
            }
            PhysicalTree::Hash { outer, inner } | PhysicalTree::NestedLoop { outer, inner } => {
                let mut aliases = methods(outer, bindings, output);
                aliases.extend(methods(inner, bindings, output));
                let method = if matches!(tree, PhysicalTree::Hash { .. }) {
                    "HashJoin"
                } else {
                    "NestLoop"
                };
                output.push(format!("{method}({})", aliases.join(" ")));
                aliases
            }
            PhysicalTree::Sort { input } => methods(input, bindings, output),
        }
    }
    let mut output = vec![];
    let logical = join_tree(tree, bindings);
    if matches!(logical, JoinTree::Join { .. }) {
        output.push(format!("Leading({})", pair(&logical)));
    }
    methods(tree, bindings, &mut output);
    output
}
pub fn visual(tree: &PhysicalTree, bindings: &[ScanBinding]) -> OptimizerVisualizerNode {
    let (op, title, table, children) = match tree {
        PhysicalTree::Sequential { binding } => (
            "pg_seq_scan",
            "PG-oriented Seq Scan",
            Some(bindings[*binding].alias.clone()),
            vec![],
        ),
        PhysicalTree::Index {
            binding,
            index,
            covering,
            parameterized,
        } => {
            let mut node = OptimizerVisualizerNode {
                op: if *covering {
                    "pg_index_only_scan"
                } else {
                    "pg_index_scan"
                }
                .into(),
                title: if *covering {
                    "PG-oriented Index Only eligibility"
                } else {
                    "PG-oriented Index Scan"
                }
                .into(),
                table: Some(bindings[*binding].alias.clone()),
                children: vec![],
                properties: BTreeMap::new(),
            };
            node.properties.insert(
                "index".into(),
                OptimizerVisualizerValue::String(index.clone()),
            );
            node.properties.insert(
                "parameterized".into(),
                OptimizerVisualizerValue::String(parameterized.to_string()),
            );
            return node;
        }
        PhysicalTree::Hash { outer, inner } => (
            "pg_hash_join",
            "PG-oriented Hash Join",
            None,
            vec![visual(outer, bindings), visual(inner, bindings)],
        ),
        PhysicalTree::NestedLoop { outer, inner } => (
            "pg_nest_loop",
            "PG-oriented Nested Loop",
            None,
            vec![visual(outer, bindings), visual(inner, bindings)],
        ),
        PhysicalTree::Sort { input } => (
            "pg_sort",
            "Required ordering (modeled Sort)",
            None,
            vec![visual(input, bindings)],
        ),
    };
    OptimizerVisualizerNode {
        op: op.into(),
        title: title.into(),
        table,
        children,
        properties: BTreeMap::new(),
    }
}
