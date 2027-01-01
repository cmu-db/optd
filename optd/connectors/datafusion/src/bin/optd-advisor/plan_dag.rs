//! Project the winning operator graph without recomputing costs.
use std::collections::HashMap;

use optd_core::{
    Execution, Operator, OperatorData, PhysicalDecision, QueryContext, Relation,
    physical::{JoinMethod, NodeEstimate, PlanCost, ScanMethod},
};
use optd_datafusion::postgres_advisor::PlanningOutput;
use serde::Serialize;

use super::plan_details::{Details, Renderer};

const MAX_NODES: usize = 512;
const MAX_DEPTH: usize = 64;

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(super) enum PlanDag<'a> {
    Selected {
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<Scope>,
        root_id: usize,
        nodes: Vec<Node<'a>>,
    },
    LogicalOnly,
    Unavailable,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Scope {
    JoinSubtree,
}

impl<'a> PlanDag<'a> {
    pub(super) fn project(output: &'a PlanningOutput) -> Self {
        let (cost, scope) = match output.physical.as_ref().map(|result| &result.decision) {
            Some(PhysicalDecision::Selected { cost, .. }) => (cost, None),
            Some(PhysicalDecision::SelectedJoinSubtree { cost, .. }) => {
                (cost, Some(Scope::JoinSubtree))
            }
            Some(PhysicalDecision::Skipped(_)) | None => return Self::LogicalOnly,
        };
        let mut walk = Walk::new(&output.plan.query, Some(cost));
        let Some(root_id) = walk.visit(cost.root(), None, 1) else {
            return Self::Unavailable;
        };
        // The core cost map covers the entire selected graph, including any expression subqueries.
        if walk.nodes.len() != cost.nodes().len() {
            return Self::Unavailable;
        }
        let mut renderer = Renderer::new(walk.query);
        for (&op, node) in walk.operators.iter().zip(&walk.nodes) {
            renderer.bind(op.get(walk.query), node.alias);
        }
        for (&op, node) in walk.operators.iter().zip(&mut walk.nodes) {
            node.details = renderer.details(op.get(walk.query));
        }
        Self::Selected {
            scope,
            root_id,
            nodes: walk.nodes,
        }
    }

    pub(super) fn clear_details(&mut self) -> bool {
        let Self::Selected { nodes, .. } = self else {
            return false;
        };
        let mut had_details = false;
        for node in nodes {
            had_details |= node.details.take().is_some();
        }
        had_details
    }
}

#[derive(Serialize)]
pub(super) struct Node<'a> {
    id: usize,
    operator: &'static str,
    children: Vec<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    alias: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    index: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimates: Option<Estimates>,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<Details>,
}

#[derive(Serialize)]
struct Estimates {
    rows: f64,
    width: f64,
    startup: f64,
    total: f64,
    rescan_startup: f64,
    rescan_total: f64,
}

impl Estimates {
    fn retained(&self) -> bool {
        [
            self.rows,
            self.width,
            self.startup,
            self.total,
            self.rescan_startup,
            self.rescan_total,
        ]
        .into_iter()
        .all(f64::is_finite)
    }
}

impl From<&NodeEstimate> for Estimates {
    fn from(estimate: &NodeEstimate) -> Self {
        Self {
            rows: estimate.rows,
            width: estimate.width,
            startup: estimate.cost.first.startup,
            total: estimate.cost.first.total,
            rescan_startup: estimate.cost.rescan.startup,
            rescan_total: estimate.cost.rescan.total,
        }
    }
}

enum Visit<'a> {
    Active,
    Done { id: usize, alias: Option<&'a str> },
}

struct Walk<'a> {
    query: &'a QueryContext,
    cost: Option<&'a PlanCost>,
    visits: HashMap<Operator, Visit<'a>>,
    nodes: Vec<Node<'a>>,
    operators: Vec<Operator>,
}

impl<'a> Walk<'a> {
    fn new(query: &'a QueryContext, cost: Option<&'a PlanCost>) -> Self {
        Self {
            query,
            cost,
            visits: HashMap::new(),
            nodes: Vec::new(),
            operators: Vec::new(),
        }
    }

    fn visit(&mut self, op: Operator, alias: Option<&'a str>, depth: usize) -> Option<usize> {
        if depth > MAX_DEPTH {
            return None;
        }
        match self.visits.get(&op) {
            Some(Visit::Done { id, alias: prior }) if *prior == alias => return Some(*id),
            Some(_) => return None,
            None if self.visits.len() >= MAX_NODES => return None,
            None => {}
        }
        self.visits.insert(op, Visit::Active);
        let data = op.get(self.query);
        let (operator, scan_alias, index) = match data {
            OperatorData::Scan(scan) => {
                let Execution::Physical { method, .. } = &scan.execution else {
                    return None;
                };
                let alias = Some(alias.unwrap_or(scan.table.table()));
                match method {
                    ScanMethod::Sequential { .. } => ("seq_scan", alias, None),
                    ScanMethod::BTree(path) => {
                        ("index_scan", alias, Some(path.index.name.as_str()))
                    }
                }
            }
            OperatorData::Join(join) => {
                let name = match join.execution {
                    Execution::Physical {
                        method: JoinMethod::Hash { .. },
                        ..
                    } => "hash_join",
                    Execution::Physical {
                        method: JoinMethod::NestedLoop,
                        ..
                    } => "nested_loop",
                    Execution::Logical => return None,
                };
                (name, None, None)
            }
            OperatorData::Output(_) => ("output", None, None),
            OperatorData::Projection(_) => ("projection", None, None),
            OperatorData::Map(_) => ("map", None, None),
            OperatorData::Selection(_) => ("filter", None, None),
            OperatorData::Rename(_) => ("rename", None, None),
            OperatorData::Aggregation(_) => ("aggregate", None, None),
            OperatorData::Sort(_) if !data.is_logical() => ("sort", None, None),
            _ => return None,
        };
        let child_alias = match data {
            OperatorData::Rename(rename) => Some(rename.alias.as_str()),
            _ => alias,
        };
        let children = data
            .inputs()
            .into_iter()
            .map(|child| self.visit(child, child_alias, depth + 1))
            .collect::<Option<Vec<_>>>()?;
        let id = self.nodes.len();
        self.operators.push(op);
        self.nodes.push(Node {
            id,
            operator,
            children,
            alias: scan_alias,
            index,
            estimates: self
                .cost
                .and_then(|cost| cost.get(op))
                .map(Estimates::from)
                .filter(Estimates::retained),
            details: None,
        });
        self.visits.insert(op, Visit::Done { id, alias });
        Some(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use optd_core::{ExprData, Join, JoinType, Output, ScalarValue, Scan, TableRef};
    use std::num::NonZeroUsize;

    fn scan(query: &mut QueryContext) -> Operator {
        OperatorData::Scan(Scan {
            execution: Execution::Physical {
                method: ScanMethod::Sequential {
                    parallel_aware: false,
                },
                parallelism: NonZeroUsize::MIN,
            },
            table: TableRef::bare("t"),
            columns: vec![],
        })
        .add(query)
    }

    fn join(query: &mut QueryContext, outer: Operator, inner: Operator) -> Operator {
        let on = ExprData::Literal(ScalarValue::Boolean(true)).add(query);
        OperatorData::Join(Join {
            execution: Execution::Physical {
                method: JoinMethod::NestedLoop,
                parallelism: NonZeroUsize::MIN,
            },
            join_type: JoinType::Inner,
            outer,
            inner,
            on,
        })
        .add(query)
    }

    fn output(query: &mut QueryContext, input: Operator) -> Operator {
        OperatorData::Output(Output {
            execution: Execution::Physical {
                method: (),
                parallelism: NonZeroUsize::MIN,
            },
            input,
        })
        .add(query)
    }

    #[test]
    fn keeps_shared_nodes_and_ordered_edges_but_omits_unreachable_nodes() {
        let mut query = QueryContext::default();
        let shared = scan(&mut query);
        let _unreachable = scan(&mut query);
        let other = output(&mut query, shared);
        let root = join(&mut query, other, shared);
        let mut walk = Walk::new(&query, None);
        let root_id = walk.visit(root, None, 1).unwrap();
        let [scan, wrapper, join] = walk.nodes.as_slice() else {
            panic!("expected one scan, a wrapper and a join");
        };
        assert_eq!(join.id, root_id);
        assert_eq!(join.children, [wrapper.id, scan.id]);
        assert_eq!(wrapper.children, [scan.id]);
        assert!(scan.children.is_empty());
    }

    #[test]
    fn rejects_cycles_and_bounds_traversal() {
        let mut query = QueryContext::default();
        let leaf = scan(&mut query);
        let cycle = output(&mut query, leaf);
        let OperatorData::Output(data) = cycle.get_mut(&mut query) else {
            unreachable!();
        };
        data.input = cycle;
        assert_eq!(Walk::new(&query, None).visit(cycle, None, 1), None);

        let mut root = leaf;
        for _ in 1..MAX_DEPTH {
            root = output(&mut query, root);
        }
        assert!(Walk::new(&query, None).visit(root, None, 1).is_some());
        let too_deep = output(&mut query, root);
        assert_eq!(Walk::new(&query, None).visit(too_deep, None, 1), None);

        let mut level: Vec<_> = (0..MAX_NODES / 2).map(|_| scan(&mut query)).collect();
        while level.len() > 1 {
            level = level
                .chunks_exact(2)
                .map(|pair| join(&mut query, pair[0], pair[1]))
                .collect();
        }
        let at_limit = output(&mut query, level[0]);
        assert!(Walk::new(&query, None).visit(at_limit, None, 1).is_some());
        let too_wide = output(&mut query, at_limit);
        assert_eq!(Walk::new(&query, None).visit(too_wide, None, 1), None);
    }
}
