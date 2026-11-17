//! Bounded property-sensitive physical search. Logical subsets alone are not keys.
use super::cost::{JoinWork, PathCost, hash, nested_loop, sort};
use crate::postgres_import::PgSettings;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OrderKey {
    pub relation: usize,
    pub column: String,
    pub descending: bool,
    pub nulls_first: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum PhysicalTree {
    Sequential {
        binding: usize,
    },
    Index {
        binding: usize,
        index: String,
        covering: bool,
        parameterized: bool,
    },
    Hash {
        outer: Box<PhysicalTree>,
        inner: Box<PhysicalTree>,
    },
    NestedLoop {
        outer: Box<PhysicalTree>,
        inner: Box<PhysicalTree>,
    },
    Sort {
        input: Box<PhysicalTree>,
    },
}
#[derive(Debug, Clone)]
pub struct Candidate {
    pub relations: u16,
    pub required_outer: u16,
    pub ordering: Vec<OrderKey>,
    pub cost: PathCost,
    pub rows: f64,
    pub width: f64,
    pub tree: PhysicalTree,
    // Used only by a parameterized base path. Each pair identifies a bound
    // outer column; different probe vectors must not be pruned as equivalent.
    pub probe_keys: Vec<(usize, String)>,
}
type PropertyKey = (u16, Vec<OrderKey>, Vec<(usize, String)>);
type Frontier = BTreeMap<PropertyKey, Vec<Candidate>>;
fn retain(frontier: &mut Frontier, candidate: Candidate) {
    let key = (
        candidate.required_outer,
        candidate.ordering.clone(),
        candidate.probe_keys.clone(),
    );
    let paths = frontier.entry(key).or_default();
    let dominates = |a: &Candidate, b: &Candidate| {
        a.cost.dominates(b.cost) && a.cost.io <= b.cost.io && a.cost.cpu <= b.cost.cpu
    };
    if paths.iter().any(|existing| dominates(existing, &candidate)) {
        return;
    }
    paths.retain(|existing| !dominates(&candidate, existing));
    paths.push(candidate);
}
/// Parameterized *base* inner paths are supported; arbitrary parameterized join
/// subtrees are deliberately not generated. Independent startup/total/I/O/CPU
/// frontiers retain alternatives needed by LIMIT, ordering and repeated probes.
pub fn search(
    leaves: Vec<Vec<Candidate>>,
    settings: &PgSettings,
    required_order: &[OrderKey],
    limit: Option<f64>,
    subset_rows: impl Fn(u16) -> f64,
    equi_keys: impl Fn(u16, u16) -> usize,
    distinct_probes: impl Fn(&Candidate, &Candidate) -> f64,
) -> Result<(Candidate, usize), String> {
    let n = leaves.len();
    if !(1..=8).contains(&n) {
        return Err("physical planning supports one to eight bindings".into());
    }
    let mut table: Vec<Frontier> = (0..(1usize << n)).map(|_| BTreeMap::new()).collect();
    for (binding, paths) in leaves.into_iter().enumerate() {
        for path in paths {
            if path.relations != 1 << binding
                || path.required_outer & path.relations != 0
                || path.required_outer & !((1u16 << n) - 1) != 0
            {
                return Err("inconsistent physical source/required-outer bindings".into());
            }
            retain(&mut table[1 << binding], path);
        }
    }
    let mut evaluated = 0;
    for size in 2..=n {
        for mask in 1..(1u16 << n) {
            if mask.count_ones() as usize != size {
                continue;
            }
            let mut result = Frontier::new();
            let mut left = (mask - 1) & mask;
            while left > 0 {
                let right = mask ^ left;
                if right == 0 {
                    left = (left - 1) & mask;
                    continue;
                }
                for outer in table[left as usize]
                    .values()
                    .flatten()
                    .filter(|path| path.required_outer == 0)
                {
                    for inner in table[right as usize]
                        .values()
                        .flatten()
                        .filter(|path| path.required_outer & !left == 0)
                    {
                        evaluated += 1;
                        if evaluated > 2_000_000 {
                            return Err("physical candidate evaluation budget exceeded".into());
                        }
                        let rows = subset_rows(mask);
                        let width = outer.width + inner.width;
                        let parameterized = inner.required_outer != 0;
                        let keys = equi_keys(left, right);
                        let work = JoinWork {
                            outer_rows: outer.rows,
                            inner_rows: inner.rows,
                            outer_width: outer.width,
                            inner_width: inner.width,
                            output_rows: rows,
                            keys,
                        };
                        let cost = nested_loop(
                            outer.cost,
                            inner.cost,
                            work,
                            parameterized,
                            distinct_probes(outer, inner),
                            settings,
                        );
                        retain(
                            &mut result,
                            Candidate {
                                relations: mask,
                                required_outer: 0,
                                ordering: outer.ordering.clone(),
                                cost,
                                rows,
                                width,
                                tree: PhysicalTree::NestedLoop {
                                    outer: Box::new(outer.tree.clone()),
                                    inner: Box::new(inner.tree.clone()),
                                },
                                probe_keys: vec![],
                            },
                        );
                        if !parameterized && keys > 0 {
                            let cost = hash(outer.cost, inner.cost, work, settings);
                            retain(
                                &mut result,
                                Candidate {
                                    relations: mask,
                                    required_outer: 0,
                                    ordering: vec![],
                                    cost,
                                    rows,
                                    width,
                                    tree: PhysicalTree::Hash {
                                        outer: Box::new(outer.tree.clone()),
                                        inner: Box::new(inner.tree.clone()),
                                    },
                                    probe_keys: vec![],
                                },
                            );
                        }
                    }
                }
                left = (left - 1) & mask;
            }
            table[mask as usize] = result;
        }
    }
    let mut best: Option<Candidate> = None;
    for mut candidate in table
        .last_mut()
        .unwrap()
        .values_mut()
        .flat_map(|paths| paths.drain(..))
        .filter(|path| path.required_outer == 0)
    {
        if !candidate.ordering.starts_with(required_order) {
            candidate.cost = sort(candidate.cost, candidate.rows, candidate.width, settings);
            candidate.tree = PhysicalTree::Sort {
                input: Box::new(candidate.tree),
            };
            candidate.ordering = required_order.to_vec();
        }
        if best.as_ref().is_none_or(|existing| {
            candidate.cost.score(candidate.rows, limit) < existing.cost.score(existing.rows, limit)
        }) {
            best = Some(candidate);
        }
    }
    best.map(|best| (best, evaluated))
        .ok_or_else(|| "no physical path satisfies required outer bindings".into())
}
