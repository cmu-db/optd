//! Build explicit access paths from validated metadata and original-block bindings.
use super::{
    cost::{self, RelationWork},
    indexes::eligible_index,
    input::{ColumnRef, Inputs, quote},
    search::{self, Candidate, PhysicalTree},
};
use crate::{postgres_advisor::plan_sql, postgres_import::ValidatedImport};
use datafusion::sql::sqlparser::ast::Expr;
use optd_core::{AnalysisContext, CardinalityEstimationV1};
use std::collections::{BTreeMap, BTreeSet};

async fn estimate(
    catalog: &ValidatedImport,
    inputs: &Inputs,
    binding: usize,
    predicates: &[Expr],
) -> Result<f64, String> {
    let source = &inputs.bindings[binding];
    let mut sql = format!(
        "SELECT * FROM {}.{} AS {}",
        quote(&source.schema),
        quote(&source.table),
        quote(&source.alias)
    );
    if !predicates.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(
            &predicates
                .iter()
                .map(|expr| format!("({expr})"))
                .collect::<Vec<_>>()
                .join(" AND "),
        );
    }
    // Internal metadata-only cardinality query, never execution or emitted SQL.
    // Original client SQL remains byte-preserved for every recommendation.
    let output = plan_sql(&catalog.snapshot, &sql)
        .await
        .map_err(|error| format!("physical leaf estimation: {}", error.message))?;
    let root = output.plan.query.root().ok_or("missing leaf root")?;
    AnalysisContext::new(output.plan.catalog.clone())
        .get::<CardinalityEstimationV1>(&output.plan.query, root)
        .map(|profile| profile.rows.value)
        .map_err(|error| error.to_string())
}
fn ndv(catalog: &ValidatedImport, inputs: &Inputs, column: &ColumnRef, filtered: f64) -> f64 {
    if inputs
        .local_quals(&catalog.bundle, column.binding, &column.name)
        .1
    {
        return 1.0;
    }
    let source = &inputs.bindings[column.binding];
    catalog
        .snapshot
        .tables
        .iter()
        .find(|table| table.name == source.table)
        .and_then(|table| table.statistics.as_ref())
        .and_then(|stats| stats.column_statistics.get(&column.name))
        .and_then(|stats| stats.distinct)
        .map(|ndv| ndv as f64)
        .unwrap_or_else(|| filtered.sqrt())
        .min(filtered)
        .max(1.0)
}
fn compatible(left: u32, right: u32) -> bool {
    left == right
        || ([20, 21, 23].contains(&left) && [20, 21, 23].contains(&right))
        || ([25, 1043].contains(&left) && [25, 1043].contains(&right))
        || ([700, 701].contains(&left) && [700, 701].contains(&right))
}
fn output_rows(catalog: &ValidatedImport, inputs: &Inputs, base: &[f64], mask: u64) -> f64 {
    let mut rows = base
        .iter()
        .enumerate()
        .filter(|(binding, _)| mask & (1 << binding) != 0)
        .map(|(_, rows)| rows)
        .product::<f64>();
    let mut parent: BTreeMap<ColumnRef, ColumnRef> = BTreeMap::new();
    let mut distinct = BTreeMap::new();
    let mut null_accounted = BTreeSet::new();
    fn find(parent: &BTreeMap<ColumnRef, ColumnRef>, column: &ColumnRef) -> ColumnRef {
        let mut current = column.clone();
        while let Some(next) = parent.get(&current) {
            if next == &current {
                break;
            }
            current = next.clone();
        }
        current
    }
    for equality in &inputs.joins {
        if mask & (1 << equality.left.binding) == 0 || mask & (1 << equality.right.binding) == 0 {
            continue;
        }
        for column in [&equality.left, &equality.right] {
            if null_accounted.insert(column.clone())
                && !inputs
                    .local_quals(&catalog.bundle, column.binding, &column.name)
                    .1
            {
                rows *= 1.0
                    - inputs
                        .column(&catalog.bundle, column)
                        .null_frac
                        .unwrap_or(0.0);
            }
        }
        let left = find(&parent, &equality.left);
        let right = find(&parent, &equality.right);
        if left == right {
            continue;
        }
        let left_ndv = *distinct
            .entry(left.clone())
            .or_insert_with(|| ndv(catalog, inputs, &left, base[left.binding]));
        let right_ndv = *distinct
            .entry(right.clone())
            .or_insert_with(|| ndv(catalog, inputs, &right, base[right.binding]));
        rows /= left_ndv.max(right_ndv);
        parent.insert(right, left.clone());
        distinct.insert(left, left_ndv.min(right_ndv));
    }
    // Saturation is a numerical guard, not an assertion about actual population.
    rows.clamp(0.0, 1e30)
}
pub async fn choose(
    catalog: &ValidatedImport,
    inputs: &Inputs,
    splits: &[(u64, u64)],
) -> Result<(Candidate, usize, Vec<String>), String> {
    let mut warnings = inputs.warnings.clone();
    let mut leaves = vec![];
    let mut base = vec![];
    for binding in 0..inputs.bindings.len() {
        let relation = inputs.relation(&catalog.bundle, binding);
        let rows = if relation.rows >= 0.0 {
            relation.rows
        } else {
            warnings.push(format!(
                "Unknown reltuples for {}; physical model uses the explicit 1000-row fallback.",
                relation.name
            ));
            1000.0
        };
        let field_width = |name: &str| {
            relation
                .columns
                .iter()
                .find(|column| column.name == name)
                .and_then(|column| column.avg_width)
                .map_or(16.0, |width| f64::from(width.max(1)))
        };
        let heap_width = 24.0
            + relation
                .columns
                .iter()
                .map(|column| field_width(&column.name))
                .sum::<f64>();
        let width = 24.0
            + inputs.required[binding]
                .iter()
                .map(|name| field_width(name))
                .sum::<f64>();
        let pages = if relation.pages > 0 {
            relation.pages as f64
        } else {
            (rows * heap_width / 8192.0).ceil().max(1.0)
        };
        let table = RelationWork {
            rows,
            pages,
            all_visible: relation.all_visible_pages.max(0) as f64 / pages,
        };
        let filtered = estimate(catalog, inputs, binding, &inputs.local[binding]).await?;
        base.push(filtered);
        let mut paths = vec![Candidate {
            relations: 1 << binding,
            required_outer: 0,
            ordering: vec![],
            cost: cost::sequential(table, inputs.local[binding].len(), &catalog.bundle.settings),
            rows: filtered,
            width,
            tree: PhysicalTree::Sequential { binding },
            probe_keys: vec![],
        }];
        for raw in &relation.indexes {
            let index = match eligible_index(relation, raw, binding) {
                Ok(index) => index,
                Err(warning) => {
                    warnings.push(warning);
                    continue;
                }
            };
            let mut constants = vec![];
            let mut fixed = 0;
            for key in &index.keys {
                let (quals, equality) = inputs.local_quals(&catalog.bundle, binding, &key.column);
                constants.extend(quals);
                if !equality {
                    break;
                }
                fixed += 1;
            }
            let tuples = estimate(catalog, inputs, binding, &constants).await?;
            let correlation = inputs
                .column(
                    &catalog.bundle,
                    &ColumnRef {
                        binding,
                        name: index.keys[0].column.clone(),
                    },
                )
                .correlation
                .unwrap_or(0.0);
            let covering = index.covers(&inputs.required[binding]);
            for only in [false, true].into_iter().filter(|only| !*only || covering) {
                for mut ordering in [index.keys.clone(), index.backward_order()] {
                    ordering.drain(..fixed);
                    paths.push(Candidate {
                        relations: 1 << binding,
                        required_outer: 0,
                        ordering,
                        cost: cost::index(
                            table,
                            index.pages,
                            tuples,
                            correlation,
                            only,
                            inputs.local[binding].len(),
                            &catalog.bundle.settings,
                        ),
                        rows: filtered,
                        width,
                        tree: PhysicalTree::Index {
                            binding,
                            index: index.name.clone(),
                            covering: only,
                            parameterized: false,
                        },
                        probe_keys: vec![],
                    });
                }
            }
            // Prefix combinations retain alternative outer dependencies, rather
            // than choosing an arbitrary binding for a parameterized lookup.
            let mut combinations: Vec<Vec<(ColumnRef, ColumnRef)>> = vec![vec![]];
            let mut param_constants = vec![];
            let mut all_equal = true;
            for key in &index.keys {
                let (quals, equality) = inputs.local_quals(&catalog.bundle, binding, &key.column);
                param_constants.extend(quals);
                if equality {
                    continue;
                }
                let column = ColumnRef {
                    binding,
                    name: key.column.clone(),
                };
                let peers: Vec<_> = inputs
                    .joins
                    .iter()
                    .filter_map(|edge| {
                        if edge.left == column {
                            Some(edge.right.clone())
                        } else if edge.right == column {
                            Some(edge.left.clone())
                        } else {
                            None
                        }
                    })
                    .filter(|peer| {
                        compatible(
                            inputs.column(&catalog.bundle, &column).type_oid,
                            inputs.column(&catalog.bundle, peer).type_oid,
                        )
                    })
                    .collect();
                if peers.is_empty() {
                    all_equal = false;
                    break;
                }
                let mut next = vec![];
                for previous in &combinations {
                    for peer in &peers {
                        let mut combination = previous.clone();
                        combination.push((column.clone(), peer.clone()));
                        next.push(combination);
                    }
                }
                if next.len() > 256 {
                    return Err("parameterized B-tree prefix combination budget exceeded".into());
                }
                combinations = next;
            }
            let const_rows = estimate(catalog, inputs, binding, &param_constants).await?;
            for params in combinations.into_iter().filter(|params| !params.is_empty()) {
                let mut required_outer = 0;
                let mut divisor = 1.0;
                for (inner, peer) in &params {
                    required_outer |= 1 << peer.binding;
                    divisor *= ndv(catalog, inputs, inner, rows);
                }
                let tuples = if index.unique && all_equal {
                    (const_rows / divisor).min(1.0)
                } else {
                    const_rows / divisor
                };
                for only in [false, true].into_iter().filter(|only| !*only || covering) {
                    paths.push(Candidate {
                        relations: 1 << binding,
                        required_outer,
                        ordering: vec![],
                        cost: cost::index(
                            table,
                            index.pages,
                            tuples,
                            correlation,
                            only,
                            inputs.local[binding].len(),
                            &catalog.bundle.settings,
                        ),
                        rows: (filtered / divisor).min(tuples),
                        width,
                        tree: PhysicalTree::Index {
                            binding,
                            index: index.name.clone(),
                            covering: only,
                            parameterized: true,
                        },
                        probe_keys: params
                            .iter()
                            .map(|(_, peer)| (peer.binding, peer.name.clone()))
                            .collect(),
                    });
                }
            }
        }
        leaves.push(paths);
    }
    let required: Vec<_> = inputs
        .ordering
        .iter()
        .filter(|key| {
            !inputs
                .local_quals(&catalog.bundle, key.relation, &key.column)
                .1
        })
        .cloned()
        .collect();
    let (chosen, evaluations) = search::search(
        leaves,
        &catalog.bundle.settings,
        (&required, inputs.limit),
        |mask| output_rows(catalog, inputs, &base, mask),
        |left, right| {
            inputs
                .joins
                .iter()
                .filter(|edge| {
                    (left & (1 << edge.left.binding) != 0 && right & (1 << edge.right.binding) != 0)
                        || (right & (1 << edge.left.binding) != 0
                            && left & (1 << edge.right.binding) != 0)
                })
                .count()
        },
        Some(splits),
        |outer, inner| {
            inner
                .probe_keys
                .iter()
                .map(|(binding, name)| {
                    ndv(
                        catalog,
                        inputs,
                        &ColumnRef {
                            binding: *binding,
                            name: name.clone(),
                        },
                        base[*binding],
                    )
                })
                .product::<f64>()
                .min(outer.rows)
        },
    )?;
    warnings.push("PostgreSQL-oriented costs are independent-attribute, buffer/cache and spill approximations, not PostgreSQL estimates, measured time or a performance guarantee.".into());
    Ok((chosen, evaluations, warnings))
}
