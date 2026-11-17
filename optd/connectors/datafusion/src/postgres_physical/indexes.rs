//! Eligibility is an explicit metadata decision, not inferred from SQL predicates.
use super::search::OrderKey;
use crate::postgres_import::{PgIndex, PgRelation};
use std::collections::BTreeSet;

#[derive(Debug, Clone)]
pub struct BtreeIndex {
    pub name: String,
    pub keys: Vec<OrderKey>,
    pub included: BTreeSet<String>,
    pub pages: f64,
    pub unique: bool,
}
fn hint_safe(name: &str) -> bool {
    !name.is_empty()
        && !name.contains("/*")
        && !name.contains("*/")
        && !name.chars().any(char::is_control)
}
pub fn eligible_index(
    relation: &PgRelation,
    index: &PgIndex,
    binding: usize,
) -> Result<BtreeIndex, String> {
    let reject = |reason: &str| format!("index {} retained but not eligible: {reason}", index.name);
    if relation.kind != "r" || relation.is_partition {
        return Err(reject("partitioned/nonordinary relation"));
    }
    if index.method != "btree" || index.kind != "i" {
        return Err(reject("only ordinary B-tree indexes are supported"));
    }
    if !index.valid || !index.ready || !index.live {
        return Err(reject("index is not valid, ready and live"));
    }
    if index.predicate.is_some() || index.expressions.is_some() {
        return Err(reject(
            "partial/expression indexes are outside this implementation",
        ));
    }
    if !hint_safe(&index.name) {
        return Err(reject(
            "name cannot be safely represented inside a hint comment",
        ));
    }
    if index.keys.is_empty() {
        return Err(reject("no key columns"));
    }
    let mut seen = BTreeSet::new();
    let mut keys = Vec::new();
    for key in &index.keys {
        let name = key
            .column
            .as_ref()
            .filter(|_| key.expression.is_none())
            .ok_or_else(|| reject("noncolumn key"))?;
        let column = relation
            .columns
            .iter()
            .find(|column| &column.name == name)
            .ok_or_else(|| reject("unknown key column"))?;
        if !seen.insert(name.clone()) {
            return Err(reject("duplicate key columns"));
        }
        if key.opclass_default != Some(true)
            || key.opclass_namespace.as_deref() != Some("pg_catalog")
        {
            return Err(reject("nondefault/specialized operator class"));
        }
        if key.collation != column.collation
            || key.collation_namespace != column.collation_namespace
        {
            return Err(reject("index collation differs from the column"));
        }
        if column.collation.is_some()
            && (column.collation_deterministic != Some(true)
                || key.collation_deterministic != Some(true))
        {
            return Err(reject("unknown/nondeterministic collation"));
        }
        keys.push(OrderKey {
            relation: binding,
            column: name.clone(),
            descending: key.descending,
            nulls_first: key.nulls_first,
        });
    }
    let included = index.includes.iter().cloned().collect();
    Ok(BtreeIndex {
        name: index.name.clone(),
        keys,
        included,
        pages: (index.pages as f64).max(1.0),
        unique: index.unique,
    })
}
impl BtreeIndex {
    /// Coverage permits an IndexOnlyScan candidate; it never proves heap-free
    /// execution. Visibility-map fraction still contributes heap work to cost.
    pub fn covers(&self, required: &BTreeSet<String>) -> bool {
        required.iter().all(|column| {
            self.included.contains(column) || self.keys.iter().any(|key| &key.column == column)
        })
    }
    pub fn backward_order(&self) -> Vec<OrderKey> {
        self.keys
            .iter()
            .map(|key| OrderKey {
                descending: !key.descending,
                nulls_first: !key.nulls_first,
                ..key.clone()
            })
            .collect()
    }
}
