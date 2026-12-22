use super::{AdvisorError, ScanBinding};
use optd_core::{TableRef, physical::postgres::PgPlanningMetadata};

/// Bind only after SQL resolution. The import registers three names per heap,
/// but each source occurrence contributes exactly once, even in a self-join.
pub(super) fn bind(
    metadata: &mut PgPlanningMetadata,
    bindings: &[ScanBinding],
) -> Result<(), AdvisorError> {
    if metadata.total_table_pages.is_some() || bindings.is_empty() {
        return Ok(());
    }
    let mut total = 0.0;
    for binding in bindings {
        let table = TableRef::partial(binding.schema.as_str(), binding.table.as_str());
        let Some(stats) = metadata.relations.get(&table) else {
            // Unknown populations have no entry. Leave the total unknown and
            // let scan costing report the missing statistics as usual.
            return Ok(());
        };
        total += stats.pages;
        // Imported block counts are integers. At 2^53 the next block can
        // round away, including when the import converts i64 to f64.
        if !stats.pages.is_finite()
            || stats.pages < 0.0
            || stats.pages.fract() != 0.0
            || total >= (1_u64 << 53) as f64
        {
            return Err(AdvisorError::new(
                "optimization_failed",
                "query heap pages must be whole, nonnegative and total less than 2^53",
            ));
        }
    }
    metadata.total_table_pages = Some(total);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use optd_core::physical::postgres::PgRelationStats;

    fn binding(occurrence: usize, name: &str) -> ScanBinding {
        ScanBinding {
            query_block: 0,
            occurrence,
            schema: "public".into(),
            table: name.into(),
            alias: format!("t{occurrence}"),
        }
    }

    #[test]
    fn complete_zero_is_not_missing_and_explicit_context_is_preserved() {
        let mut pg = PgPlanningMetadata::default();
        let empty = PgRelationStats {
            pages: 0.0,
            rows: 0.0,
        };
        pg.relations.insert(TableRef::partial("public", "a"), empty);
        bind(&mut pg, &[]).unwrap();
        assert_eq!(pg.total_table_pages, None);
        bind(&mut pg, &[binding(0, "a"), binding(1, "b")]).unwrap();
        assert_eq!(pg.total_table_pages, None);
        bind(&mut pg, &[binding(0, "a")]).unwrap();
        assert_eq!(pg.total_table_pages, Some(0.0));
        pg.total_table_pages = Some(42.0);
        bind(&mut pg, &[binding(0, "a")]).unwrap();
        assert_eq!(pg.total_table_pages, Some(42.0));
    }

    #[test]
    fn invalid_or_overflowing_counts_never_publish_a_partial_sum() {
        for pages in [
            -1.0,
            0.5,
            f64::NAN,
            f64::INFINITY,
            f64::MAX,
            (1_u64 << 52) as f64,
        ] {
            let mut pg = PgPlanningMetadata::default();
            pg.relations.insert(
                TableRef::partial("public", "a"),
                PgRelationStats { pages, rows: 1.0 },
            );
            assert!(bind(&mut pg, &[binding(0, "a"), binding(1, "a")]).is_err());
            assert_eq!(pg.total_table_pages, None);
        }
    }
}
