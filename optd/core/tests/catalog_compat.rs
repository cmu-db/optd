use optd_core::{Catalog, MemoryCatalog};

trait ExtendedCatalog: Catalog {
    fn type_id(&self) -> u32;
}

impl ExtendedCatalog for MemoryCatalog {
    fn type_id(&self) -> u32 {
        42
    }
}

#[test]
fn downstream_catalog_can_define_type_id() {
    let catalog: &dyn ExtendedCatalog = &MemoryCatalog::new("memory", "public");
    assert_eq!(catalog.type_id(), 42);
}
