//! Catalog database migrations ported from `origin/spring26`.

use sea_orm_migration::MigrationTrait;

pub use sea_orm_migration::MigratorTrait;

mod advanced_statistics;
mod initial;
mod legacy;
mod query_events;
mod query_history;
mod single_history;
mod statistics;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(initial::Migration),
            Box::new(statistics::Migration),
            Box::new(single_history::Migration),
            Box::new(advanced_statistics::Migration),
            Box::new(query_history::Migration),
            Box::new(query_events::Migration),
        ]
    }
}
