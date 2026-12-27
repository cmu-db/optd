use crate::entity::{query_event, query_instance};
use sea_orm_migration::{prelude::*, sea_orm::Schema};

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    fn use_transaction(&self) -> Option<bool> {
        Some(true)
    }

    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Schema::new(manager.get_database_backend())
                    .create_table_from_entity(query_event::Entity)
                    .foreign_key(
                        ForeignKey::create()
                            .name("fk_optd_query_event_instance")
                            .from(query_event::Entity, query_event::Column::QueryInstanceId)
                            .to(
                                query_instance::Entity,
                                query_instance::Column::QueryInstanceId,
                            ),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, _: &SchemaManager) -> Result<(), DbErr> {
        Err(DbErr::Custom(
            "query events downgrade requires restoring a pre-upgrade backup".into(),
        ))
    }
}
