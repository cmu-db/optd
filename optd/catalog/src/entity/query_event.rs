use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "optd_query_event")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub query_instance_id: String,
    #[sea_orm(primary_key, auto_increment = false)]
    pub sequence: i32,
    pub recorded_at: DateTimeUtc,
    pub encoding_version: i32,
    pub payload: String,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
