use optd_catalog::{
    Catalog, SnapshotId,
    migration::{Migrator, MigratorTrait},
    query_history::{
        BeginQueryInstance, HistoryError, IncompleteReason, InstanceFilter, JoinShape,
        PhysicalSummary, PlanSummary, PlanningProfile, QueryHistoryStore, QueryInstanceId,
        QueryStatus, QueryTemplate, ReplayBuild, WorkloadBegin, WorkloadEventKind, WorkloadOutcome,
        WorkloadSource,
    },
};
use sea_orm::{ConnectionTrait, Database, DatabaseConnection};
use serde_json::json;

fn snapshot_begin(snapshot_id: SnapshotId) -> WorkloadBegin {
    WorkloadBegin {
        source: WorkloadSource::CatalogSnapshot { snapshot_id },
        profile: PlanningProfile::LogicalV1,
        build: ReplayBuild {
            optd_version: "test".into(),
            datafusion_version: "test".into(),
            artifact_sha256: "ab".repeat(32),
        },
    }
}

fn incomplete() -> WorkloadOutcome {
    WorkloadOutcome::Incomplete {
        reason: IncompleteReason::Timeout,
    }
}

async fn setup() -> DatabaseConnection {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    Migrator::up(&db, None).await.unwrap();
    db
}

#[tokio::test]
async fn additive_upgrade_and_ordered_event_pages_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("history.sqlite").display()
    );
    let db = Database::connect(&url).await.unwrap();
    Migrator::up(&db, Some(5)).await.unwrap();
    let store = QueryHistoryStore::new(db.clone());
    let legacy = store
        .begin(BeginQueryInstance {
            instance_id: QueryInstanceId::new(),
            template: Some(QueryTemplate {
                normalization_version: 1,
                dialect: "postgresql".into(),
                resolution_scope: json!({"catalog_id":0}),
                template: "SELECT * FROM t".into(),
                parameter_shape: json!([]),
            }),
            request: json!({}),
            resolution_context: json!({}),
            optimizer_configuration: json!({}),
            implementation_descriptor: json!({}),
        })
        .await
        .unwrap();
    let template = store
        .get_query(legacy.query_id.unwrap())
        .await
        .unwrap()
        .unwrap();
    let catalog = Catalog::new(db.clone());
    let snapshot = catalog.reader().await.unwrap().snapshot_info().clone();
    Migrator::up(&db, None).await.unwrap();
    let id = QueryInstanceId::new();
    let begin = snapshot_begin(snapshot.snapshot_id);
    let instance = store
        .begin_workload(id, begin.clone(), Some(template.definition.clone()))
        .await
        .unwrap();
    assert_eq!(instance.query_id, legacy.query_id);
    assert_eq!(instance.catalog_snapshot_id, Some(snapshot.snapshot_id));
    let interrupted = QueryInstanceId::new();
    store
        .begin_workload(interrupted, begin.clone(), None)
        .await
        .unwrap();
    store.finish_workload(id, incomplete(), 0).await.unwrap();
    db.close().await.unwrap();

    let db = Database::connect(&url).await.unwrap();
    Migrator::up(&db, None).await.unwrap();
    let store = QueryHistoryStore::new(db.clone());
    let first = store.list_events(id, None, 1).await.unwrap().pop().unwrap();
    let second = store
        .list_events(id, Some(first.sequence), 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!((first.sequence, second.sequence), (0, 1));
    assert_eq!((first.instance_id, second.instance_id), (id, id));
    assert_eq!(first.recorded_at, instance.started_at);
    assert_eq!(first.event, WorkloadEventKind::Begin(begin));
    assert_eq!(
        second.event,
        WorkloadEventKind::Finish {
            outcome: incomplete()
        }
    );
    assert!(
        store
            .list_events(id, Some(second.sequence), 1)
            .await
            .unwrap()
            .is_empty()
    );
    let projection = store.get_instance(id).await.unwrap().unwrap();
    assert_eq!(projection.status, QueryStatus::Cancelled);
    assert_eq!(projection.finished_at, Some(second.recorded_at));
    assert_eq!(
        store
            .list_events(interrupted, None, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .get_instance(interrupted)
            .await
            .unwrap()
            .unwrap()
            .status,
        QueryStatus::Running
    );
    assert_eq!(
        store.get_instance(legacy.instance_id).await.unwrap(),
        Some(legacy.clone())
    );
    assert_eq!(
        store.get_query(template.query_id).await.unwrap(),
        Some(template)
    );
    assert!(
        store
            .list_events(legacy.instance_id, None, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .list_instances(InstanceFilter::default())
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        Catalog::new(db).reader().await.unwrap().snapshot_info(),
        &snapshot
    );
}

#[tokio::test]
async fn join_shape_depth_boundary_keeps_workload_events_readable() {
    fn planned(depth: usize) -> WorkloadOutcome {
        let join_shape = (1..depth).fold(JoinShape::Scan { occurrence: 0 }, |inner, occurrence| {
            JoinShape::Join {
                outer: Box::new(JoinShape::Scan { occurrence }),
                inner: Box::new(inner),
            }
        });
        WorkloadOutcome::Planned {
            plan: PlanSummary {
                join_shape,
                physical: PhysicalSummary::NotRequested,
            },
            passes: vec![],
        }
    }

    let store = QueryHistoryStore::new(setup().await);
    let begin = snapshot_begin(SnapshotId::INITIAL);
    let accepted = QueryInstanceId::new();
    store
        .begin_workload(accepted, begin.clone(), None)
        .await
        .unwrap();
    let outcome = planned(124);
    store
        .finish_workload(accepted, outcome.clone(), 1)
        .await
        .unwrap();
    let events = store.list_events(accepted, None, 2).await.unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].event, WorkloadEventKind::Finish { outcome });
    assert_eq!(
        store.get_instance(accepted).await.unwrap().unwrap().status,
        QueryStatus::Optimized
    );

    let rejected = QueryInstanceId::new();
    let before = store.begin_workload(rejected, begin, None).await.unwrap();
    let events_before = store.list_events(rejected, None, 2).await.unwrap();
    let result = store.finish_workload(rejected, planned(125), 1).await;
    assert!(
        matches!(result, Err(HistoryError::InvalidInput { .. })),
        "over-limit FINISH returned {result:?}"
    );
    assert_eq!(store.get_instance(rejected).await.unwrap(), Some(before));
    assert_eq!(
        store.list_events(rejected, None, 2).await.unwrap(),
        events_before
    );
}

#[tokio::test]
async fn failures_leave_no_partial_projection_or_event() {
    let db = setup().await;
    let store = QueryHistoryStore::new(db.clone());
    let id = QueryInstanceId::new();
    assert!(
        store
            .begin_workload(id, snapshot_begin(SnapshotId::from_raw(123)), None)
            .await
            .is_err()
    );
    assert!(store.get_instance(id).await.unwrap().is_none());
    assert!(store.list_events(id, None, 1).await.unwrap().is_empty());

    let mut begin = snapshot_begin(SnapshotId::INITIAL);
    begin.source = WorkloadSource::PostgresExport {
        version: "v1".into(),
        format_version: 2,
        sha256: "invalid".into(),
    };
    assert!(matches!(
        store.begin_workload(id, begin, None).await,
        Err(HistoryError::InvalidInput { .. })
    ));
    db.execute_unprepared("CREATE TRIGGER reject_events BEFORE INSERT ON optd_query_event BEGIN SELECT RAISE(ABORT, 'rejected'); END").await.unwrap();
    let begin = snapshot_begin(SnapshotId::INITIAL);
    assert!(store.begin_workload(id, begin.clone(), None).await.is_err());
    assert!(store.get_instance(id).await.unwrap().is_none());
    db.execute_unprepared("DROP TRIGGER reject_events")
        .await
        .unwrap();
    store.begin_workload(id, begin.clone(), None).await.unwrap();
    assert!(store.begin_workload(id, begin, None).await.is_err());
    for (after, limit) in [(None, 0), (None, 201), (Some(-1), 1)] {
        assert!(matches!(
            store.list_events(id, after, limit).await,
            Err(HistoryError::InvalidInput { .. })
        ));
    }
    db.execute_unprepared("CREATE TRIGGER reject_events BEFORE INSERT ON optd_query_event BEGIN SELECT RAISE(ABORT, 'rejected'); END").await.unwrap();
    assert!(store.finish_workload(id, incomplete(), 0).await.is_err());
    assert_eq!(
        store.get_instance(id).await.unwrap().unwrap().status,
        QueryStatus::Running
    );
    assert_eq!(store.list_events(id, None, 10).await.unwrap().len(), 1);
    db.execute_unprepared("DROP TRIGGER reject_events")
        .await
        .unwrap();

    let (one, two) = tokio::join!(
        store.finish_workload(id, incomplete(), 0),
        store.finish_workload(id, incomplete(), 0)
    );
    assert_eq!(usize::from(one.is_ok()) + usize::from(two.is_ok()), 1);
    assert_eq!(store.list_events(id, None, 10).await.unwrap().len(), 2);
    assert!(matches!(
        store.finish_workload(id, incomplete(), 0).await,
        Err(HistoryError::LifecycleConflict { .. })
    ));
    assert_eq!(
        store.get_instance(id).await.unwrap().unwrap().status,
        QueryStatus::Cancelled
    );
    db.execute_unprepared("UPDATE optd_query_event SET encoding_version = 20 WHERE sequence = 0")
        .await
        .unwrap();
    assert!(matches!(
        store.list_events(id, None, 1).await,
        Err(HistoryError::InvalidRecord { .. })
    ));
}
