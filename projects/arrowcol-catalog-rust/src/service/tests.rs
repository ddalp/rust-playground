use std::{sync::atomic::Ordering, time::Duration};

use crate::{CatalogCesService, DdlIdentityPolicy, DdlIdentityVerifier};
use arrow_flight::{flight_service_server::FlightServiceServer, sql::client::FlightSqlServiceClient};
use arrowcol_catalog::{CatalogStore, SchemaAlignmentPlan, SchemaValidator};
use arrowcol_catalog_client::{CatalogClient, InternalRequestSigner, RemoteCatalogClient};
use arrowcol_protocol::{ClaimedSchemaFingerprint, fingerprint_schema};
use futures::TryStreamExt;
use rpc::schema_catalog_server::{SchemaCatalog, SchemaCatalogServer};

use super::*;

fn config(root: &Path) -> CatalogConfig {
    CatalogConfig {
        warehouse_root: root.join("warehouse").to_string_lossy().into_owned(),
        state_dir: root.join("catalog"),
        ddl_dir: None,
        retained_events: 4,
        ingestion_layout: false,
        bootstrap_concurrency: 4,
    }
}

#[tokio::test(start_paused = true)]
async fn initialization_progress_is_bounded_and_stops_on_completion_or_failure() {
    struct Writer(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Writer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .map_err(|_| std::io::Error::other("log lock poisoned"))?
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let log = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    let writer = Arc::clone(&log);
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || Writer(Arc::clone(&writer)))
        .finish();
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let text = || String::from_utf8_lossy(&log.lock().unwrap_or_else(std::sync::PoisonError::into_inner)).into_owned();
    let progress = InitializationProgress::new("ddl_seeding", Some(2000));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(9)).await;
    tokio::task::yield_now().await;
    assert!(!text().contains("still in progress"));
    progress.advance(17);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    let output = text();
    assert_eq!(output.matches("still in progress").count(), 1);
    assert!(output.contains("phase=\"ddl_seeding\" completed=17 total=2000"));
    progress.finish();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::task::yield_now().await;
    assert_eq!(text().matches("still in progress").count(), 1);

    let failed = InitializationProgress::new("recovery", Some(100));
    tokio::task::yield_now().await;
    drop(failed);
    tokio::time::advance(Duration::from_secs(20)).await;
    tokio::task::yield_now().await;
    assert_eq!(text().matches("still in progress").count(), 1);
}

#[derive(Clone)]
struct TableResponseGate {
    armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    started: std::sync::Arc<tokio::sync::Notify>,
    release: std::sync::Arc<tokio::sync::Notify>,
    get_table_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    snapshot_armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    snapshot_started: std::sync::Arc<tokio::sync::Notify>,
    snapshot_release: std::sync::Arc<tokio::sync::Semaphore>,
}

impl Default for TableResponseGate {
    fn default() -> Self {
        Self {
            armed: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            started: std::sync::Arc::new(tokio::sync::Notify::new()),
            release: std::sync::Arc::new(tokio::sync::Notify::new()),
            get_table_calls: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            snapshot_armed: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            snapshot_started: std::sync::Arc::new(tokio::sync::Notify::new()),
            snapshot_release: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
        }
    }
}

#[derive(Clone)]
struct GatedSchemaCatalog {
    inner: CatalogService,
    gate: TableResponseGate,
}

#[async_trait::async_trait]
impl SchemaCatalog for GatedSchemaCatalog {
    type WatchStream = super::EventStream;

    async fn prepare_table(
        &self,
        request: Request<rpc::PrepareTableRequest>,
    ) -> Result<Response<rpc::TableSnapshot>, Status> {
        self.inner.prepare_table(request).await
    }

    async fn promote_table(
        &self,
        request: Request<rpc::PromoteTableRequest>,
    ) -> Result<Response<rpc::TableSnapshot>, Status> {
        self.inner.promote_table(request).await
    }

    async fn get_current_event_id(&self, request: Request<rpc::Empty>) -> Result<Response<rpc::EventPosition>, Status> {
        self.inner.get_current_event_id(request).await
    }

    async fn get_events(&self, request: Request<rpc::EventsRequest>) -> Result<Response<rpc::EventsResponse>, Status> {
        self.inner.get_events(request).await
    }

    async fn watch(&self, request: Request<rpc::EventsRequest>) -> Result<Response<Self::WatchStream>, Status> {
        self.inner.watch(request).await
    }

    async fn get_table(&self, request: Request<rpc::TableRequest>) -> Result<Response<rpc::TableSnapshot>, Status> {
        self.gate.get_table_calls.fetch_add(1, Ordering::SeqCst);
        let response = self.inner.get_table(request).await?;
        if self.gate.armed.load(Ordering::SeqCst) {
            self.gate.started.notify_one();
            self.gate.release.notified().await;
        }
        Ok(response)
    }

    async fn get_snapshot(&self, request: Request<rpc::Empty>) -> Result<Response<rpc::CatalogSnapshot>, Status> {
        let response = self.inner.get_snapshot(request).await?;
        if self.gate.snapshot_armed.load(Ordering::SeqCst) {
            self.gate.snapshot_started.notify_one();
            let _permit = self
                .gate
                .snapshot_release
                .acquire()
                .await
                .map_err(|_| Status::unavailable("snapshot gate closed"))?;
        }
        Ok(response)
    }
}

#[tokio::test]
async fn ingestion_catalog_adopts_bootstrap_without_exposing_physical_columns() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut config = config(root.path());
    config.ingestion_layout = true;
    let location = root.path().join("warehouse/telemetry/sqlserver/events");
    std::fs::create_dir_all(&location)?;
    let url = Url::from_directory_path(&location).map_err(|()| anyhow::anyhow!("invalid test path"))?;
    let sql = "CREATE TABLE telemetry.sqlserver.events (id BIGINT NOT NULL, observed TIMESTAMP) USING DELTA";
    let DdlCommand::CreateTable(create) = DdlParser::default().parse(sql)? else {
        bail!("expected CREATE");
    };
    let mut fields = create
        .fields()
        .iter()
        .map(|field| field.to_arrow())
        .collect::<Result<Vec<_>, _>>()?;
    fields.push(arrow_schema::Field::new(INGESTION, arrow_schema::DataType::Utf8, false));
    let physical = Arc::new(arrow_schema::Schema::new(fields));
    let table = DeltaTable::open_url(url, physical, vec![INGESTION.into()])?;
    let version = table.version()?;
    let service = CatalogService::open(config.clone()).await?;
    service.apply_sql(sql).await?;
    assert!(table.version()? > version);
    let identity = name_identity(&["telemetry".into(), "sqlserver".into(), "events".into()])?;
    let history = service.store.schema_history(&identity).await?;
    assert_eq!(history[0].fields().len(), 2);
    assert_eq!(
        table.catalog_snapshot()?.context("head")?.partition_columns,
        [INGESTION]
    );
    let restarted = CatalogService::open(config.clone()).await?;
    restarted.apply_sql(sql).await?;
    assert_eq!(restarted.store.schema_history(&identity).await?[0].fields().len(), 2);
    assert!(
        restarted
            .apply_sql("CREATE TABLE telemetry.sqlserver.events (wrong STRING) USING DELTA")
            .await
            .is_err()
    );
    restarted
        .apply_sql("ALTER TABLE telemetry.sqlserver.events ADD COLUMNS (next_observed TIMESTAMP)")
        .await?;
    let snapshot = table.catalog_snapshot()?.context("head after ALTER")?;
    assert_eq!(snapshot.schema.fields()[3].name(), INGESTION);
    assert_eq!(snapshot.schema.fields()[4].name(), "next_observed");
    let reopened = CatalogService::open(config).await?;
    assert_eq!(
        reopened
            .store
            .schema_history(&identity)
            .await?
            .last()
            .context("head")?
            .fields()
            .len(),
        3
    );
    Ok(())
}

const CREATE: &str = "CREATE TABLE arrowcol.default.events (id BIGINT NOT NULL, day STRING) USING DELTA PARTITIONED BY (day) COMMENT 'catalog test' TBLPROPERTIES ('vendor.setting' = 'original')";

#[tokio::test]
async fn prepared_contract_preserves_logical_schema_with_ingestion_layout() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut config = config(root.path());
    config.ingestion_layout = true;
    let service = CatalogService::open(config.clone()).await?;
    assert!(
        service
            .prepare_table(Request::new(rpc::PrepareTableRequest { ddl: CREATE.into() }))
            .await
            .is_err()
    );
    let candidate = service
        .prepare_table(Request::new(rpc::PrepareTableRequest {
            ddl: "CREATE TABLE telemetry.prod.sdk_events (id BIGINT NOT NULL) USING DELTA".into(),
        }))
        .await?
        .into_inner();
    assert!(!Path::new(&candidate.location).join("_delta_log").exists());
    let mut committed = service
        .promote_table(Request::new(rpc::PromoteTableRequest {
            candidate: Some(candidate.clone()),
        }))
        .await?
        .into_inner();
    committed.position = None;
    assert_eq!(committed, candidate);
    let physical = read_delta(&candidate.location)
        .await?
        .context("committed physical schema")?;
    assert!(physical.schema.field_with_name(INGESTION).is_ok());
    let logical: Vec<CatalogSchemaVersion> = serde_json::from_slice(&candidate.schema_history_json)?;
    assert!(logical[0].arrow_schema()?.field_with_name(INGESTION).is_err());
    let restarted = CatalogService::open(config).await?;
    let mut repeated = restarted
        .promote_table(Request::new(rpc::PromoteTableRequest {
            candidate: Some(candidate.clone()),
        }))
        .await?
        .into_inner();
    repeated.position = None;
    assert_eq!(repeated, candidate);
    Ok(())
}

#[tokio::test]
async fn prepared_contract_is_read_only_and_promotion_preserves_every_byte() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    let candidate = service
        .prepare_table(Request::new(rpc::PrepareTableRequest { ddl: CREATE.into() }))
        .await?
        .into_inner();
    assert!(service.state.lock().await.tables.is_empty());
    assert_eq!(service.state.lock().await.event_id, 0);
    assert!(!Path::new(&candidate.location).join("_delta_log").exists());
    let definitions = arrowcol_catalog::protobuf_option_definitions()?;
    let declared = definitions
        .options
        .iter()
        .find(|option| option.declared_default.is_some())
        .context("native default")?;
    let prepared: Vec<CatalogSchemaVersion> = serde_json::from_slice(&candidate.schema_history_json)?;
    assert_eq!(
        prepared[0].metadata().properties.get(&declared.key),
        declared.declared_default.as_ref()
    );
    assert!(
        prepared[0].canonical_ddl().contains(&declared.key),
        "freeze the effective default explicitly in DDL"
    );
    let mut tampered = candidate.clone();
    tampered.properties.insert("vendor.setting".into(), "tampered".into());
    assert!(
        service
            .promote_table(Request::new(rpc::PromoteTableRequest {
                candidate: Some(tampered)
            }))
            .await
            .is_err()
    );
    let mut wrong_identity = candidate.clone();
    let mut history: serde_json::Value = serde_json::from_slice(&wrong_identity.schema_history_json)?;
    history[0]["table_id"] = serde_json::Value::String(uuid::Uuid::new_v4().to_string());
    wrong_identity.schema_history_json = serde_json::to_vec(&history)?;
    assert!(
        service
            .promote_table(Request::new(rpc::PromoteTableRequest {
                candidate: Some(wrong_identity),
            }))
            .await
            .is_err(),
        "matching schema bytes cannot substitute a different table identity"
    );
    assert!(service.state.lock().await.tables.is_empty());
    let mut registered = service
        .promote_table(Request::new(rpc::PromoteTableRequest {
            candidate: Some(candidate.clone()),
        }))
        .await?
        .into_inner();
    registered.position = None;
    assert_eq!(registered, candidate);
    assert_eq!(service.state.lock().await.event_id, 1);
    service
        .promote_table(Request::new(rpc::PromoteTableRequest {
            candidate: Some(candidate.clone()),
        }))
        .await?;
    assert_eq!(
        service.state.lock().await.event_id,
        1,
        "an exact promotion retry emits no duplicate event"
    );
    let restarted = CatalogService::open(config(root.path())).await?;
    let mut after_restart = restarted
        .promote_table(Request::new(rpc::PromoteTableRequest {
            candidate: Some(candidate.clone()),
        }))
        .await?
        .into_inner();
    after_restart.position = None;
    assert_eq!(after_restart, candidate);
    Ok(())
}

#[tokio::test]
async fn promotion_conflicts_on_policy_even_with_the_same_schema_fingerprint() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    let candidate = service
        .prepare_table(Request::new(rpc::PrepareTableRequest { ddl: CREATE.into() }))
        .await?
        .into_inner();
    let competing = service
        .prepare_table(Request::new(rpc::PrepareTableRequest {
            ddl: CREATE.replace("'original'", "'competing'"),
        }))
        .await?
        .into_inner();
    let first: Vec<CatalogSchemaVersion> = serde_json::from_slice(&candidate.schema_history_json)?;
    let second: Vec<CatalogSchemaVersion> = serde_json::from_slice(&competing.schema_history_json)?;
    assert_eq!(first[0].fingerprint(), second[0].fingerprint());
    assert_ne!(first[0], second[0]);
    service
        .promote_table(Request::new(rpc::PromoteTableRequest {
            candidate: Some(competing.clone()),
        }))
        .await?;
    assert!(
        service
            .promote_table(Request::new(rpc::PromoteTableRequest {
                candidate: Some(candidate)
            }))
            .await
            .is_err()
    );
    let mut actual = service
        .get_table(Request::new(competing.table.clone().context("table")?))
        .await?
        .into_inner();
    actual.position = None;
    assert_eq!(actual, competing);
    Ok(())
}

#[tokio::test]
async fn promotion_reconciles_a_commit_before_publication_failure() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    let candidate = service
        .prepare_table(Request::new(rpc::PrepareTableRequest { ddl: CREATE.into() }))
        .await?
        .into_inner();
    service.fail_after_commit.store(true, Ordering::SeqCst);
    assert!(
        service
            .promote_table(Request::new(rpc::PromoteTableRequest {
                candidate: Some(candidate.clone())
            }))
            .await
            .is_err()
    );
    assert_eq!(service.state.lock().await.event_id, 0);
    let mut actual = service
        .promote_table(Request::new(rpc::PromoteTableRequest {
            candidate: Some(candidate.clone()),
        }))
        .await?
        .into_inner();
    actual.position = None;
    assert_eq!(actual, candidate);
    assert_eq!(service.state.lock().await.event_id, 1);
    Ok(())
}

#[tokio::test]
async fn committed_delta_restart_and_concurrent_evolution() -> Result<()> {
    const CHILD: &str = "ARROWCOL_CATALOG_PUBLICATION_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "service::tests::committed_delta_restart_and_concurrent_evolution",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("ARROWCOL_PARTITION_GRANULARITY", "minute")
            .output()?;
        anyhow::ensure!(
            output.status.success(),
            "catalog CREATE-to-publication subprocess failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    service.apply_sql(CREATE).await?;
    let identity = name_identity(&["arrowcol".into(), "default".into(), "events".into()])?;
    let old = service.store.schema_history(&identity).await?[0].clone();
    let (first, second, props) = tokio::join!(
        service.apply_sql("ALTER TABLE arrowcol.default.events ADD COLUMNS (a STRING)"),
        service.apply_sql("ALTER TABLE arrowcol.default.events ADD COLUMNS (b INT)"),
        service.apply_sql("ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('vendor.setting'='changed')"),
    );
    first?;
    second?;
    props?;
    let restarted = CatalogService::open(config(root.path())).await?;
    let history = restarted.store.schema_history(&identity).await?;
    let head = history.last().context("missing head")?;
    assert_eq!(head.fields().len(), 4);
    assert_eq!(head.metadata().properties["vendor.setting"], "changed");
    assert_eq!(head.metadata().partition_columns, ["day"]);
    assert_eq!(head.metadata().comment.as_deref(), Some("catalog test"));
    assert_eq!(history[0].fields(), old.fields());
    assert_eq!(
        history[0].metadata().properties["vendor.setting"],
        "original",
        "property updates must not rewrite historical descriptor versions"
    );
    let old_arrow = old.arrow_schema()?;
    let validated = SchemaValidator::new(Arc::clone(&restarted.store) as Arc<dyn CatalogStore>)
        .validate(
            &identity,
            ClaimedSchemaFingerprint::new(fingerprint_schema(&old_arrow)),
            &old_arrow,
        )
        .await?;
    assert!(matches!(
        validated.alignment(),
        SchemaAlignmentPlan::NullableAppend { .. }
    ));
    restarted
        .apply_sql("CREATE TABLE arrowcol.default.plain (id BIGINT NOT NULL) USING DELTA")
        .await?;
    let plain = name_identity(&["arrowcol".into(), "default".into(), "plain".into()])?;
    let location = restarted.state.lock().await.tables[&plain].location.clone();
    let path = PathBuf::from(location);
    let batch = arrow_array::RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )])),
        vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3]))],
    )?;
    let table = DeltaTable::open(path)?;
    for _ in 0..2 {
        let mut files = table.new_partitioned_publication_files(batch.clone(), "catalog-plain".into(), 0, 1)?;
        assert_eq!(files.len(), 1);
        let (mut writer, batch) = files.pop().context("publication file")?;
        writer.write(&batch).await?;
        let committed = writer.finish().await?;
        assert_eq!(
            committed.version, 1,
            "CREATE and replay must not add implicit partitions or duplicate rows"
        );
        assert_eq!(committed.file.rows, 3);
    }
    assert!(
        restarted
            .store
            .current_schema(&plain)
            .await?
            .context("plain schema")?
            .metadata()
            .partition_columns
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn parallel_seed_bootstrap_publishes_in_file_order_and_restarts_by_adoption() -> Result<()> {
    let seeds = [
        ("01.sql", "CREATE TABLE arrowcol.default.a (id BIGINT) USING DELTA"),
        ("02.sql", "CREATE TABLE arrowcol.default.b (id BIGINT) USING DELTA"),
        ("03.sql", "CREATE TABLE arrowcol.default.a (id BIGINT) USING DELTA"),
        ("04.sql", "ALTER TABLE arrowcol.default.b ADD COLUMNS (note STRING)"),
        ("05.sql", "CREATE TABLE arrowcol.default.c (id BIGINT) USING DELTA"),
        ("06.sql", "CREATE TABLE arrowcol.default.d (id BIGINT) USING DELTA"),
    ];
    let open = |root: &Path, concurrency| {
        let dir = root.join("seeds");
        std::fs::create_dir_all(&dir)?;
        for (name, sql) in seeds {
            std::fs::write(dir.join(name), sql)?;
        }
        let mut cfg = config(root);
        cfg.ddl_dir = Some(dir);
        cfg.retained_events = 16;
        cfg.bootstrap_concurrency = concurrency;
        Ok::<_, anyhow::Error>(CatalogService::open(cfg))
    };
    let events = |service: &CatalogService| {
        let service = service.clone();
        async move {
            let state = service.state.lock().await;
            state
                .events
                .iter()
                .map(|event| {
                    let position = event.position.as_ref().map(|position| position.event_id);
                    let table = event.table.as_ref().map(|table| table.table.clone());
                    (position, event.event_type, table, event.schema_version)
                })
                .collect::<Vec<_>>()
        }
    };
    let serial_root = tempfile::tempdir()?;
    let serial = events(&open(serial_root.path(), 1)?.await?).await;
    let root = tempfile::tempdir()?;
    let parallel = events(&open(root.path(), 8)?.await?).await;
    assert_eq!(parallel, serial);
    let names = parallel
        .iter()
        .map(|event| (event.0, event.2.as_deref()))
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            (Some(1), Some("a")),
            (Some(2), Some("b")),
            (Some(3), Some("b")),
            (Some(4), Some("c")),
            (Some(5), Some("d"))
        ]
    );
    let restarted = open(root.path(), 8)?.await?;
    assert_eq!(restarted.state.lock().await.event_id, 0);
    let snapshot = restarted.get_snapshot(Request::new(rpc::Empty {})).await?.into_inner();
    assert_eq!(snapshot.tables.len(), 4);
    let b = name_identity(&["arrowcol".into(), "default".into(), "b".into()])?;
    assert_eq!(
        restarted
            .store
            .current_schema(&b)
            .await?
            .context("b schema")?
            .fields()
            .len(),
        2
    );
    let mut invalid = config(root.path());
    invalid.bootstrap_concurrency = 0;
    assert!(CatalogService::open(invalid).await.is_err());
    Ok(())
}

#[tokio::test]
async fn commit_publication_crash_and_old_seed_do_not_rollback_delta() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    service.apply_sql(CREATE).await?;
    service.fail_after_commit.store(true, Ordering::SeqCst);
    assert!(
        service
            .apply_sql("ALTER TABLE arrowcol.default.events ADD COLUMNS (after_crash STRING)")
            .await
            .is_err()
    );
    assert_eq!(
        service.state.lock().await.event_id,
        1,
        "failed publication must emit no event"
    );
    let seeds = root.path().join("seeds");
    std::fs::create_dir_all(&seeds)?;
    std::fs::write(seeds.join("events.sql"), CREATE)?;
    let mut cfg = config(root.path());
    cfg.ddl_dir = Some(seeds);
    let restarted = CatalogService::open(cfg).await?;
    let snapshot = restarted.get_snapshot(Request::new(rpc::Empty {})).await?.into_inner();
    let table = arrowcol_catalog_client::decode_table(snapshot.tables[0].clone())?;
    assert_eq!(table.versions.last().context("head")?.fields().len(), 3);
    assert_eq!(snapshot.position.as_ref().context("position")?.event_id, 0);
    let old_position = service
        .get_current_event_id(Request::new(rpc::Empty {}))
        .await?
        .into_inner();
    assert_eq!(
        restarted
            .get_events(Request::new(rpc::EventsRequest {
                from: Some(old_position)
            }))
            .await
            .err()
            .context("expected epoch error")?
            .code(),
        tonic::Code::OutOfRange
    );
    Ok(())
}

#[tokio::test]
async fn flight_sql_ddl_requires_signed_identity_before_mutating_catalog() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    let fixture = include_str!("../../../loadtest/schemas/sqlserver.sql");
    let ddl = fixture
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    let ddl = ddl
        .split(";")
        .next()
        .context("first schema statement")?
        .trim()
        .to_owned();
    let verifier = DdlIdentityVerifier::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server_service = service.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(
                server_service.flight_service_with_ddl_identity(DdlIdentityPolicy::require_signed(verifier)),
            ))
            .serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)?.connect().await?;
    let mut flight = arrow_flight::flight_service_client::FlightServiceClient::new(channel);
    let command = CommandStatementUpdate {
        query: ddl.clone(),
        transaction_id: None,
    };
    let error = flight
        .do_put(futures::stream::iter([arrow_flight::FlightData {
            flight_descriptor: Some(FlightDescriptor {
                r#type: arrow_flight::flight_descriptor::DescriptorType::Cmd as i32,
                cmd: command.as_any().encode_to_vec().into(),
                path: Vec::new(),
            }),
            ..arrow_flight::FlightData::default()
        }]))
        .await
        .err()
        .context("unsigned DDL must be rejected")?;
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    let identity = name_identity(&[
        "telemetry".into(),
        "sqlserver".into(),
        "sqlserver_active_sessions".into(),
    ])?;
    assert!(service.store.current_schema(&identity).await?.is_none());
    let signer = InternalRequestSigner::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?;
    let command = CommandStatementUpdate {
        query: ddl.clone(),
        transaction_id: None,
    };
    let payload = command.as_any().encode_to_vec();
    let mut tampered = tonic::Request::new(futures::stream::iter([arrow_flight::FlightData {
        flight_descriptor: Some(FlightDescriptor {
            r#type: arrow_flight::flight_descriptor::DescriptorType::Cmd as i32,
            cmd: CommandStatementUpdate {
                query: "DROP TABLE telemetry.sqlserver.sqlserver_active_sessions".to_owned(),
                transaction_id: None,
            }
            .as_any()
            .encode_to_vec()
            .into(),
            path: Vec::new(),
        }),
        ..arrow_flight::FlightData::default()
    }]));
    signer.sign_payload(&mut tampered, "/arrow.flight.protocol.FlightService/DoPut", &payload)?;
    let error = flight
        .do_put(tampered)
        .await
        .err()
        .context("tampered DDL payload must be rejected")?;
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    assert!(service.store.current_schema(&identity).await?.is_none());

    let mut rejected_request = tonic::Request::new(futures::stream::iter([arrow_flight::FlightData {
        flight_descriptor: Some(FlightDescriptor {
            r#type: arrow_flight::flight_descriptor::DescriptorType::Cmd as i32,
            cmd: payload.clone().into(),
            path: Vec::new(),
        }),
        ..arrow_flight::FlightData::default()
    }]));
    let wrong_signer =
        InternalRequestSigner::from_secret(b"not-the-catalog-integration-key-at-least-32-bytes".to_vec())?;
    wrong_signer.sign_payload(
        &mut rejected_request,
        "/arrow.flight.protocol.FlightService/DoPut",
        &payload,
    )?;
    let error = flight
        .do_put(rejected_request)
        .await
        .err()
        .context("wrongly signed DDL must be rejected")?;
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    assert!(service.store.current_schema(&identity).await?.is_none());

    let mut request = tonic::Request::new(futures::stream::iter([arrow_flight::FlightData {
        flight_descriptor: Some(FlightDescriptor {
            r#type: arrow_flight::flight_descriptor::DescriptorType::Cmd as i32,
            cmd: payload.clone().into(),
            path: Vec::new(),
        }),
        ..arrow_flight::FlightData::default()
    }]));
    signer.sign_payload(&mut request, "/arrow.flight.protocol.FlightService/DoPut", &payload)?;
    let response = flight.do_put(request).await?;
    assert_eq!(
        arrowcol_flight::decode_ddl_completion_metadata(response.metadata())?.table(),
        "sqlserver_active_sessions"
    );
    let mut results = response.into_inner();
    assert!(results.message().await?.is_some());
    assert!(service.store.current_schema(&identity).await?.is_some());
    let _ = shutdown.send(());
    server.await??;
    Ok(())
}

#[tokio::test]
async fn candidate_rpcs_require_signed_identity_before_preparing_or_promoting() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    let ces = CatalogCesService::new(
        service.clone(),
        DdlIdentityPolicy::require_signed(DdlIdentityVerifier::from_secret(
            b"catalog-integration-key-at-least-32-bytes".to_vec(),
        )?),
    );
    let signer = InternalRequestSigner::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?;
    let properties = (0..20)
        .map(|index| format!("'vendor.key{index}'='value{index}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let prepare = rpc::PrepareTableRequest {
        ddl: format!(
            "CREATE TABLE telemetry.prod.signed (event_id BIGINT NOT NULL) USING DELTA TBLPROPERTIES ({properties})"
        ),
    };
    let error = ces
        .prepare_table(Request::new(prepare.clone()))
        .await
        .err()
        .context("anonymous prepare")?;
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    let mut request = Request::new(prepare);
    signer.sign_message(&mut request, "/arrowcol.catalog.v1.SchemaCatalog/PrepareTable")?;
    let candidate = ces.prepare_table(request).await?.into_inner();
    let promote = rpc::PromoteTableRequest {
        candidate: Some(candidate),
    };
    let error = ces
        .promote_table(Request::new(promote.clone()))
        .await
        .err()
        .context("anonymous promote")?;
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    assert!(service.state.lock().await.tables.is_empty());
    let mut request = Request::new(promote);
    signer.sign_message(&mut request, "/arrowcol.catalog.v1.SchemaCatalog/PromoteTable")?;
    let (metadata, extensions, message) = request.into_parts();
    let wire = message.encode_to_vec();
    let decoded = rpc::PromoteTableRequest::decode(wire.as_slice())?;
    assert_eq!(
        wire,
        decoded.encode_to_vec(),
        "signed candidate map encoding survives transport"
    );
    let mut tampered = decoded.clone();
    tampered
        .candidate
        .as_mut()
        .context("candidate")?
        .properties
        .insert("vendor.key0".into(), "changed".into());
    let error = ces
        .promote_table(Request::from_parts(metadata.clone(), extensions.clone(), tampered))
        .await
        .err()
        .context("modified signed candidate")?;
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    ces.promote_table(Request::from_parts(metadata, extensions, decoded))
        .await?;
    assert_eq!(service.state.lock().await.tables.len(), 1);
    Ok(())
}

#[tokio::test]
async fn catalog_ces_rejects_anonymous_reads_and_replayed_signed_reads() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    let verifier = DdlIdentityVerifier::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?;
    let ces = CatalogCesService::new(service, DdlIdentityPolicy::require_signed(verifier));

    let anonymous = SchemaCatalog::get_snapshot(&ces, tonic::Request::new(rpc::Empty {}))
        .await
        .err()
        .context("anonymous catalog read must be rejected")?;
    assert_eq!(anonymous.code(), tonic::Code::Unauthenticated);

    let signer = InternalRequestSigner::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?;
    let mut request = tonic::Request::new(rpc::Empty {});
    signer.sign_message(&mut request, "/arrowcol.catalog.v1.SchemaCatalog/GetSnapshot")?;
    let replay = request.metadata().clone();
    SchemaCatalog::get_snapshot(&ces, request).await?;
    let mut replayed = tonic::Request::new(rpc::Empty {});
    *replayed.metadata_mut() = replay;
    let error = SchemaCatalog::get_snapshot(&ces, replayed)
        .await
        .err()
        .context("replayed catalog read must be rejected")?;
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    Ok(())
}

#[tokio::test]
async fn catalog_flight_rejects_anonymous_metadata_reads() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    let verifier = DdlIdentityVerifier::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?;
    let flight = service.flight_service_with_ddl_identity(DdlIdentityPolicy::require_signed(verifier));
    let error = arrow_flight::flight_service_server::FlightService::get_flight_info(
        &flight,
        tonic::Request::new(FlightDescriptor::default()),
    )
    .await
    .err()
    .context("anonymous Flight metadata read must be rejected")?;
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    Ok(())
}

/// Scenario: Quiver WAL recovery is blocked while initial catalog reconciliation uses the same runtime.
/// Guarantees: The signed GetSnapshot finishes without releasing recovery or exposing an ingest-ready engine.
#[tokio::test(flavor = "current_thread")]
async fn initial_snapshot_progresses_while_quiver_recovery_is_blocked() -> Result<()> {
    use otel_arrow_dfe_quiver::{
        QuiverConfig, QuiverEngine,
        record_bundle::{BundleDescriptor, PayloadRef, RecordBundle, SlotDescriptor, SlotId},
    };

    struct Bundle {
        descriptor: BundleDescriptor,
        batch: arrow_array::RecordBatch,
    }
    impl RecordBundle for Bundle {
        fn descriptor(&self) -> &BundleDescriptor {
            &self.descriptor
        }
        fn ingestion_time(&self) -> std::time::SystemTime {
            std::time::SystemTime::now()
        }
        fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
            (slot == SlotId::new(0)).then_some(PayloadRef {
                schema_fingerprint: [0; 32],
                batch: &self.batch,
            })
        }
    }
    struct Release(std::sync::mpsc::Sender<()>);
    impl Drop for Release {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    let root = tempfile::tempdir()?;
    let quiver_config = QuiverConfig::default().with_data_dir(root.path().join("quiver"));
    let initial = QuiverEngine::builder(quiver_config.clone()).build().await?;
    initial
        .ingest(&Bundle {
            descriptor: BundleDescriptor::new(vec![SlotDescriptor::new(SlotId::new(0), "Logs")]),
            batch: arrow_array::RecordBatch::try_from_iter([(
                "value",
                Arc::new(arrow_array::Int64Array::from(vec![42])) as arrow_array::ArrayRef,
            )])?,
        })
        .await?;
    initial.sync_wal().await?;
    drop(initial); // Leave an unfinalized WAL bundle for real replay.

    let service = CatalogService::open(config(&root.path().join("catalog-fixture"))).await?;
    service
        .apply_sql("CREATE TABLE arrowcol.default.recovery_probe (value BIGINT) USING DELTA")
        .await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(crate::schema_catalog_server(service.clone()))
            .serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            }),
    );
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release = Release(release_tx);
    let gate = std::sync::Mutex::new(Some((started_tx, release_rx)));
    let recovering = tokio::spawn(
        QuiverEngine::builder(quiver_config)
            .with_wal_item_counter(Arc::new(move |_| {
                if let Some((started, released)) = gate.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()
                {
                    let _ = started.send(());
                    released
                        .recv_timeout(Duration::from_secs(60))
                        .unwrap_or_else(|error| panic!("release WAL recovery: {error}"));
                }
                Some(1)
            }))
            .build(),
    );
    let result: Result<()> = async {
        tokio::time::timeout(Duration::from_secs(30), started_rx).await??;
        anyhow::ensure!(!recovering.is_finished(), "recovery must await the gate");
        let client = tokio::time::timeout(
            Duration::from_secs(30),
            RemoteCatalogClient::connect_with_signer(
                &endpoint,
                Duration::from_secs(30),
                InternalRequestSigner::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?,
            ),
        )
        .await??;
        let identity = name_identity(&["arrowcol".into(), "default".into(), "recovery_probe".into()])?;
        anyhow::ensure!(client.table(&identity).await?.versions.len() == 1);
        anyhow::ensure!(
            client.metrics().misses == 0,
            "table must come from the initial snapshot"
        );
        anyhow::ensure!(!recovering.is_finished(), "snapshot must complete before recovery");
        Ok(())
    }
    .await;
    drop(release);
    let recovered = tokio::time::timeout(Duration::from_secs(30), recovering).await???;
    recovered.shutdown().await?;
    drop(recovered);
    service.shutdown_watch_streams();
    let _ = shutdown.send(());
    server.await??;
    result
}

/// Scenario: A full catalog snapshot outgrows tonic's 4 MiB default response limit, as a few hundred DMV tables do.
/// Guarantees: The catalog encodes it and a remote client connects and serves every table from that snapshot.
#[tokio::test]
async fn remote_client_loads_a_snapshot_larger_than_four_mebibytes() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    let columns = (0..400)
        .map(|index| format!("metric_value_with_a_descriptive_name_{index:04} DOUBLE"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut tables = 0;
    while service
        .get_snapshot(Request::new(rpc::Empty {}))
        .await?
        .into_inner()
        .encoded_len()
        <= 5 * 1024 * 1024
    {
        anyhow::ensure!(tables < 200, "snapshot did not outgrow 5 MiB");
        service
            .apply_sql(&format!(
                "CREATE TABLE arrowcol.default.wide_{tables:03} ({columns}) USING DELTA"
            ))
            .await?;
        tables += 1;
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(crate::schema_catalog_server(service.clone()))
            .serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            }),
    );
    let client = RemoteCatalogClient::connect_with_signer(
        &endpoint,
        Duration::from_secs(30),
        InternalRequestSigner::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?,
    )
    .await?;
    for index in 0..tables {
        let identity = name_identity(&["arrowcol".into(), "default".into(), format!("wide_{index:03}")])?;
        assert_eq!(client.table(&identity).await?.versions.len(), 1);
    }
    assert_eq!(client.metrics().misses, 0, "every table must come from the snapshot");
    shutdown
        .send(())
        .map_err(|()| anyhow::anyhow!("server already stopped"))?;
    server.await??;
    Ok(())
}

#[tokio::test]
async fn flight_sql_and_warm_cache_count_actual_catalog_calls() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server_service = service.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(
                server_service.flight_service_with_ddl_identity(DdlIdentityPolicy::dev_only_allow_unsigned()),
            ))
            .add_service(SchemaCatalogServer::new(server_service))
            .serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });
    let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())?
        .connect()
        .await?;
    let mut flight = arrow_flight::flight_service_client::FlightServiceClient::new(channel.clone());
    for disposition in ["created", "already_applied"] {
        let command = CommandStatementUpdate {
            query: CREATE.to_owned(),
            transaction_id: None,
        };
        let response = flight
            .do_put(futures::stream::iter([FlightData {
                flight_descriptor: Some(FlightDescriptor {
                    r#type: arrow_flight::flight_descriptor::DescriptorType::Cmd as i32,
                    cmd: command.as_any().encode_to_vec().into(),
                    path: Vec::new(),
                }),
                ..FlightData::default()
            }]))
            .await?;
        let completion = arrowcol_flight::decode_ddl_completion_metadata(response.metadata())?;
        assert_eq!(completion.catalog(), "arrowcol");
        assert_eq!(completion.schema(), "default");
        assert_eq!(completion.table(), "events");
        assert_eq!(completion.schema_version().get(), 1);
        assert_eq!(completion.disposition(), disposition);
        let identity = name_identity(&["arrowcol".into(), "default".into(), "events".into()])?;
        assert_eq!(
            completion.schema_fingerprint(),
            service
                .store
                .current_schema(&identity)
                .await?
                .context("committed schema")?
                .fingerprint()
        );
        let mut results = response.into_inner();
        let result = results.message().await?.context("DDL result")?;
        assert_eq!(
            arrow_flight::sql::DoPutUpdateResult::decode(result.app_metadata)?.record_count,
            0
        );
        assert!(results.message().await?.is_none());
    }
    let mut sql = FlightSqlServiceClient::new(channel);
    assert_eq!(sql.execute_update(CREATE.to_owned(), None).await?, 0);
    let prepared = sql.execute("SHOW TABLES IN arrowcol.default".to_owned(), None).await?;
    let ticket = prepared.endpoint[0].ticket.clone().context("query ticket")?;
    let batches = sql.do_get(ticket).await?.try_collect::<Vec<_>>().await?;
    assert_eq!(batches.iter().map(arrow_array::RecordBatch::num_rows).sum::<usize>(), 1);
    assert!(
        sql.execute_update(CREATE.to_owned(), Some(vec![1].into()))
            .await
            .is_err()
    );
    let client = RemoteCatalogClient::connect_with_signer(
        &endpoint,
        Duration::from_millis(250),
        InternalRequestSigner::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?,
    )
    .await?;
    let identity = name_identity(&["arrowcol".into(), "default".into(), "events".into()])?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let baseline = client.metrics().catalog_calls;
    let original = client.table(&identity).await?;
    let schema = original.versions[0].arrow_schema()?;
    let validator = SchemaValidator::new(Arc::clone(&client) as Arc<dyn CatalogStore>);
    for _ in 0..100 {
        validator
            .validate(
                &identity,
                ClaimedSchemaFingerprint::new(fingerprint_schema(&schema)),
                &schema,
            )
            .await?;
    }
    assert_eq!(
        client.metrics().catalog_calls,
        baseline,
        "100 warm streams must perform zero catalog RPCs"
    );
    sql.execute_update(
        "ALTER TABLE arrowcol.default.events ADD COLUMNS (new_value STRING)".to_owned(),
        None,
    )
    .await?;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if client.metrics().invalidations > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let evolved = client.table(&identity).await?;
    assert_eq!(evolved.versions.last().context("head")?.fields().len(), 3);
    let validated = validator
        .validate(
            &identity,
            ClaimedSchemaFingerprint::new(fingerprint_schema(&schema)),
            &schema,
        )
        .await?;
    assert!(matches!(
        validated.alignment(),
        SchemaAlignmentPlan::NullableAppend { .. }
    ));
    let wrong = arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
        arrow_schema::Field::new("day", arrow_schema::DataType::Utf8, true),
    ]);
    assert!(
        validator
            .validate(
                &identity,
                ClaimedSchemaFingerprint::new(fingerprint_schema(&wrong)),
                &wrong
            )
            .await
            .is_err()
    );
    shutdown
        .send(())
        .map_err(|()| anyhow::anyhow!("server already stopped"))?;
    server.abort();
    let _ = server.await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        validator
            .validate(
                &identity,
                ClaimedSchemaFingerprint::new(fingerprint_schema(&schema)),
                &schema
            )
            .await
            .is_err(),
        "catalog outage must not silently accept an expired cached schema"
    );
    let restarted = CatalogService::open(config(root.path())).await?;
    restarted
        .apply_sql("ALTER TABLE arrowcol.default.events ADD COLUMNS (while_disconnected STRING)")
        .await?;
    let listener = tokio::net::TcpListener::bind(
        url::Url::parse(&endpoint)?
            .socket_addrs(|| None)?
            .first()
            .context("endpoint address")?,
    )
    .await?;
    let server_service = restarted.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(
                server_service.flight_service_with_ddl_identity(DdlIdentityPolicy::dev_only_allow_unsigned()),
            ))
            .add_service(SchemaCatalogServer::new(server_service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
    });
    let outcome = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(table) = client.table(&identity).await
                && table.position.epoch != evolved.position.epoch
                && table.versions.last().is_some_and(|version| version.fields().len() == 4)
            {
                break table;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    server.abort();
    let _ = server.await;
    let recovered = outcome.context("same client did not reconcile missed ALTER after catalog restart")?;
    assert!(
        client.metrics().catalog_calls > baseline,
        "reconnect must start real reconciliation RPCs"
    );
    assert_ne!(
        recovered.position.epoch, evolved.position.epoch,
        "restart must replace epoch"
    );
    Ok(())
}

#[tokio::test]
async fn unrelated_table_invalidations_during_table_fetch_do_not_exhaust_retries() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    service.apply_sql(CREATE).await?;
    let gate = TableResponseGate::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn({
        let service = service.clone();
        let gate = gate.clone();
        async move {
            tonic::transport::Server::builder()
                .add_service(SchemaCatalogServer::new(GatedSchemaCatalog { inner: service, gate }))
                .serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        }
    });
    let client = RemoteCatalogClient::connect_with_signer(
        &endpoint,
        Duration::from_secs(30),
        InternalRequestSigner::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?,
    )
    .await?;
    let identity = name_identity(&["arrowcol".into(), "default".into(), "events".into()])?;
    let unrelated = name_identity(&["arrowcol".into(), "default".into(), "unrelated".into()])?;
    client.invalidate(&identity).await;
    let calls_before = gate.get_table_calls.load(Ordering::SeqCst);
    gate.armed.store(true, Ordering::SeqCst);

    let race_client = Arc::clone(&client);
    let requested = identity.clone();
    let mut fetch = tokio::spawn(async move { race_client.table(&requested).await });
    tokio::time::timeout(Duration::from_secs(5), gate.started.notified())
        .await
        .context("catalog GetTable response was not held")?;
    let mut fetched = None;
    for _ in 0..3 {
        client.invalidate(&unrelated).await;
        gate.release.notify_one();

        let next = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = &mut fetch => Some(result),
                _ = gate.started.notified() => None,
            }
        })
        .await
        .context("table fetch did not continue after a released response")?;
        if let Some(result) = next {
            fetched = Some(result.context("table fetch task panicked")??);
            break;
        }
    }
    let fetched = match fetched {
        Some(table) => table,
        None => tokio::time::timeout(Duration::from_secs(5), &mut fetch)
            .await
            .context("table fetch exceeded its retry budget")?
            .context("table fetch task panicked")??,
    };
    gate.armed.store(false, Ordering::SeqCst);
    assert_eq!(fetched.versions.last().context("table head")?.fields().len(), 2);
    assert_eq!(
        gate.get_table_calls.load(Ordering::SeqCst),
        calls_before + 1,
        "unrelated table invalidations must not trigger table fetch retries"
    );
    shutdown
        .send(())
        .map_err(|()| anyhow::anyhow!("server already stopped"))?;
    server.abort();
    let _ = server.await;
    Ok(())
}

#[tokio::test]
async fn reserved_properties_failed_ddl_and_retained_gap() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    service.apply_sql(CREATE).await?;
    let from = service
        .get_current_event_id(Request::new(rpc::Empty {}))
        .await?
        .into_inner();
    for sql in [
        "ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('catalog.schemaHistory'='forged')",
        "ALTER TABLE arrowcol.default.events UNSET TBLPROPERTIES ('catalog.dropped')",
        "ALTER TABLE arrowcol.default.events ADD COLUMNS (required BIGINT NOT NULL)",
        "ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('arrowcol.unknown'='oops')",
        "ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('delta.columnMapping.mode'='name')",
        "ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')",
        "ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('delta.enableRowTracking'='true')",
        "ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('delta.appendOnly'='not-a-boolean')",
    ] {
        assert!(service.apply_sql(sql).await.is_err(), "invalid DDL was accepted: {sql}");
        assert_eq!(service.state.lock().await.event_id, from.event_id);
    }
    for index in 0..6 {
        service
            .apply_sql(&format!(
                "ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('vendor.setting'='{index}')"
            ))
            .await?;
    }
    let event_id = service.state.lock().await.event_id;
    service
        .apply_sql("ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('vendor.setting'='5')")
        .await?;
    assert_eq!(
        service.state.lock().await.event_id,
        event_id,
        "identical properties are a no-op"
    );
    let (tables, position) = service
        .query("SHOW TABLES IN arrowcol.default LIKE 'ev*'", None)
        .await?;
    assert_eq!(tables.num_rows(), 1);
    let (properties, _) = service
        .query("SHOW TBLPROPERTIES arrowcol.default.events", None)
        .await?;
    assert_eq!(properties.num_rows(), 1);
    let (description, _) = service.query("DESCRIBE TABLE arrowcol.default.events", None).await?;
    assert_eq!(description.num_rows(), 2);
    service
        .apply_sql("ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('vendor.setting'='latest')")
        .await?;
    assert!(
        service.query("SHOW TABLES", Some(position)).await.is_err(),
        "prepared query schema must not race catalog changes"
    );
    assert_eq!(
        service
            .get_events(Request::new(rpc::EventsRequest { from: Some(from) }))
            .await
            .err()
            .context("expected retained-gap error")?
            .code(),
        tonic::Code::OutOfRange
    );
    Ok(())
}

#[tokio::test]
async fn snapshot_watch_replays_racing_ddl_and_drop_retry_retains_delta() -> Result<()> {
    let root = tempfile::tempdir()?;
    let service = CatalogService::open(config(root.path())).await?;
    service.apply_sql(CREATE).await?;
    assert!(
        service
            .apply_sql(&CREATE.replace("catalog test", "different comment"))
            .await
            .is_err()
    );
    let from = service
        .get_snapshot(Request::new(rpc::Empty {}))
        .await?
        .into_inner()
        .position
        .context("snapshot watermark")?;
    service
        .apply_sql("ALTER TABLE arrowcol.default.events ADD COLUMNS (racing STRING)")
        .await?;
    let mut stream = service
        .watch(Request::new(rpc::EventsRequest {
            from: Some(from.clone()),
        }))
        .await?
        .into_inner();
    let replay = stream.next().await.context("replayed event")??;
    assert_eq!(replay.position.context("position")?.event_id, from.event_id + 1);
    service
        .apply_sql("ALTER TABLE arrowcol.default.events SET TBLPROPERTIES ('vendor.setting'='subscribed')")
        .await?;
    let live = stream.next().await.context("subscribed event")??;
    assert_eq!(live.position.context("position")?.event_id, from.event_id + 2);
    let identity = name_identity(&["arrowcol".into(), "default".into(), "events".into()])?;
    let before = service.state.lock().await.event_id;
    service.fail_after_commit.store(true, Ordering::SeqCst);
    assert!(service.apply_sql("DROP TABLE arrowcol.default.events").await.is_err());
    assert_eq!(
        service.state.lock().await.event_id,
        before,
        "failed publication cannot publish a DROP event"
    );
    service.apply_sql("DROP TABLE arrowcol.default.events").await?;
    assert_eq!(
        service.state.lock().await.event_id,
        before + 1,
        "unknown-success DROP retry publishes once"
    );
    assert!(service.store.current_schema(&identity).await?.is_none());
    assert!(service.store.schema_history(&identity).await?.is_empty());
    let restarted = CatalogService::open(config(root.path())).await?;
    assert!(
        restarted
            .get_snapshot(Request::new(rpc::Empty {}))
            .await?
            .into_inner()
            .tables
            .is_empty()
    );
    let delta = read_delta(&service.default_location(&identity))
        .await?
        .context("retained Delta table")?;
    assert_eq!(delta.properties.get(DROPPED_KEY).map(String::as_str), Some("true"));
    Ok(())
}

#[tokio::test]
async fn repeated_new_epoch_table_responses_do_not_invalidate_reconciliation() -> Result<()> {
    let root = tempfile::tempdir()?;
    let config = config(root.path());
    let service = CatalogService::open(config.clone()).await?;
    service.apply_sql(CREATE).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let old_service = service.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(SchemaCatalogServer::new(old_service))
            .serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });
    let client = RemoteCatalogClient::connect_with_signer(
        &endpoint,
        Duration::from_secs(5),
        InternalRequestSigner::from_secret(b"catalog-integration-key-at-least-32-bytes".to_vec())?,
    )
    .await?;
    let identity = name_identity(&["arrowcol".into(), "default".into(), "events".into()])?;
    let original = client.table(&identity).await?;
    shutdown
        .send(())
        .map_err(|()| anyhow::anyhow!("server already stopped"))?;
    server.abort();
    let _ = server.await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let restarted = CatalogService::open(config).await?;
    restarted
        .apply_sql("ALTER TABLE arrowcol.default.events ADD COLUMNS (while_disconnected STRING)")
        .await?;
    let gate = TableResponseGate::default();
    gate.snapshot_armed.store(true, Ordering::SeqCst);
    let listener = tokio::net::TcpListener::bind(
        url::Url::parse(&endpoint)?
            .socket_addrs(|| None)?
            .first()
            .context("endpoint address")?,
    )
    .await?;
    let gate_for_server = gate.clone();
    let service_for_server = restarted.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(SchemaCatalogServer::new(GatedSchemaCatalog {
                inner: service_for_server,
                gate: gate_for_server,
            }))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
    });
    let error = match client.table(&identity).await {
        Ok(_) => bail!("old catalog epoch was served after restart"),
        Err(error) => error,
    };
    assert_eq!(error.failure_id(), Some("catalog_restart_during_table_fetch"));

    let reconcile_client = Arc::clone(&client);
    let reconciliation = tokio::spawn(async move { reconcile_client.reconcile().await });
    tokio::time::timeout(Duration::from_secs(5), gate.snapshot_started.notified())
        .await
        .context("reconciliation snapshot did not start")?;
    for _ in 0..10 {
        let error = match client.table(&identity).await {
            Ok(_) => bail!("old catalog epoch was served while reconciliation was held"),
            Err(error) => error,
        };
        assert_eq!(error.failure_id(), Some("catalog_restart_during_table_fetch"));
    }
    gate.snapshot_armed.store(false, Ordering::SeqCst);
    gate.snapshot_release.add_permits(16);
    tokio::time::timeout(Duration::from_secs(5), reconciliation)
        .await
        .context("reconciliation did not finish")?
        .context("reconciliation task panicked")??;
    let recovered = client.table(&identity).await?;
    assert_ne!(recovered.position.epoch, original.position.epoch);
    assert_eq!(recovered.versions.last().context("head")?.fields().len(), 3);
    server.abort();
    let _ = server.await;
    Ok(())
}
