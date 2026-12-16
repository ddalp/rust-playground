use std::{
    collections::BTreeMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use arrow_flight::{
    FlightData, FlightDescriptor,
    flight_descriptor::DescriptorType,
    flight_service_client::FlightServiceClient,
    sql::{CommandStatementUpdate, ProstMessageExt},
};
use arrowcol_catalog::{
    CatalogError, CatalogErrorCode, CatalogErrorOrigin, CatalogResult, CatalogSchemaVersion, CatalogStore,
    ChangeReservation, DdlCompletion, DdlCompletionDisposition, DdlParser, DescriptorArtifacts, FlightSqlDdlHandler,
    FlightSqlDdlRequest, RequestHash, ReserveOutcome, SagaId, SagaRecord, SagaStep, SchemaVersion,
};
use arrowcol_protocol::{SchemaFingerprint, TableIdentity};
use async_trait::async_trait;
use futures::stream;
use prost::Message;
use tokio::sync::Mutex;
use tonic::Request;
use tonic::transport::{Channel, Endpoint};

use crate::{CachedTable, CatalogClient, InternalRequestSigner, rpc};

const CES_CURRENT_PATH: &str = "/arrowcol.catalog.v1.SchemaCatalog/GetCurrentEventId";
const CES_WATCH_PATH: &str = "/arrowcol.catalog.v1.SchemaCatalog/Watch";
const CES_TABLE_PATH: &str = "/arrowcol.catalog.v1.SchemaCatalog/GetTable";
const CES_SNAPSHOT_PATH: &str = "/arrowcol.catalog.v1.SchemaCatalog/GetSnapshot";
const FLIGHT_DO_PUT_PATH: &str = "/arrow.flight.protocol.FlightService/DoPut";
const INITIAL_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(30);
const RPC_TIMEOUT: Duration = Duration::from_secs(10);

type RpcClient = rpc::schema_catalog_client::SchemaCatalogClient<Channel>;

#[derive(Default)]
struct Cache {
    tables: BTreeMap<TableIdentity, CachedTable>,
    position: Option<rpc::EventPosition>,
    healthy_at: Option<Instant>,
    generation: u64,
    snapshot_generation: u64,
    table_generations: BTreeMap<TableIdentity, u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TableFetchToken {
    snapshot_generation: u64,
    table_generation: u64,
}

impl Cache {
    fn table_fetch_token(&self, identity: &TableIdentity) -> TableFetchToken {
        TableFetchToken {
            snapshot_generation: self.snapshot_generation,
            table_generation: self.table_generations.get(identity).copied().unwrap_or_default(),
        }
    }

    fn table_fetch_token_is_current(&self, identity: &TableIdentity, token: TableFetchToken) -> bool {
        self.snapshot_generation == token.snapshot_generation
            && self.table_generations.get(identity).copied().unwrap_or_default() == token.table_generation
    }

    fn invalidate_table(&mut self, identity: &TableIdentity) {
        self.tables.remove(identity);
        let generation = self.table_generations.entry(identity.clone()).or_default();
        *generation = generation.wrapping_add(1);
        self.generation = self.generation.wrapping_add(1);
    }

    fn invalidate_all(&mut self) {
        self.tables.clear();
        self.table_generations.clear();
        self.healthy_at = None;
        self.snapshot_generation = self.snapshot_generation.wrapping_add(1);
        self.generation = self.generation.wrapping_add(1);
    }

    fn replace_snapshot(&mut self, tables: BTreeMap<TableIdentity, CachedTable>, position: rpc::EventPosition) {
        self.tables = tables;
        self.position = Some(position);
        self.healthy_at = Some(Instant::now());
        self.table_generations.clear();
        self.snapshot_generation = self.snapshot_generation.wrapping_add(1);
        self.generation = self.generation.wrapping_add(1);
    }
}

/// Actual catalog calls and local cache operations, independent of latency.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CacheMetrics {
    /// Started RPCs, including failed calls and stream subscriptions.
    pub catalog_calls: u64,
    /// Local table lookups served without an RPC.
    pub hits: u64,
    /// Fetch-through table lookups.
    pub misses: u64,
    /// Tables invalidated by CES.
    pub invalidations: u64,
}

#[derive(Default)]
struct Counters {
    calls: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    invalidations: AtomicU64,
}

/// Remote catalog cache with replay, restart detection and bounded outage age.
pub struct RemoteCatalogClient {
    channel: Channel,
    rpc: RpcClient,
    cache: Mutex<Cache>,
    maximum_age: Duration,
    signer: InternalRequestSigner,
    counters: Counters,
}

impl RemoteCatalogClient {
    /// Connects, takes an atomic snapshot, and starts CES/reconcile in the background.
    ///
    /// # Errors
    /// Rejects an invalid endpoint, zero maximum age, unavailable catalog or corrupt snapshot.
    pub async fn connect(endpoint: &str, maximum_age: Duration) -> CatalogResult<Arc<Self>> {
        let secret_file = std::env::var_os("ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE")
            .or_else(|| std::env::var_os("LOADTEST_INTERNAL_SECRET_FILE"))
            .ok_or_else(|| failure("catalog internal identity secret file is not configured"))?;
        let signer = InternalRequestSigner::from_file(secret_file)
            .map_err(|error| failure(format!("load catalog internal identity signer: {error}")))?;
        Self::connect_with_signer(endpoint, maximum_age, signer).await
    }

    /// Connects with an explicitly provided internal request signer.
    ///
    /// # Errors
    /// Rejects an invalid endpoint, zero maximum age, unavailable catalog or corrupt snapshot.
    pub async fn connect_with_signer(
        endpoint: &str,
        maximum_age: Duration,
        signer: InternalRequestSigner,
    ) -> CatalogResult<Arc<Self>> {
        if maximum_age.is_zero() {
            return Err(failure("catalog maximum cache age must be positive"));
        }
        let started = Instant::now();
        let channel = Endpoint::from_shared(endpoint.to_owned())
            .map_err(|error| failure(format!("invalid catalog endpoint: {error}")))?
            .connect_timeout(Duration::from_secs(5))
            // The transport cap must not truncate the initial snapshot deadline.
            // Every ordinary RPC/Flight request below retains its shorter 10s deadline.
            .timeout(INITIAL_SNAPSHOT_TIMEOUT)
            .connect()
            .await
            .map_err(|error| {
                startup_warning("connect", "transport_connect", None, started.elapsed());
                failure(format!("catalog connection failed: {error}"))
            })?;
        let client = Arc::new(Self {
            rpc: RpcClient::new(channel.clone()).max_decoding_message_size(crate::MAX_CATALOG_RESPONSE_BYTES),
            channel,
            cache: Mutex::new(Cache::default()),
            maximum_age,
            signer,
            counters: Counters::default(),
        });
        client.reconcile_snapshot(true).await?;
        tokio::spawn(Self::watch_loop(Arc::downgrade(&client)));
        Ok(client)
    }

    /// Returns counters that count actual RPC starts, not estimated request latency.
    #[must_use]
    pub fn metrics(&self) -> CacheMetrics {
        CacheMetrics {
            catalog_calls: self.counters.calls.load(Ordering::Relaxed),
            hits: self.counters.hits.load(Ordering::Relaxed),
            misses: self.counters.misses.load(Ordering::Relaxed),
            invalidations: self.counters.invalidations.load(Ordering::Relaxed),
        }
    }

    fn rpc_call(&self) -> RpcClient {
        self.counters.calls.fetch_add(1, Ordering::Relaxed);
        self.rpc.clone()
    }

    /// Replaces the cache from an atomic catalog snapshot and its CES watermark.
    ///
    /// # Errors
    /// Returns transport, epoch or invalid committed-history errors.
    pub async fn reconcile(&self) -> CatalogResult<()> {
        self.reconcile_snapshot(false).await
    }

    async fn reconcile_snapshot(&self, initial: bool) -> CatalogResult<()> {
        let started = Instant::now();
        let mut phase = "snapshot_sign";
        let result: CatalogResult<usize> = async {
            let generation = self.cache.lock().await.generation;
            let mut request = Request::new(rpc::Empty {});
            request.set_timeout(if initial { INITIAL_SNAPSHOT_TIMEOUT } else { RPC_TIMEOUT });
            self.signer
                .sign_message(&mut request, CES_SNAPSHOT_PATH)
                .map_err(|error| failure(format!("catalog request signing failed: {error}")))?;
            phase = "snapshot_rpc";
            let snapshot = self
                .rpc_call()
                .get_snapshot(request)
                .await
                .map_err(|status| rpc_error("get_snapshot", status))?
                .into_inner();
            phase = "snapshot_decode";
            let position = snapshot
                .position
                .ok_or_else(|| failure("catalog snapshot has no position"))?;
            if position.epoch.is_empty() {
                return Err(failure("catalog snapshot has no epoch"));
            }
            let mut tables = BTreeMap::new();
            for snapshot in snapshot.tables {
                let table = decode_table(snapshot)?;
                if table.position != position {
                    return Err(failure("catalog snapshot tables have inconsistent watermarks"));
                }
                let identity = table.versions[0].identity().clone();
                if tables.insert(identity, table).is_some() {
                    return Err(failure("catalog snapshot contains duplicate tables"));
                }
            }
            phase = "snapshot_reconcile";
            let mut cache = self.cache.lock().await;
            if cache.generation != generation {
                return Err(failure(
                    "catalog changed during reconciliation; retry from a fresh snapshot",
                ));
            }
            let table_count = tables.len();
            cache.replace_snapshot(tables, position);
            Ok(table_count)
        }
        .await;
        if initial {
            match &result {
                Ok(table_count) => tracing::info!(
                    operation = "get_snapshot",
                    phase = "snapshot_ready",
                    table_count,
                    timeout_ms = INITIAL_SNAPSHOT_TIMEOUT.as_millis() as u64,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "catalog initial snapshot ready"
                ),
                Err(error) => startup_warning("get_snapshot", phase, error.grpc_status(), started.elapsed()),
            }
        }
        result.map(|_| ())
    }

    async fn watch_loop(weak: Weak<Self>) {
        loop {
            let Some(client) = weak.upgrade() else {
                return;
            };
            if let Err(error) = client.watch_once().await {
                tracing::warn!(
                    catalog_error_code = error.code().as_str(),
                    catalog_error_origin = error.origin().as_str(),
                    catalog_error_operation = error.operation().unwrap_or("unclassified"),
                    catalog_grpc_status = error.grpc_status().unwrap_or("none"),
                    catalog_failure_id = error.failure_id().unwrap_or("none"),
                    "catalog CES disconnected; reconciling before reconnect"
                );
                let mut cache = client.cache.lock().await;
                cache.invalidate_all();
                drop(cache);
            }
            drop(client);
            tokio::time::sleep(Duration::from_secs(1)).await;
            let Some(client) = weak.upgrade() else {
                return;
            };
            if let Err(error) = client.reconcile().await {
                tracing::warn!(
                    catalog_error_code = error.code().as_str(),
                    catalog_error_origin = error.origin().as_str(),
                    catalog_error_operation = error.operation().unwrap_or("unclassified"),
                    catalog_grpc_status = error.grpc_status().unwrap_or("none"),
                    catalog_failure_id = error.failure_id().unwrap_or("none"),
                    "catalog reconciliation failed"
                );
            }
        }
    }

    async fn watch_once(&self) -> CatalogResult<()> {
        let from = self.cache.lock().await.position.clone();
        let mut request = Request::new(rpc::EventsRequest { from });
        request.set_timeout(RPC_TIMEOUT);
        self.signer
            .sign_message(&mut request, CES_WATCH_PATH)
            .map_err(|error| failure(format!("catalog request signing failed: {error}")))?;
        let mut stream = self
            .rpc_call()
            .watch(request)
            .await
            .map_err(|status| rpc_error("watch", status))?
            .into_inner();
        let mut reconcile_tick = tokio::time::interval(Duration::from_secs(5));
        let lifetime = tokio::time::sleep(Duration::from_secs(30));
        tokio::pin!(lifetime);
        loop {
            tokio::select! {
                _ = &mut lifetime => return Ok(()),
                event = stream.message() => {
                    let event = event
                        .map_err(|status| rpc_error("watch_message", status))?
                        .ok_or_else(|| failure("catalog CES ended"))?;
                    let position = event.position.ok_or_else(|| failure("CES event has no position"))?;
                    let identity = identity_from_request(&event.table.ok_or_else(|| failure("CES event has no table"))?)?;
                    let mut cache = self.cache.lock().await;
                    let previous = cache.position.as_ref().ok_or_else(|| failure("CES cache has no position"))?;
                    if position.epoch != previous.epoch || position.event_id != previous.event_id.checked_add(1).ok_or_else(|| failure_at("catalog_ces_event_id_exhausted", "CES event ID exhausted"))? {
                        return Err(failure_at("catalog_ces_epoch_or_gap_detected", "CES epoch changed or retained event gap detected"));
                    }
                    cache.invalidate_table(&identity);
                    cache.position = Some(position);
                    self.counters.invalidations.fetch_add(1, Ordering::Relaxed);
                }
                _ = reconcile_tick.tick() => {
                    let mut request = Request::new(rpc::Empty {});
                    request.set_timeout(RPC_TIMEOUT);
                    self.signer.sign_message(&mut request, CES_CURRENT_PATH).map_err(|error| failure(format!("catalog request signing failed: {error}")))?;
                    let remote = self
                        .rpc_call()
                        .get_current_event_id(request)
                        .await
                        .map_err(|status| rpc_error("get_current_event_id", status))?
                        .into_inner();
                    let mut cache = self.cache.lock().await;
                    let local = cache.position.as_ref().ok_or_else(|| failure("CES cache has no position"))?;
                    if remote.epoch != local.epoch || remote.event_id < local.event_id {
                        return Err(failure_at("catalog_restart_during_reconciliation", "catalog restart detected during reconciliation"));
                    }
                    if remote == *local {
                        cache.healthy_at = Some(Instant::now());
                    } else if cache.healthy_at.is_none_or(|time| time.elapsed() > self.maximum_age) {
                        return Err(failure_at("catalog_ces_reconcile_maximum_age_exceeded", "CES failed to catch up within maximum cache age"));
                    }
                }
            }
        }
    }
}

#[async_trait]
impl FlightSqlDdlHandler for RemoteCatalogClient {
    async fn execute_ddl(&self, request: FlightSqlDdlRequest) -> CatalogResult<DdlCompletion> {
        let command = DdlParser::default().parse(request.command())?;
        let identity = command.identity().clone();
        let command = CommandStatementUpdate {
            query: request.command().to_owned(),
            transaction_id: None,
        };
        let payload = command.as_any().encode_to_vec();
        let mut flight_request = Request::new(stream::iter([FlightData {
            flight_descriptor: Some(FlightDescriptor {
                r#type: DescriptorType::Cmd as i32,
                cmd: payload.clone().into(),
                path: Vec::new(),
            }),
            ..FlightData::default()
        }]));
        flight_request.set_timeout(RPC_TIMEOUT);
        self.signer
            .sign_payload(&mut flight_request, FLIGHT_DO_PUT_PATH, &payload)
            .map_err(|error| failure(format!("catalog request signing failed: {error}")))?;
        self.counters.calls.fetch_add(1, Ordering::Relaxed);
        let response = FlightServiceClient::new(self.channel.clone())
            .do_put(flight_request)
            .await
            .map_err(|status| flight_rpc_error("flight_do_put", status))?;
        let mut completion = response.into_inner();
        completion
            .message()
            .await
            .map_err(|status| flight_rpc_error("flight_do_put_completion", status))?;
        self.invalidate(&identity).await;
        let table = self.table(&identity).await?;
        let schema = table
            .versions
            .last()
            .ok_or_else(|| failure("DDL completed without a committed schema"))?;
        Ok(DdlCompletion::from_committed(
            schema,
            DdlCompletionDisposition::AlreadyApplied,
        ))
    }
}

/// Converts validated portable identities to the HMS-shaped RPC key.
#[must_use]
pub fn table_request(identity: &TableIdentity) -> rpc::TableRequest {
    rpc::TableRequest {
        catalog: identity.catalog().to_string(),
        database: identity.schema().to_string(),
        table: identity.table().to_string(),
    }
}

/// Validates an HMS-shaped RPC table identity.
///
/// # Errors
/// Rejects invalid portable catalog, database or table components.
pub fn identity_from_request(request: &rpc::TableRequest) -> CatalogResult<TableIdentity> {
    Ok(TableIdentity::new(
        request
            .catalog
            .parse()
            .map_err(|error| failure(format!("invalid catalog: {error}")))?,
        request
            .database
            .parse()
            .map_err(|error| failure(format!("invalid database: {error}")))?,
        request
            .table
            .parse()
            .map_err(|error| failure(format!("invalid table: {error}")))?,
    ))
}

/// Decodes and verifies a committed table history.
///
/// # Errors
/// Rejects mismatched identities, non-monotonic history and missing positions.
pub fn decode_table(snapshot: rpc::TableSnapshot) -> CatalogResult<CachedTable> {
    let position = snapshot
        .position
        .clone()
        .ok_or_else(|| failure("table snapshot has no position"))?;
    let identity = identity_from_request(
        snapshot
            .table
            .as_ref()
            .ok_or_else(|| failure("table snapshot has no identity"))?,
    )?;
    let versions: Vec<CatalogSchemaVersion> = serde_json::from_slice(&snapshot.schema_history_json)
        .map_err(|error| failure(format!("invalid schema history: {error}")))?;
    if versions.is_empty() || versions.iter().any(|schema| schema.identity() != &identity) {
        return Err(failure("table snapshot has empty or mismatched history"));
    }
    for pair in versions.windows(2) {
        if pair[1].version() <= pair[0].version() || !pair[1].is_nullable_append_only_superset_of(&pair[0]) {
            return Err(failure("catalog history is not monotonic nullable append-only"));
        }
    }
    Ok(CachedTable {
        position,
        snapshot,
        versions,
    })
}

#[async_trait]
impl CatalogClient for RemoteCatalogClient {
    async fn table(&self, identity: &TableIdentity) -> CatalogResult<CachedTable> {
        for _ in 0..3 {
            let fetch_token = {
                let cache = self.cache.lock().await;
                if cache.healthy_at.is_some_and(|time| time.elapsed() <= self.maximum_age)
                    && let Some(table) = cache.tables.get(identity)
                {
                    self.counters.hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(table.clone());
                }
                cache.table_fetch_token(identity)
            };
            self.counters.misses.fetch_add(1, Ordering::Relaxed);
            let mut request = Request::new(table_request(identity));
            request.set_timeout(RPC_TIMEOUT);
            self.signer
                .sign_message(&mut request, CES_TABLE_PATH)
                .map_err(|error| failure(format!("catalog request signing failed: {error}")))?;
            let response = self
                .rpc_call()
                .get_table(request)
                .await
                .map_err(|status| rpc_error("get_table", status))?
                .into_inner();
            let table = decode_table(response)?;
            if table.versions[0].identity() != identity {
                return Err(failure("catalog returned a different table"));
            }
            let mut cache = self.cache.lock().await;
            if !cache.table_fetch_token_is_current(identity, fetch_token) {
                continue;
            }
            if cache
                .position
                .as_ref()
                .is_some_and(|position| position.epoch != table.position.epoch)
            {
                if cache.healthy_at.is_some() {
                    cache.invalidate_all();
                }
                return Err(failure_at(
                    "catalog_restart_during_table_fetch",
                    "catalog restarted; reconcile before serving cached schemas",
                ));
            }
            cache.tables.insert(identity.clone(), table.clone());
            // A fresh table RPC validates this table, not all older cached tables.
            return Ok(table);
        }
        Err(failure_at(
            "catalog_table_fetch_retries_exhausted",
            "catalog changed repeatedly during table fetch",
        ))
    }

    async fn invalidate(&self, identity: &TableIdentity) {
        let mut cache = self.cache.lock().await;
        cache.invalidate_table(identity);
    }
}

fn startup_warning(operation: &'static str, phase: &'static str, grpc_status: Option<&str>, elapsed: Duration) {
    let diagnosis = match (phase, grpc_status) {
        ("transport_connect", _) => {
            "check catalog listener, endpoint, network reachability and transport configuration"
        }
        ("snapshot_sign", _) => "check the configured catalog identity key and local clock",
        ("snapshot_decode", _) => "check catalog/client compatibility and committed snapshot integrity",
        ("snapshot_reconcile", _) => {
            "catalog changed during initial reconciliation; retry startup with a stable catalog"
        }
        (_, Some("unauthenticated" | "permission_denied")) => {
            "check shared catalog identity key, permissions and clock alignment"
        }
        (_, Some("deadline_exceeded" | "cancelled")) => {
            "check catalog snapshot latency and server load against the existing RPC timeout"
        }
        (_, Some("resource_exhausted" | "out_of_range")) => {
            "check catalog response size limits and server resource limits"
        }
        (_, Some("unavailable")) => "check catalog readiness, server logs and network availability",
        _ => "check catalog server logs and snapshot protocol compatibility",
    };
    tracing::warn!(
        operation,
        phase,
        grpc_status = grpc_status.unwrap_or("none"),
        elapsed_ms = elapsed.as_millis() as u64,
        timeout_ms = if phase == "transport_connect" {
            5_000_u64
        } else {
            INITIAL_SNAPSHOT_TIMEOUT.as_millis() as u64
        },
        diagnosis,
        "catalog startup failed"
    );
}

fn failure(message: impl Into<String>) -> CatalogError {
    failure_at("remote_catalog_client_failure", message)
}

fn failure_at(failure_id: &'static str, message: impl Into<String>) -> CatalogError {
    CatalogError::new(CatalogErrorCode::ReconciliationFailed, message)
        .with_origin(CatalogErrorOrigin::RemoteClient)
        .with_diagnostic_context("remote_catalog_client", None, Some(failure_id))
}

fn rpc_error(operation: &'static str, status: tonic::Status) -> CatalogError {
    CatalogError::new(
        if status.code() == tonic::Code::NotFound {
            CatalogErrorCode::TableNotFound
        } else {
            CatalogErrorCode::ReconciliationFailed
        },
        "remote catalog RPC failed",
    )
    .with_origin(CatalogErrorOrigin::RemoteGrpc)
    .with_diagnostic_context(operation, Some(grpc_status_name(status.code())), None)
}

fn flight_rpc_error(operation: &'static str, status: tonic::Status) -> CatalogError {
    CatalogError::new(CatalogErrorCode::ReconciliationFailed, "remote Flight SQL RPC failed")
        .with_origin(CatalogErrorOrigin::RemoteGrpc)
        .with_diagnostic_context(operation, Some(grpc_status_name(status.code())), None)
}

const fn grpc_status_name(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "ok",
        tonic::Code::Cancelled => "cancelled",
        tonic::Code::Unknown => "unknown",
        tonic::Code::InvalidArgument => "invalid_argument",
        tonic::Code::DeadlineExceeded => "deadline_exceeded",
        tonic::Code::NotFound => "not_found",
        tonic::Code::AlreadyExists => "already_exists",
        tonic::Code::PermissionDenied => "permission_denied",
        tonic::Code::ResourceExhausted => "resource_exhausted",
        tonic::Code::FailedPrecondition => "failed_precondition",
        tonic::Code::Aborted => "aborted",
        tonic::Code::OutOfRange => "out_of_range",
        tonic::Code::Unimplemented => "unimplemented",
        tonic::Code::Internal => "internal",
        tonic::Code::Unavailable => "unavailable",
        tonic::Code::DataLoss => "data_loss",
        tonic::Code::Unauthenticated => "unauthenticated",
    }
}

fn read_only() -> CatalogError {
    CatalogError::new(
        CatalogErrorCode::DdlUnsupportedStatement,
        "remote ingestion cache is read-only; submit Spark SQL to the catalog Flight endpoint",
    )
}

#[async_trait]
impl CatalogStore for RemoteCatalogClient {
    async fn current_schema(&self, identity: &TableIdentity) -> CatalogResult<Option<CatalogSchemaVersion>> {
        Ok(self.table(identity).await?.versions.last().cloned())
    }
    async fn schema_by_fingerprint(
        &self,
        identity: &TableIdentity,
        fingerprint: SchemaFingerprint,
    ) -> CatalogResult<Option<CatalogSchemaVersion>> {
        Ok(self
            .table(identity)
            .await?
            .versions
            .into_iter()
            .find(|schema| schema.fingerprint() == fingerprint))
    }
    async fn schema_history(&self, identity: &TableIdentity) -> CatalogResult<Vec<CatalogSchemaVersion>> {
        Ok(self.table(identity).await?.versions)
    }
    async fn artifacts(
        &self,
        identity: &TableIdentity,
        version: SchemaVersion,
    ) -> CatalogResult<Option<DescriptorArtifacts>> {
        let table = self.table(identity).await?;
        let schema = table.versions.iter().find(|schema| schema.version() == version);
        schema.map(arrowcol_catalog::generate_descriptor_artifacts).transpose()
    }
    async fn operation(&self, _: &TableIdentity, _: RequestHash) -> CatalogResult<Option<SagaRecord>> {
        Err(read_only())
    }
    async fn reserve_change(&self, _: ChangeReservation) -> CatalogResult<ReserveOutcome> {
        Err(read_only())
    }
    async fn saga(&self, _: SagaId) -> CatalogResult<Option<SagaRecord>> {
        Err(read_only())
    }
    async fn persist_artifacts(&self, _: SagaId, _: &DescriptorArtifacts) -> CatalogResult<SagaRecord> {
        Err(read_only())
    }
    async fn finalize(&self, _: SagaId) -> CatalogResult<SagaRecord> {
        Err(read_only())
    }
    async fn record_failure(&self, _: SagaId, _: SagaStep, _: &CatalogError) -> CatalogResult<SagaRecord> {
        Err(read_only())
    }
    async fn incomplete_sagas(&self) -> CatalogResult<Vec<SagaRecord>> {
        Err(read_only())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Cache, failure, failure_at, flight_rpc_error, grpc_status_name, identity_from_request, rpc, rpc_error,
    };
    use arrowcol_catalog::{CatalogErrorCode, CatalogErrorOrigin, CatalogResult};
    use arrowcol_protocol::TableIdentity;
    use tonic::Status;

    #[derive(Clone, Default)]
    struct CapturedLog(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLog {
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

    async fn capture(future: impl std::future::Future<Output = ()>) -> String {
        use tracing::instrument::WithSubscriber;
        let log = CapturedLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || writer.clone())
            .finish();
        future.with_subscriber(subscriber).await;
        String::from_utf8_lossy(&log.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)).into_owned()
    }

    #[derive(Clone)]
    struct SnapshotServer {
        response: Result<rpc::CatalogSnapshot, Status>,
        delay: std::time::Duration,
    }

    #[tonic::async_trait]
    impl rpc::schema_catalog_server::SchemaCatalog for SnapshotServer {
        type WatchStream = std::pin::Pin<Box<dyn futures::Stream<Item = Result<rpc::ChangeEvent, Status>> + Send>>;

        async fn get_snapshot(
            &self,
            _: tonic::Request<rpc::Empty>,
        ) -> Result<tonic::Response<rpc::CatalogSnapshot>, Status> {
            tokio::time::sleep(self.delay).await;
            self.response.clone().map(tonic::Response::new)
        }

        async fn watch(
            &self,
            _: tonic::Request<rpc::EventsRequest>,
        ) -> Result<tonic::Response<Self::WatchStream>, Status> {
            Ok(tonic::Response::new(Box::pin(futures::stream::pending())))
        }

        async fn prepare_table(
            &self,
            _: tonic::Request<rpc::PrepareTableRequest>,
        ) -> Result<tonic::Response<rpc::TableSnapshot>, Status> {
            Err(Status::unimplemented("test"))
        }

        async fn promote_table(
            &self,
            _: tonic::Request<rpc::PromoteTableRequest>,
        ) -> Result<tonic::Response<rpc::TableSnapshot>, Status> {
            Err(Status::unimplemented("test"))
        }

        async fn get_current_event_id(
            &self,
            _: tonic::Request<rpc::Empty>,
        ) -> Result<tonic::Response<rpc::EventPosition>, Status> {
            Err(Status::unimplemented("test"))
        }

        async fn get_events(
            &self,
            _: tonic::Request<rpc::EventsRequest>,
        ) -> Result<tonic::Response<rpc::EventsResponse>, Status> {
            Err(Status::unimplemented("test"))
        }

        async fn get_table(
            &self,
            _: tonic::Request<rpc::TableRequest>,
        ) -> Result<tonic::Response<rpc::TableSnapshot>, Status> {
            Err(Status::unimplemented("test"))
        }
    }

    #[tokio::test]
    async fn initial_connection_failure_warns_once_without_endpoint_secrets() -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        drop(listener);
        let signer = crate::InternalRequestSigner::from_secret(b"startup-test-key-at-least-32-bytes".to_vec())?;
        let output = capture(async {
            assert!(
                super::RemoteCatalogClient::connect_with_signer(&endpoint, std::time::Duration::from_secs(5), signer)
                    .await
                    .is_err()
            );
        })
        .await;
        assert_eq!(output.matches("catalog startup failed").count(), 1);
        assert!(output.contains("phase=\"transport_connect\""));
        assert!(output.contains("elapsed_ms="));
        assert!(output.contains("check catalog listener"));
        assert!(!output.contains(&endpoint));
        assert!(!output.contains("startup-test-key"));
        Ok(())
    }

    #[tokio::test]
    async fn initial_snapshot_diagnostics_are_safe_and_not_repeated_by_reconcile() -> anyhow::Result<()> {
        for (response, expected_phase, expected_status) in [
            (
                Err(Status::deadline_exceeded(
                    "SECRET_KEY schema_payload headers_do_not_log",
                )),
                "snapshot_rpc",
                "deadline_exceeded",
            ),
            (
                Err(Status::resource_exhausted("SECRET_KEY arbitrary remote detail")),
                "snapshot_rpc",
                "resource_exhausted",
            ),
            (
                Err(Status::unauthenticated("SECRET_KEY")),
                "snapshot_rpc",
                "unauthenticated",
            ),
            (
                Ok(rpc::CatalogSnapshot {
                    position: None,
                    tables: vec![],
                }),
                "snapshot_decode",
                "none",
            ),
            (
                Ok(rpc::CatalogSnapshot {
                    position: Some(rpc::EventPosition {
                        epoch: "test".into(),
                        event_id: 0,
                    }),
                    tables: vec![],
                }),
                "snapshot_ready",
                "none",
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let endpoint = format!("http://{}", listener.local_addr()?);
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(rpc::schema_catalog_server::SchemaCatalogServer::new(SnapshotServer {
                        response,
                        delay: std::time::Duration::ZERO,
                    }))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                    .await
            });
            let signer = crate::InternalRequestSigner::from_secret(b"startup-test-key-at-least-32-bytes".to_vec())?;
            let output = capture(async {
                let result = super::RemoteCatalogClient::connect_with_signer(
                    &endpoint,
                    std::time::Duration::from_secs(5),
                    signer,
                )
                .await;
                if expected_phase == "snapshot_ready" {
                    let client = result.unwrap_or_else(|error| panic!("snapshot failed: {error}"));
                    assert!(client.reconcile().await.is_ok());
                } else {
                    assert!(result.is_err(), "initial reconciliation must fail closed");
                }
            })
            .await;
            server.abort();
            let _ = server.await;
            assert!(output.contains(&format!("phase=\"{expected_phase}\"")), "{output}");
            assert!(output.contains("elapsed_ms="));
            if expected_phase == "snapshot_ready" {
                assert_eq!(output.matches("catalog initial snapshot ready").count(), 1);
                assert!(output.contains("table_count=0"));
                assert!(!output.contains("catalog startup failed"));
            } else {
                assert_eq!(output.matches("catalog startup failed").count(), 1);
                assert!(output.contains(&format!("grpc_status=\"{expected_status}\"")));
            }
            assert!(!output.contains("SECRET_KEY"));
            assert!(!output.contains("schema_payload"));
            assert!(!output.contains("headers_do_not_log"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn initial_snapshot_uses_thirty_seconds_but_reconcile_still_uses_ten() -> anyhow::Result<()> {
        use std::time::{Duration, Instant};
        for delay in [Duration::from_secs(11), Duration::from_secs(31)] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let endpoint = format!("http://{}", listener.local_addr()?);
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(rpc::schema_catalog_server::SchemaCatalogServer::new(SnapshotServer {
                        response: Ok(rpc::CatalogSnapshot {
                            position: Some(rpc::EventPosition {
                                epoch: "delayed".into(),
                                event_id: 0,
                            }),
                            tables: vec![],
                        }),
                        delay,
                    }))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                    .await
            });
            let signer = crate::InternalRequestSigner::from_secret(b"startup-test-key-at-least-32-bytes".to_vec())?;
            let started = Instant::now();
            let result =
                super::RemoteCatalogClient::connect_with_signer(&endpoint, Duration::from_secs(60), signer).await;
            if delay == Duration::from_secs(11) {
                let client = result?;
                assert!(
                    started.elapsed() >= Duration::from_secs(11),
                    "initial snapshot was truncated by the old 10s cap"
                );
                let reconciled = Instant::now();
                assert!(
                    client.reconcile().await.is_err(),
                    "steady-state reconcile exceeded its 10s budget"
                );
                assert!(reconciled.elapsed() >= Duration::from_secs(9));
                assert!(reconciled.elapsed() < Duration::from_secs(15));
            } else {
                assert!(result.is_err(), "initial snapshot exceeded its 30s budget");
                assert!(started.elapsed() >= Duration::from_secs(29));
                assert!(started.elapsed() < Duration::from_secs(35));
            }
            server.abort();
            let _ = server.await;
        }
        Ok(())
    }

    fn test_identity(table: &str) -> CatalogResult<TableIdentity> {
        identity_from_request(&rpc::TableRequest {
            catalog: "catalog".to_owned(),
            database: "database".to_owned(),
            table: table.to_owned(),
        })
    }

    #[test]
    fn unrelated_table_invalidations_do_not_stale_a_fetch() -> CatalogResult<()> {
        let requested = test_identity("requested")?;
        let unrelated = test_identity("unrelated")?;
        let mut cache = Cache::default();
        let token = cache.table_fetch_token(&requested);
        let initial_generation = cache.generation;

        for _ in 0..3 {
            cache.invalidate_table(&unrelated);
            assert!(cache.table_fetch_token_is_current(&requested, token));
        }

        assert_ne!(cache.generation, initial_generation);
        Ok(())
    }

    #[test]
    fn same_table_invalidation_stales_a_fetch() -> CatalogResult<()> {
        let requested = test_identity("requested")?;
        let mut cache = Cache::default();
        let token = cache.table_fetch_token(&requested);

        cache.invalidate_table(&requested);

        assert!(!cache.table_fetch_token_is_current(&requested, token));
        Ok(())
    }

    #[test]
    fn full_cache_reset_and_snapshot_replacement_stale_fetches() -> CatalogResult<()> {
        let requested = test_identity("requested")?;
        let mut cache = Cache::default();
        let reset_token = cache.table_fetch_token(&requested);
        cache.invalidate_all();
        assert!(!cache.table_fetch_token_is_current(&requested, reset_token));

        let snapshot_token = cache.table_fetch_token(&requested);
        cache.replace_snapshot(
            std::collections::BTreeMap::new(),
            rpc::EventPosition {
                epoch: String::new(),
                event_id: 0,
            },
        );
        assert!(!cache.table_fetch_token_is_current(&requested, snapshot_token));
        Ok(())
    }

    #[test]
    fn remote_catalog_errors_preserve_their_origin_and_code() {
        let client_error = failure("local client failure");
        assert_eq!(client_error.code(), CatalogErrorCode::ReconciliationFailed);
        assert_eq!(client_error.origin(), CatalogErrorOrigin::RemoteClient);
        assert_eq!(client_error.failure_id(), Some("remote_catalog_client_failure"));

        let epoch_error = failure_at("catalog_ces_epoch_or_gap_detected", "dynamic detail omitted");
        let exhausted_error = failure_at("catalog_table_fetch_retries_exhausted", "dynamic detail omitted");
        assert_ne!(epoch_error.failure_id(), exhausted_error.failure_id());
        assert_eq!(epoch_error.failure_id(), Some("catalog_ces_epoch_or_gap_detected"));
        assert_eq!(
            exhausted_error.failure_id(),
            Some("catalog_table_fetch_retries_exhausted")
        );

        let grpc_error = rpc_error("get_table", Status::internal("remote service failure"));
        assert_eq!(grpc_error.code(), CatalogErrorCode::ReconciliationFailed);
        assert_eq!(grpc_error.origin(), CatalogErrorOrigin::RemoteGrpc);
        assert_eq!(grpc_error.operation(), Some("get_table"));
        assert_eq!(grpc_error.grpc_status(), Some("internal"));

        let missing_table = rpc_error("get_table", Status::not_found("missing table"));
        assert_eq!(missing_table.code(), CatalogErrorCode::TableNotFound);
        assert_eq!(missing_table.origin(), CatalogErrorOrigin::RemoteGrpc);
        assert_eq!(missing_table.grpc_status(), Some("not_found"));

        let put_error = flight_rpc_error("flight_do_put", Status::not_found("remote service failure"));
        assert_eq!(put_error.code(), CatalogErrorCode::ReconciliationFailed);
        assert_eq!(put_error.origin(), CatalogErrorOrigin::RemoteGrpc);
        assert_eq!(put_error.operation(), Some("flight_do_put"));
        assert_eq!(put_error.grpc_status(), Some("not_found"));
        let completion_error = flight_rpc_error(
            "flight_do_put_completion",
            Status::unavailable("remote service failure"),
        );
        assert_eq!(completion_error.code(), CatalogErrorCode::ReconciliationFailed);
        assert_eq!(completion_error.origin(), CatalogErrorOrigin::RemoteGrpc);
        assert_eq!(completion_error.operation(), Some("flight_do_put_completion"));
        assert_eq!(completion_error.grpc_status(), Some("unavailable"));
        assert_eq!(
            grpc_status_name(Status::deadline_exceeded("").code()),
            "deadline_exceeded"
        );
    }
}
