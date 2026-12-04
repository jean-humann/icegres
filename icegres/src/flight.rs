//! `icegres flight-serve` — Arrow Flight SQL endpoint over the same Iceberg
//! lakehouse the pgwire listener serves (SPEC A11: ADBC first-class).
//!
//! Second first-class wire protocol next to pgwire, sharing the exact same
//! engine wiring: `context::build_session_context` (snapshot-aware caching
//! schema providers from cache.rs, read-your-writes on snapshot change) and
//! the copy-on-write [`OverwriteEngine`](crate::overwrite) for UPDATE/DELETE.
//! Everything Arrow-native stays Arrow end to end: query results stream as
//! Arrow IPC record batches over gRPC with no row-format round trip.
//!
//! # Surface (verified against `adbc_driver_flightsql`, the Arrow ADBC Go
//! driver — bench/clients/a11_adbc_probe.py)
//!
//! * **Queries**: `CommandStatementQuery` via GetFlightInfo (result schema in
//!   the FlightInfo) → DoGet (Arrow stream).
//! * **Catalog metadata**: `CommandGetCatalogs` / `CommandGetDbSchemas` /
//!   `CommandGetTables` (incl. `include_schema` Arrow schemas, %/_ filter
//!   patterns) / `CommandGetTableTypes` / `CommandGetSqlInfo` — this is what
//!   ADBC's `get_objects` (depth catalogs/schemas/tables/columns) consumes.
//! * **Prepared statements**: `ActionCreatePreparedStatement{Request}` →
//!   handle; `DoPut(CommandPreparedStatementQuery)` binds `$n` parameters
//!   (one row of Arrow values → DataFusion `ParamValues`);
//!   `GetFlightInfo`/`DoGet` execute; `ActionClosePreparedStatement` frees.
//! * **DML**: `DoPut(CommandStatementUpdate)` — INSERT executes through the
//!   session context (same iceberg-datafusion append path as pgwire INSERT,
//!   one commit per statement); UPDATE/DELETE route through
//!   `dml::parse_single_dml` + `OverwriteEngine` with identical scope rules
//!   and row counts. Prepared updates (`CommandPreparedStatementUpdate`)
//!   execute once per bound parameter row.
//! * **Bulk ingest** (`CommandStatementIngest`, ADBC
//!   `cursor.adbc_ingest(table, data, mode="append")`): the whole Arrow
//!   stream lands as ONE Iceberg fast-append commit — batches flow into
//!   iceberg-datafusion's INSERT plan (rolling Parquet writer, default
//!   target file size), so 100k rows become a handful of properly-sized
//!   Parquet files and a single snapshot, not 100k row-commits. Scope:
//!   append into an EXISTING table (`mode="append"`); `mode="create"` /
//!   `"replace"`, `temporary`, and ingest transactions are rejected loudly.
//!
//! # Auth & TLS
//!
//! `--auth-file` (same `user:password` file and env var as `icegres serve`)
//! enables the Flight SQL basic-auth handshake: the client sends
//! `authorization: Basic base64(user:password)`, the server verifies it
//! against the stored SCRAM verifier (pgauth.rs — cleartext is never kept in
//! memory) and answers with a per-boot random `Bearer` token that every
//! subsequent RPC must present. NOTE the trade-off vs pgwire SCRAM: basic
//! auth sends the password itself, so pair it with TLS. In-process TLS is now
//! built in: `--tls-cert`/`--tls-key` terminate TLS with the same rustls stack
//! as pgwire (advertising the `h2` ALPN so gRPC negotiates HTTP/2), so the ADBC
//! `grpc+tls://` client authenticates over an encrypted channel with no front
//! proxy required; a bad cert/key aborts startup rather than downgrading. You
//! may still terminate TLS in front (nginx/envoy grpc_pass) if you prefer.
//! Without `--auth-file` the endpoint is permissive (any/no credentials
//! accepted) and logs the same startup WARN as pgwire.

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use arrow::array::{Array, RecordBatch, UInt64Array};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::metadata::{
    GetCatalogsBuilder, GetDbSchemasBuilder, GetTablesBuilder, SqlInfoData, SqlInfoDataBuilder,
};
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, CommandGetCatalogs, CommandGetDbSchemas,
    CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables, CommandPreparedStatementQuery,
    CommandPreparedStatementUpdate, CommandStatementIngest, CommandStatementQuery,
    CommandStatementUpdate, DoPutPreparedStatementResult, ProstMessageExt, SqlInfo,
    TableExistsOption, TableNotExistOption, TicketStatementQuery,
};
use arrow_flight::{
    Action, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse,
    IpcMessage, SchemaAsIpc, Ticket,
};
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig};
use base64::engine::DecodePaddingMode;
use base64::Engine as _;
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::{DataFrame, SessionContext};
use futures::{stream, Stream, StreamExt, TryStreamExt};
use prost::Message;
use tonic::metadata::MetadataValue;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};

use crate::authz::{self, Action as AuthzAction, SharedAuthorizer, TableRef};
use crate::buffer::WriteBuffer;
use crate::cache::MetadataVersion;
use crate::context::{self, CATALOG_NAME, DEFAULT_SCHEMA};
use crate::ops::BasicAuthVerifier;
use crate::overwrite::{CommitConflict, ConstraintViolation, OverwriteEngine};
use crate::plancache::{self, PlanCache, PlanKey};
use crate::{dml, CatalogOpts};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::sql::sqlparser;
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

/// Table type reported for every Iceberg table (there are no views).
const TABLE_TYPE: &str = "TABLE";

/// Standard-alphabet base64 that accepts BOTH padded and unpadded input:
/// the Go ADBC Flight SQL driver sends `Basic` credentials WITHOUT `=`
/// padding (RawStdEncoding), other clients pad — reject neither.
const BASE64_ANY_PAD: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

type DoGetStream = Pin<Box<dyn Stream<Item = Result<arrow_flight::FlightData, Status>> + Send>>;
type HandshakeStream = Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>;

/// One RPC deadline, captured before admission and never restarted by helpers.
#[derive(Clone, Copy)]
struct RequestBudget {
    started: Instant,
    deadline: Option<tokio::time::Instant>,
}

impl RequestBudget {
    fn new<T>(request: &Request<T>, timeout: Option<Duration>) -> Result<Self, Status> {
        let client = request
            .metadata()
            .get("grpc-timeout")
            .map(|value| {
                value
                    .to_str()
                    .map_err(|_| Status::invalid_argument("invalid grpc-timeout"))
                    .and_then(parse_grpc_timeout)
            })
            .transpose()?;
        let timeout = match (timeout, client) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let now = tokio::time::Instant::now();
        let deadline = timeout
            .map(|duration| {
                now.checked_add(duration)
                    .ok_or_else(|| Status::invalid_argument("request deadline overflows clock"))
            })
            .transpose()?;
        Ok(Self {
            started: Instant::now(),
            deadline,
        })
    }

    fn without_deadline(self) -> Self {
        Self {
            deadline: None,
            ..self
        }
    }

    async fn run<T>(&self, future: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
        match self.deadline {
            Some(deadline) if deadline <= tokio::time::Instant::now() => Err(
                Status::deadline_exceeded("Flight request deadline exceeded"),
            ),
            Some(deadline) => {
                let value = tokio::time::timeout_at(deadline, future)
                    .await
                    .map_err(|_| Status::deadline_exceeded("Flight request deadline exceeded"))??;
                // A non-yielding poll can finish after the timer expired.
                // Refuse a late success even though Tokio cannot preempt it.
                if tokio::time::Instant::now() >= deadline {
                    Err(Status::deadline_exceeded(
                        "Flight request deadline exceeded",
                    ))
                } else {
                    Ok(value)
                }
            }
            None => future.await,
        }
    }
}

fn parse_grpc_timeout(value: &str) -> Result<Duration, Status> {
    let invalid = || Status::invalid_argument("invalid grpc-timeout");
    if !value.is_ascii() || !(2..=9).contains(&value.len()) {
        return Err(invalid());
    }
    let (digits, unit) = value.split_at(value.len() - 1);
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let amount = digits.parse::<u64>().map_err(|_| invalid())?;
    Ok(match unit {
        "H" => Duration::from_secs(amount * 3600),
        "M" => Duration::from_secs(amount * 60),
        "S" => Duration::from_secs(amount),
        "m" => Duration::from_millis(amount),
        "u" => Duration::from_micros(amount),
        "n" => Duration::from_nanos(amount),
        _ => return Err(invalid()),
    })
}

/// One active operation. Unary calls drop this on return; streams transfer it
/// to their bounded producer so even an unpolled client cannot retain a slot
/// beyond a read deadline.
#[derive(Debug)]
struct RpcLease {
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
    started: Instant,
}

impl RpcLease {
    fn new(permit: Option<tokio::sync::OwnedSemaphorePermit>, started: Instant) -> Self {
        let m = crate::metrics::metrics();
        m.flight_rpcs_total.fetch_add(1, Ordering::Relaxed);
        m.flight_rpcs_in_flight.fetch_add(1, Ordering::Relaxed);
        Self {
            _permit: permit,
            started,
        }
    }
}

impl Drop for RpcLease {
    fn drop(&mut self) {
        let m = crate::metrics::metrics();
        m.flight_rpcs_in_flight.fetch_sub(1, Ordering::Relaxed);
        m.flight_rpc_duration_ms_total
            .fetch_add(self.started.elapsed().as_millis() as u64, Ordering::Relaxed);
    }
}

/// Bounded waiting, separate from active admission. An RPC acquires once,
/// before auth, planning, input decoding, or execution.
struct Admission {
    active: Arc<tokio::sync::Semaphore>,
    queued: tokio::sync::Semaphore,
}

impl Admission {
    fn new(active: usize, queued: usize) -> Result<Arc<Self>, Status> {
        if active == 0
            || active > tokio::sync::Semaphore::MAX_PERMITS
            || queued > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(Status::invalid_argument("invalid Flight admission limits"));
        }
        Ok(Arc::new(Self {
            active: Arc::new(tokio::sync::Semaphore::new(active)),
            queued: tokio::sync::Semaphore::new(queued),
        }))
    }

    async fn acquire(self: &Arc<Self>, started: Instant) -> Result<RpcLease, Status> {
        let permit = match self.active.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(tokio::sync::TryAcquireError::Closed) => {
                return Err(Status::unavailable("Flight admission closed"))
            }
            Err(tokio::sync::TryAcquireError::NoPermits) => {
                let _queued = self
                    .queued
                    .try_acquire()
                    .map_err(|_| Status::resource_exhausted("Flight request queue is full"))?;
                self.active
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| Status::unavailable("Flight admission closed"))?
            }
        };
        Ok(RpcLease::new(Some(permit), started))
    }
}

/// The producer holds the execution stream and lease. Its deadline continues
/// to run while the consumer is idle or transport flow control is blocked.
struct GuardedStream {
    receiver: tokio::sync::mpsc::Receiver<Result<arrow_flight::FlightData, Status>>,
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    task: tokio::task::JoinHandle<()>,
    terminal: Arc<Mutex<Option<Status>>>,
    finished: Option<tokio::sync::oneshot::Sender<()>>,
    done: bool,
}

impl GuardedStream {
    fn new(
        mut inner: DoGetStream,
        budget: RequestBudget,
        byte_budget: Option<u64>,
        lease: RpcLease,
    ) -> Self {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let terminal = Arc::new(Mutex::new(None));
        let producer_terminal = terminal.clone();
        let (finished, finish_receiver) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _lease = lease;
            let work = async {
                let mut bytes = 0u64;
                while let Some(item) = inner.next().await {
                    let data = item?;
                    let n = data.encoded_len() as u64;
                    if byte_budget.is_some_and(|limit| bytes.saturating_add(n) > limit) {
                        return Err(Status::resource_exhausted(
                            "Flight encoded result byte limit exceeded",
                        ));
                    }
                    bytes = bytes.saturating_add(n);
                    if sender.send(Ok(data)).await.is_err() {
                        return Ok(());
                    }
                    crate::metrics::metrics()
                        .flight_bytes_out_total
                        .fetch_add(n, Ordering::Relaxed);
                }
                Ok(())
            };
            let outcome = budget.run(work).await;
            drop(inner);
            if let Err(error) = outcome {
                crate::metrics::metrics()
                    .flight_rpcs_aborted_total
                    .fetch_add(1, Ordering::Relaxed);
                // Error reporting must never retain execution or admission
                // behind a full output channel. The receiver drains any prior
                // item, then reads this terminal status after channel closure.
                *producer_terminal.lock().expect("terminal status lock") = Some(error);
                return;
            }
            drop(sender);
            // Successful completion retains its permit until the consumer
            // observes end-of-stream. A deadline also bounds an idle consumer.
            let _ = budget
                .run(async {
                    let _ = finish_receiver.await;
                    Ok(())
                })
                .await;
        });
        Self {
            receiver,
            deadline: budget
                .deadline
                .map(|d| Box::pin(tokio::time::sleep_until(d))),
            task,
            terminal,
            finished: Some(finished),
            done: false,
        }
    }

    fn finish(&mut self) {
        self.done = true;
        self.receiver.close();
        if let Some(finished) = self.finished.take() {
            let _ = finished.send(());
        }
        self.task.abort();
    }
}

impl Stream for GuardedStream {
    type Item = Result<arrow_flight::FlightData, Status>;
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        if self
            .deadline
            .as_mut()
            .is_some_and(|d| d.as_mut().poll(cx).is_ready())
        {
            self.finish();
            return Poll::Ready(Some(Err(Status::deadline_exceeded(
                "Flight request deadline exceeded",
            ))));
        }
        match self.receiver.poll_recv(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some(item)),
            Poll::Ready(None) => {
                let terminal = self.terminal.lock().expect("terminal status lock").take();
                self.finish();
                Poll::Ready(terminal.map(Err))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for GuardedStream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn sql_is_read_only(sql: &str) -> bool {
    Parser::parse_sql(&PostgreSqlDialect {}, sql).is_ok_and(|statements| {
        !statements.is_empty() && statements.iter().all(authz::is_read_only)
    })
}

/// A prepared statement: the SQL text plus the last bound parameter rows
/// (`DoPut(CommandPreparedStatementQuery)` replaces them on every bind).
struct Prepared {
    /// The principal that created the handle (`None` without auth). A handle
    /// is a random UUID, but its secrecy is not an authorization boundary:
    /// every later RPC on it must come from this principal.
    owner: Option<String>,
    /// Last create/bind/execute; the idle TTL counts from here.
    last_used: Instant,
    sql: String,
    /// Bound parameter rows; each row is one `$1..$n` value set.
    params: Vec<Vec<ScalarValue>>,
    /// Dataset (result) schema, planned once at create time. `GetFlightInfo`
    /// answers from this instead of re-planning the SQL a second time; a
    /// SELECT's result schema does not depend on the data snapshot, so this
    /// is safe regardless of whether `DoGet` executes the version-validated
    /// create-time plan or re-plans.
    schema: SchemaRef,
    /// The optimized logical plan built at create time for the zero-params
    /// case, consumed ONE-SHOT by the paired `DoGet` (ADBC's dbapi prepares
    /// every statement, so create→execute→close is one query — planning
    /// once for it is the pgwire-simple-statement semantic; see
    /// [`FlightPlanner::plan_for_schema`]). `None` for DML, for statements
    /// that cannot plan unbound (e.g. `$n` placeholders), and for
    /// statements ineligible to pin at all ([`StashedPlan`]'s soundness
    /// rules); DoGet then re-plans (via the SQL-keyed cache in freshness
    /// mode).
    plan: Option<StashedPlan>,
}

/// Bounds on the prepared-statement store (`--flight-prepared-idle-ttl-secs`,
/// `--flight-max-prepared-per-principal`, `--flight-max-prepared`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreparedLimits {
    /// A handle unused for this long is dropped (clients that never call
    /// ClosePreparedStatement cannot grow the store forever).
    pub idle_ttl: Duration,
    /// Handles one principal may hold; creating one more evicts that
    /// principal's least recently used handle (never another principal's).
    pub per_principal: usize,
    /// Handles the listener holds in total; when full (after dropping idle
    /// handles) a create is refused with RESOURCE_EXHAUSTED rather than
    /// evicting another principal's statement.
    pub total: usize,
}

impl Default for PreparedLimits {
    fn default() -> Self {
        Self {
            idle_ttl: Duration::from_secs(15 * 60),
            per_principal: 256,
            total: 4096,
        }
    }
}

impl PreparedLimits {
    /// Validated limits from the flag/env values (seconds, counts).
    pub fn new(idle_ttl_secs: u64, per_principal: usize, total: usize) -> Result<Self> {
        anyhow::ensure!(
            idle_ttl_secs > 0,
            "the prepared-statement idle TTL must be at least 1 second"
        );
        anyhow::ensure!(
            per_principal > 0 && total > 0,
            "prepared-statement caps must be at least 1"
        );
        anyhow::ensure!(
            per_principal <= total,
            "the per-principal prepared-statement cap ({per_principal}) exceeds the \
             listener-wide cap ({total})"
        );
        Ok(Self {
            idle_ttl: Duration::from_secs(idle_ttl_secs),
            per_principal,
            total,
        })
    }

    /// From the `ICEGRES_FLIGHT_*PREPARED*` environment (the tail-API
    /// listener has no flags of its own).
    fn from_env() -> Result<Self> {
        let d = Self::default();
        Self::new(
            env_u64(
                "ICEGRES_FLIGHT_PREPARED_IDLE_TTL_SECS",
                d.idle_ttl.as_secs(),
            )?,
            usize::try_from(env_u64(
                "ICEGRES_FLIGHT_MAX_PREPARED_PER_PRINCIPAL",
                d.per_principal as u64,
            )?)?,
            usize::try_from(env_u64("ICEGRES_FLIGHT_MAX_PREPARED", d.total as u64)?)?,
        )
    }
}

/// The prepared statements of one listener, each bound to its creator.
///
/// A caller other than the owner gets exactly the answer an unknown handle
/// gets (NOT_FOUND, same message; Close is a no-op) and the entry is left
/// untouched — neither its idle clock, its bound parameters nor its
/// one-shot plan — so a leaked or guessed handle reveals nothing and
/// disturbs nothing. (Ownership, TTL and LRU bounds were first proposed in
/// the closed `codex/harden-runtime-boundaries` branch; this keeps its
/// shape with an idle TTL, a per-principal cap and a refusing global cap.)
struct PreparedStore {
    entries: HashMap<String, Prepared>,
    limits: PreparedLimits,
}

fn unknown_prepared(handle: &str) -> Status {
    Status::not_found(format!("unknown prepared statement {handle}"))
}

impl PreparedStore {
    fn new(limits: PreparedLimits) -> Self {
        Self {
            entries: HashMap::new(),
            limits,
        }
    }

    fn expired(&self, entry: &Prepared, now: Instant) -> bool {
        now.saturating_duration_since(entry.last_used) >= self.limits.idle_ttl
    }

    /// Store a new statement for `entry.owner`, making room first: idle
    /// handles go, then the owner's own least recently used ones down to
    /// the per-principal cap; a listener still full refuses.
    fn insert(&mut self, handle: String, mut entry: Prepared) -> Result<(), Status> {
        let now = Instant::now();
        let ttl = self.limits.idle_ttl;
        self.entries
            .retain(|_, e| now.saturating_duration_since(e.last_used) < ttl);
        let mut owned: Vec<(Instant, String)> = self
            .entries
            .iter()
            .filter(|(_, e)| e.owner == entry.owner)
            .map(|(h, e)| (e.last_used, h.clone()))
            .collect();
        if owned.len() >= self.limits.per_principal {
            owned.sort();
            let excess = owned.len() + 1 - self.limits.per_principal;
            for (_, handle) in owned.into_iter().take(excess) {
                self.entries.remove(&handle);
            }
        }
        if self.entries.len() >= self.limits.total {
            return Err(Status::resource_exhausted(format!(
                "too many open prepared statements on this listener ({}); close unused ones",
                self.limits.total
            )));
        }
        entry.last_used = now;
        self.entries.insert(handle, entry);
        Ok(())
    }

    /// The caller's own live statement, its idle clock reset. A foreign,
    /// unknown or idle-expired handle is NOT_FOUND; only an expired entry of
    /// the caller's own is dropped here.
    fn get_mut(
        &mut self,
        handle: &str,
        principal: &Option<String>,
    ) -> Result<&mut Prepared, Status> {
        let now = Instant::now();
        let state = match self.entries.get(handle) {
            Some(e) if e.owner != *principal => None,
            Some(e) => Some(self.expired(e, now)),
            None => None,
        };
        match state {
            Some(false) => {
                let entry = self
                    .entries
                    .get_mut(handle)
                    .ok_or_else(|| unknown_prepared(handle))?;
                entry.last_used = now;
                Ok(entry)
            }
            Some(true) => {
                self.entries.remove(handle);
                Err(unknown_prepared(handle))
            }
            None => Err(unknown_prepared(handle)),
        }
    }

    /// Close: removes the caller's own statement; anything else is a no-op.
    fn remove(&mut self, handle: &str, principal: &Option<String>) {
        if self
            .entries
            .get(handle)
            .is_some_and(|e| e.owner == *principal)
        {
            self.entries.remove(handle);
        }
    }

    /// Read-only classification for the request budget, taken before the
    /// caller is authenticated: it only picks a deadline, touches nothing,
    /// and the RPC itself then enforces ownership.
    fn peek_read_only(&self, handle: &str) -> bool {
        self.entries
            .get(handle)
            .is_some_and(|e| sql_is_read_only(&e.sql))
    }
}

/// Lifetime of a bearer token minted by a handshake. After this the client
/// must re-handshake; expired tokens are pruned lazily on the next RPC so the
/// token map cannot grow without bound across a long-lived server.
const TOKEN_TTL: Duration = Duration::from_secs(3600);

/// TTL for the per-RPC `Basic` verification cache. Deliberately much shorter
/// than handshake bearer tokens: this cache is the only thing standing
/// between an auth-file edit and a still-connecting browser, so a revoked
/// password stops working within a minute (one KDF per credential per
/// minute is noise; a one-hour revocation lag is not).
const BASIC_CACHE_TTL: Duration = Duration::from_secs(60);

/// A minted bearer token's bound identity and issue time.
struct TokenEntry {
    /// The authenticated principal (empty string when auth is disabled).
    user: String,
    issued: Instant,
}

/// Decode a `Basic` base64 payload into `(user, password)` (shared by the
/// Handshake RPC and the per-RPC header path).
fn decode_basic_credentials(b64: &str) -> Result<(String, String), Status> {
    let decoded = BASE64_ANY_PAD
        .decode(b64)
        .map_err(|_| Status::unauthenticated("Basic credentials are not valid base64"))?;
    let creds = String::from_utf8(decoded)
        .map_err(|_| Status::unauthenticated("Basic credentials are not valid UTF-8"))?;
    let (user, password) = creds
        .split_once(':')
        .ok_or_else(|| Status::unauthenticated("expected user:password credentials"))?;
    Ok((user.to_string(), password.to_string()))
}

/// Verify per-RPC `Basic` credentials, caching successes so the SCRAM
/// PBKDF2 (4096 iterations) runs once per credential per TTL window rather
/// than on every RPC. Failures are re-verified every time — a wrong
/// password never enters the cache, so brute force stays KDF-priced — and
/// additionally pay the same per-peer backoff as a failed pgwire SASL
/// exchange (applied BEFORE the KDF, like pgwire applies it before the
/// exchange; cache hits skip it, so authenticated traffic never sleeps).
async fn verify_basic_cached(
    b64: &str,
    auth: &Arc<dyn BasicAuthVerifier>,
    cache: &Mutex<HashMap<String, TokenEntry>>,
    throttle: &crate::ops::AuthThrottle,
    peer: Option<std::net::IpAddr>,
) -> Result<String, Status> {
    {
        // Hot path: one lock + one lookup. TTL is enforced on the fetched
        // entry only; expired strangers are pruned on the (rare) insert path
        // below, so per-RPC cost never grows with the number of principals.
        let store = cache.lock().expect("basic token lock");
        if let Some(entry) = store.get(b64) {
            if entry.issued.elapsed() < BASIC_CACHE_TTL {
                return Ok(entry.user.clone());
            }
        }
    }
    if let Some(delay) = peer.and_then(|ip| throttle.penalty(ip)) {
        tokio::time::sleep(delay).await;
    }
    // Account a malformed header (bad base64/UTF-8/no colon) as an auth
    // failure too: otherwise a flood of garbage `Basic` headers from a fresh
    // IP neither escalates the per-peer backoff nor shows in the failure
    // metric, since it returns before the KDF path that records both.
    let (user, password) = match decode_basic_credentials(b64) {
        Ok(creds) => creds,
        Err(e) => {
            if let Some(ip) = peer {
                throttle.record_failure(ip);
            }
            crate::metrics::metrics()
                .flight_auth_failures_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(e);
        }
    };
    // The 4096-iteration PBKDF2 is milliseconds of pure CPU: run it on the
    // blocking pool so a burst of cache misses cannot stall the executor
    // threads that are streaming everyone else's DoGet batches.
    let verified = {
        let auth = auth.clone();
        let user = user.clone();
        tokio::task::spawn_blocking(move || auth.verify_password(&user, &password))
            .await
            .map_err(|e| Status::internal(format!("auth verification task failed: {e}")))?
    };
    if !verified {
        if let Some(ip) = peer {
            throttle.record_failure(ip);
        }
        crate::metrics::metrics()
            .flight_auth_failures_total
            .fetch_add(1, Ordering::Relaxed);
        warn!(user, "flight per-RPC basic auth rejected (bad credentials)");
        return Err(Status::unauthenticated(format!(
            "password authentication failed for user \"{user}\""
        )));
    }
    // The insert path doubles as the success audit trail: exactly one line
    // per credential per cache window, never per RPC (a grep can still tie
    // a session's queries to its principal without log flooding).
    info!(user, "flight basic auth verified");
    let mut store = cache.lock().expect("basic token lock");
    let now = Instant::now();
    store.retain(|_, e| now.duration_since(e.issued) < BASIC_CACHE_TTL);
    store.insert(
        b64.to_string(),
        TokenEntry {
            user: user.clone(),
            issued: now,
        },
    );
    Ok(user)
}

struct FlightSqlServiceImpl {
    ctx: Arc<SessionContext>,
    engine: Arc<OverwriteEngine>,
    /// `Some` = basic-auth handshake required (--auth-file); `None` = permissive.
    auth: Option<Arc<dyn BasicAuthVerifier>>,
    /// ReBAC authorizer (--authz-file, managed add-on). `Some` = every data RPC
    /// is gated by the same policy the pgwire path enforces; `None` = open.
    authorizer: Option<SharedAuthorizer>,
    /// Namespace used to resolve unqualified table names in authorization.
    default_namespace: String,
    /// Bearer tokens issued by successful handshakes (per-boot, random) ->
    /// their bound identity and issue time (TTL-pruned on use).
    tokens: Mutex<HashMap<String, TokenEntry>>,
    /// Per-RPC `Basic` credentials already verified against the SCRAM store
    /// (keyed by the raw base64 credential string) -> identity + verify time.
    /// gRPC-web clients cannot run the bidirectional Handshake RPC, so they
    /// authenticate every call with a Basic header; this cache keeps the
    /// 4096-iteration PBKDF2 check off the per-RPC hot path (same TTL and
    /// pruning as handshake tokens). Failed attempts are never cached.
    basic_tokens: Mutex<HashMap<String, TokenEntry>>,
    /// Result-batch IPC compression (`--result-compression`): `Some(ZSTD)`
    /// by default; `None` serves uncompressed batches for clients whose
    /// arrow build lacks the zstd feature.
    ipc_compression: Option<arrow::ipc::CompressionType>,
    /// Per-peer failed-auth backoff — the same throttle (and constants) the
    /// pgwire listener applies before every SASL exchange, here consulted
    /// before handshake and per-RPC `Basic` verification so all three
    /// credential-guessing surfaces slow a brute-forcer identically.
    throttle: Arc<crate::ops::AuthThrottle>,
    /// Absolute deadline for read-only SQL, metadata, and safe binding RPCs.
    /// Writes use the deadline only while waiting for admission.
    statement_timeout: Option<Duration>,
    /// Complete encoded FlightData byte ceiling for finite DoGet results.
    max_result_bytes: Option<u64>,
    /// One permit per SQL/metadata operation, including writes and planning.
    rpc_limiter: Option<Arc<Admission>>,
    subscription_limiter: Arc<tokio::sync::Semaphore>,
    prepared: Mutex<PreparedStore>,
    sql_info: SqlInfoData,
    /// Buffered-write overlay source. `Some` only on the tail-api listener
    /// inside `icegres serve --tail-api-port` (the buffering compute is the
    /// only process holding the overlay state); `flight-serve` always runs
    /// with `None` and answers tail tickets with FAILED_PRECONDITION. Powers
    /// the open tail read API (tailapi.rs, docs/open-tail-protocol.md).
    write_buffer: Option<Arc<WriteBuffer>>,
    /// Read-only posture (the tail-api listener): every WRITE RPC is
    /// rejected, because a Flight write executed inside the serve process
    /// would bypass the pgwire BufferHook ordering fences. Reads (plain SQL
    /// and tail tickets) are served — on the tail-api listener they are
    /// union reads over the same providers the pgwire listener uses.
    read_only: bool,
    /// SQL-keyed plan cache plus the GetFlightInfo→DoGet plan stash.
    planner: FlightPlanner,
}

/// An optimized LOGICAL plan stashed for its paired one-shot DoGet. Only
/// plans that satisfy the plan cache's eligibility rules (plancache::analyze
/// — every scan a fresh, overlay-free `CachingTableProvider`; no volatile
/// expressions) are ever stashed, so default mode, overlay-bearing tables,
/// and time-travel/volatile statements always re-plan from SQL at DoGet.
/// DoGet builds the physical plan — which pins the scanned snapshot's file
/// list — only after re-validating every table's version, so it never
/// serves a stale read, and never executes a physical plan twice.
struct StashedPlan {
    plan: Arc<LogicalPlan>,
    created: Instant,
    /// Every table the plan scans, at the metadata version the plan was
    /// built against (plancache::analyze); re-validated when the plan is
    /// consumed.
    tables: Vec<(String, MetadataVersion)>,
}

/// What a plan-ticket handle is bound to: the SQL it was planned from and
/// the principal that was authorized for it (`None` when auth is
/// disabled). DoGet authorizes the ticket's SQL for the calling principal,
/// so the stashed plan it runs must be THAT SQL's plan, stashed for THAT
/// principal — see [`FlightPlanner::take_stashed`].
#[derive(PartialEq, Eq)]
struct StashOwner {
    sql: String,
    principal: Option<String>,
}

/// A Flight SQL statement after [`FlightSqlServiceImpl::check_sql`]: the
/// text (plan-cache key, logs) and the AST every gate inspected. Planning
/// and DML routing read `stmts`, never re-parse `sql`, so the statement
/// that runs is the statement that was authorized.
struct CheckedSql {
    sql: String,
    stmts: Vec<sqlparser::ast::Statement>,
    /// The planning state for the principal the statement was checked for:
    /// the session's state, seen through [`authz::ReadableCatalogList`]
    /// when an authorizer is configured, so metadata the statement
    /// enumerates (`information_schema`, `SHOW TABLES`) lists only what that
    /// principal may read. Every planning path plans through this state.
    state: SessionState,
}

impl CheckedSql {
    /// The single statement to plan, as a DataFusion statement. Multiple
    /// statements are refused exactly as `SessionContext::sql` refuses them.
    fn df_statement(&self) -> Result<datafusion::sql::parser::Statement, Status> {
        match self.stmts.as_slice() {
            [stmt] => Ok(datafusion::sql::parser::Statement::Statement(Box::new(
                stmt.clone(),
            ))),
            [] => Err(Status::invalid_argument(
                "planning failed: no SQL statements were provided in the query string",
            )),
            _ => Err(Status::invalid_argument(
                "planning failed: only a single SQL statement is supported per request",
            )),
        }
    }

    /// The UPDATE/DELETE this statement routes to the copy-on-write engine,
    /// if it is one (from the checked AST).
    fn single_dml(&self) -> Result<Option<(crate::overwrite::DmlStatement, &'static str)>, Status> {
        dml::single_dml(&self.stmts).map_err(|e| Status::invalid_argument(format!("{e:#}")))
    }
}

impl StashedPlan {
    /// Consume the one-shot plan iff it is still sound to execute: within
    /// [`STASH_TTL`] AND every planned table still at its plan-time version
    /// (`resolve` = [`plancache::current_version`] in production — the same
    /// validation a plan-cache hit performs). `None` = the caller re-plans
    /// (a miss, never an error).
    fn take_if_valid_with(self, resolve: impl Fn(&str) -> Option<MetadataVersion>) -> Option<Self> {
        (self.created.elapsed() < STASH_TTL
            && plancache::versions_current_with(&self.tables, resolve))
        .then_some(self)
    }

    fn take_if_valid(self) -> Option<Self> {
        self.take_if_valid_with(plancache::current_version)
    }
}

fn planning_failed(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(format!("planning failed: {e}"))
}

/// Flight SQL's planning front: the SQL-keyed reusable logical-plan cache
/// (the same machinery, key shape, and freshness/overlay eligibility rules
/// as pgwire's plancache.rs — only ever populated in freshness mode, since
/// default mode's `plan_cache_version` is `None` and `analyze` rejects every
/// table) and the one-shot stash that hands GetFlightInfo's plan to the
/// paired DoGet. Both hold optimized logical plans; every execution gets a
/// physical plan of its own (plancache.rs module docs).
struct FlightPlanner {
    plans: PlanCache,
    /// One-shot logical plans stashed by GetFlightInfo for the paired DoGet
    /// (the double-planning fix): the ticket carries `{handle, sql}` and
    /// DoGet consumes the stashed plan instead of re-planning the SQL; a
    /// miss (TTL expiry, table-version mismatch, eviction, retry, restart)
    /// degrades to a re-plan, never to an error. Each entry is bound to
    /// its [`StashOwner`] (see [`FlightPlanner::take_stashed`]).
    stash: Mutex<HashMap<String, (StashOwner, StashedPlan)>>,
}

impl FlightPlanner {
    fn from_env() -> Self {
        Self {
            plans: PlanCache::from_env(),
            stash: Mutex::new(HashMap::new()),
        }
    }

    /// Plan the checked statement to a ready-to-execute PHYSICAL plan via
    /// ONE `SessionState` snapshot, consulting the SQL-keyed plan cache
    /// first and feeding it on an eligible miss (identical rules to pgwire's
    /// plancache.rs: freshness mode only, versions validated before AND
    /// after planning, overlay-bearing/volatile/table-less shapes excluded).
    /// A miss plans the AST [`FlightSqlServiceImpl::check_sql`] gated
    /// (`statement_to_plan`), never the text again. `stage` names the
    /// `ICEGRES_QUERY_TIMING` record for the miss path; a hit records
    /// `plan_cache_hit`. The DoGet/execution path.
    async fn physical_plan(
        &self,
        checked: &CheckedSql,
        stage: &'static str,
    ) -> Result<Arc<dyn ExecutionPlan>, Status> {
        let timing = crate::timing::enabled();
        let t = timing.then(Instant::now);
        let state = &checked.state;
        // Keyed by the text: one string always parses (Postgres dialect) to
        // one AST, so the cached plan is this checked AST's plan.
        let key = PlanKey::from_state(state, checked.sql.clone());
        if let Some((logical, tables)) = self.plans.lookup(&key) {
            // A commit racing physical planning — or a cached plan that no
            // longer physical-plans — re-plans from the statement below.
            match plancache::physical_plan(state, &logical).await {
                Ok(plan) if plancache::versions_current(&tables) => {
                    if let Some(t) = t {
                        crate::timing::record("plan_cache_hit", t.elapsed());
                    }
                    return Ok(plan);
                }
                Ok(_) => {}
                Err(e) => {
                    debug!(error = %e, "cached Flight plan failed physical planning; re-planning");
                    self.plans.evict(&key, &logical);
                }
            }
        }
        let logical = state
            .statement_to_plan(checked.df_statement()?)
            .await
            .map_err(planning_failed)?;
        // Cacheability + versions BEFORE planning further …
        let tables_before = plancache::analyze(&logical);
        let optimized = state.optimize(&logical).map_err(planning_failed)?;
        let plan = plancache::physical_plan(state, &optimized)
            .await
            .map_err(planning_failed)?;
        // … and UNCHANGED after (a write/refresh racing the planning window
        // skips caching) — the same soundness dance as PlanCacheHook::run.
        if self.plans.is_enabled() {
            if let Ok(tables) = tables_before {
                if plancache::versions_current(&tables) && !tables.is_empty() {
                    self.plans.insert(key, Arc::new(optimized), tables);
                }
            }
        }
        if let Some(t) = t {
            crate::timing::record(stage, t.elapsed());
        }
        Ok(plan)
    }

    /// The GetFlightInfo/prepared-create planning pass: the statement's
    /// result schema, plus its optimized logical plan (as a ready
    /// [`StashedPlan`]) when — and only when — it is sound to pin for the
    /// paired DoGet (plancache eligibility: freshness mode, every scan a
    /// fresh overlay-free `CachingTableProvider`, no volatile expressions,
    /// versions unchanged across planning). No physical planning happens
    /// here: the schema comes from the logical plan (a SELECT's result
    /// schema does not depend on the data snapshot) and DoGet builds the
    /// physical plan it executes. Ineligible statements (default mode,
    /// overlay-bearing tables, time-travel/volatile shapes) get no stash
    /// entry and DoGet re-plans them, which is where default mode's per-scan
    /// catalog check lives.
    async fn plan_for_schema(
        &self,
        checked: &CheckedSql,
    ) -> Result<(SchemaRef, Option<StashedPlan>), Status> {
        let timing = crate::timing::enabled();
        let t = timing.then(Instant::now);
        let state = &checked.state;
        let key = PlanKey::from_state(state, checked.sql.clone());
        if let Some((plan, tables)) = self.plans.lookup(&key) {
            if let Some(t) = t {
                crate::timing::record("plan_cache_hit", t.elapsed());
            }
            let schema: SchemaRef = Arc::new(plan.schema().as_arrow().clone());
            let pinned = StashedPlan {
                plan,
                created: Instant::now(),
                tables,
            };
            return Ok((schema, Some(pinned)));
        }
        // The outer RPC already owns admission, including cache hits. Plan
        // the gated AST, never the text again.
        let logical = state
            .statement_to_plan(checked.df_statement()?)
            .await
            .map_err(planning_failed)?;
        let Ok(tables) = plancache::analyze(&logical) else {
            let schema: SchemaRef = Arc::new(logical.schema().as_arrow().clone());
            if let Some(t) = t {
                crate::timing::record("flight_info_plan", t.elapsed());
            }
            return Ok((schema, None));
        };
        let optimized = Arc::new(state.optimize(&logical).map_err(planning_failed)?);
        // Versions must be UNCHANGED across planning (a racing write/refresh
        // skips caching AND pinning) — the same soundness dance as
        // PlanCacheHook::run.
        let pin = plancache::versions_current(&tables);
        if pin && self.plans.is_enabled() && !tables.is_empty() {
            // Table-less plans are pinnable (nothing to go stale) but,
            // exactly like pgwire, not worth an LRU slot.
            self.plans.insert(key, optimized.clone(), tables.clone());
        }
        if let Some(t) = t {
            crate::timing::record("flight_info_plan", t.elapsed());
        }
        let schema: SchemaRef = Arc::new(optimized.schema().as_arrow().clone());
        Ok((
            schema,
            pin.then(|| StashedPlan {
                plan: optimized,
                created: Instant::now(),
                tables,
            }),
        ))
    }

    /// Stash a pin-eligible one-shot plan for its paired DoGet, bound to
    /// `owner` (the SQL it was planned from + the authorized principal);
    /// returns the ticket handle. Expired/overflow entries are pruned here
    /// so abandoned GetFlightInfos cannot grow the map without bound.
    fn stash_plan(&self, owner: StashOwner, entry: StashedPlan) -> String {
        let handle = uuid::Uuid::new_v4().to_string();
        let mut stash = self.stash.lock().expect("plan stash lock");
        stash.retain(|_, (_, e)| e.created.elapsed() < STASH_TTL);
        while stash.len() >= STASH_CAP {
            let Some(oldest) = stash
                .iter()
                .min_by_key(|(_, (_, e))| e.created)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            stash.remove(&oldest);
        }
        stash.insert(handle.clone(), (owner, entry));
        handle
    }

    /// Remove a stashed one-shot plan. `None` when the handle is unknown
    /// (already consumed, evicted, or from another process) AND when it was
    /// stashed for a different SQL text or a different principal. DoGet
    /// authorizes the ticket's SQL, so running any other plan under that
    /// authorization would serve whatever the handle's owner asked for. A
    /// foreign handle is answered exactly like an unknown one (the caller's
    /// own, authorized SQL is re-planned), so the reply never reveals that
    /// the handle exists, and the entry stays in place for its owner's
    /// DoGet. TTL and table versions are checked by [`Self::ticket_plan`].
    fn take_stashed(&self, handle: &str, owner: &StashOwner) -> Option<StashedPlan> {
        let mut stash = self.stash.lock().expect("plan stash lock");
        match stash.get(handle) {
            Some((bound, _)) if bound == owner => stash.remove(handle).map(|(_, e)| e),
            _ => None,
        }
    }

    /// The physical plan a DoGet executes: built from the `stashed` logical
    /// plan when it is still valid (TTL and table versions, re-checked
    /// after physical planning too), otherwise planned from the `checked`
    /// statement through the plan cache.
    async fn ticket_plan(
        &self,
        stashed: Option<StashedPlan>,
        checked: &CheckedSql,
    ) -> Result<Arc<dyn ExecutionPlan>, Status> {
        if let Some(stashed) = stashed.and_then(StashedPlan::take_if_valid) {
            let t = crate::timing::enabled().then(Instant::now);
            // A plan that no longer physical-plans is a miss like any other.
            if let Ok(plan) = plancache::physical_plan(&checked.state, &stashed.plan).await {
                if plancache::versions_current(&stashed.tables) {
                    if let Some(t) = t {
                        crate::timing::record("flight_doget_stash_hit", t.elapsed());
                    }
                    return Ok(plan);
                }
            }
        }
        // Miss (version mismatch/expired/evicted/retried/foreign ticket):
        // re-plan — via the reusable SQL-keyed cache in freshness mode, from
        // scratch otherwise.
        self.physical_plan(checked, "flight_doget_plan").await
    }
}

/// How long a stashed one-shot plan stays consumable. A GetFlightInfo→DoGet
/// (or prepare→execute) pair on a real client is milliseconds apart; the
/// TTL only bounds abandoned entries' memory — staleness is governed by the
/// per-table version re-validation in [`StashedPlan::take_if_valid`], so a
/// DoGet can never execute a plan whose tables moved, however young the
/// entry.
const STASH_TTL: Duration = Duration::from_secs(60);

/// Bound on abandoned stash entries (GetFlightInfo whose DoGet never came).
const STASH_CAP: usize = 512;

/// Marker + separators for a plan-carrying statement ticket:
/// `IGRESP1 \x1f handle \x1f sql`. A ticket without the marker is treated as
/// raw SQL (the pre-P1 format), so older tickets and hand-built ones keep
/// working.
const PLAN_TICKET_PREFIX: &str = "IGRESP1\x1f";

/// Encode a statement ticket carrying the one-shot plan handle AND the SQL
/// (the miss fallback: eviction/restart degrades to today's re-plan).
fn encode_plan_ticket(handle: &str, sql: &str) -> Vec<u8> {
    format!("{PLAN_TICKET_PREFIX}{handle}\x1f{sql}").into_bytes()
}

/// Decode a statement ticket: `(one-shot plan handle, sql)`. Tickets without
/// the marker are raw SQL.
fn decode_plan_ticket(bytes: &[u8]) -> Result<(Option<String>, String), Status> {
    let text = String::from_utf8(bytes.to_vec())
        .map_err(|e| Status::invalid_argument(format!("ticket is not utf-8: {e}")))?;
    match text.strip_prefix(PLAN_TICKET_PREFIX) {
        Some(rest) => match rest.split_once('\x1f') {
            Some((handle, sql)) => Ok((Some(handle.to_string()), sql.to_string())),
            None => Err(Status::invalid_argument("malformed icegres plan ticket")),
        },
        None => Ok((None, text)),
    }
}

impl FlightSqlServiceImpl {
    /// Enforce the bearer token on every RPC when auth is enabled and resolve
    /// it to the authenticated principal. Returns `None` when auth is disabled
    /// (no identity; authorization is also necessarily disabled in that case).
    async fn authorize<T>(&self, request: &Request<T>) -> Result<Option<String>, Status> {
        let Some(auth) = &self.auth else {
            return Ok(None);
        };
        let header = request
            .metadata()
            .get("authorization")
            .ok_or_else(|| {
                Status::unauthenticated(
                    "no authorization header; handshake first or send per-RPC Basic credentials",
                )
            })?
            .to_str()
            .map_err(|_| Status::unauthenticated("authorization header is not valid ASCII"))?;
        if let Some(token) = header.strip_prefix("Bearer ") {
            let mut store = self.tokens.lock().expect("token lock");
            let now = Instant::now();
            store.retain(|_, e| now.duration_since(e.issued) < TOKEN_TTL);
            return match store.get(token) {
                Some(entry) => Ok(Some(entry.user.clone())),
                None => Err(Status::unauthenticated("unknown or expired bearer token")),
            };
        }
        // Per-RPC Basic credentials: the only auth flow gRPC-web can carry
        // (Handshake is a bidirectional stream, absent from that protocol).
        // Native clients may use it too — it is how ADBC header-auth modes
        // behave against other Flight SQL servers.
        if let Some(b64) = header.strip_prefix("Basic ") {
            let ip = request.remote_addr().map(|a| a.ip());
            return verify_basic_cached(b64, auth, &self.basic_tokens, &self.throttle, ip)
                .await
                .map(Some);
        }
        Err(Status::unauthenticated(
            "expected 'Bearer <token>' or 'Basic <credentials>' authorization",
        ))
    }

    /// Parse `sql` ONCE with the Postgres dialect the pgwire path uses, gate
    /// the resulting AST, and hand that same AST back for planning.
    ///
    /// Every gate below (read-only, ReBAC, `--enforce-pk` routing) reads the
    /// AST, and every Flight execution path plans from the returned
    /// [`CheckedSql`] (`statement_to_plan`), never from the text again. Two
    /// parses of one string can disagree: under sqlparser's Generic dialect
    /// a `--` comment runs to `\n`, under PostgreSQL it also ends at a bare
    /// `\r`, so `SELECT a FROM allowed --x\r/*\nUNION ALL SELECT a FROM
    /// secret\n-- */` is a one-table read to the gate and a two-table read
    /// to a Generic re-parse. Planning the checked AST closes that class of
    /// gap for every dialect quirk, not just this one.
    ///
    /// ReBAC denies on the first failed (action, table) check — the exact
    /// enforcement `AuthzHook` applies on pgwire, so neither wire protocol
    /// can reach a table the principal is not granted.
    fn check_sql(&self, principal: &Option<String>, sql: &str) -> Result<CheckedSql, Status> {
        let stmts = Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .map_err(|e| Status::invalid_argument(format!("sql parse error: {e}")))?;
        let checked = CheckedSql {
            sql: sql.to_string(),
            stmts,
            state: self.planning_state(principal),
        };
        let stmts = &checked.stmts;

        // Read-only enforcement (--read-only): reject anything that is not a
        // pure read BEFORE authz and independently of whether authz is
        // configured. This is the single choke point every SQL entry funnels
        // through (query flow, prepared statements, DML-via-DoGet), so a write
        // that executes through the DoGet path — not just execute_update/DoPut
        // — is caught here too. `is_read_only` is fail-closed and
        // statement-form based (never string matching), so DDL (CREATE/CTAS,
        // ALTER, TRUNCATE) is refused here rather than left to the engine's
        // incidental non-support of it.
        if self.read_only {
            for stmt in stmts {
                if !authz::is_read_only(stmt) {
                    return Err(Status::permission_denied(
                        "this Flight endpoint is read-only (--read-only): only read \
                         statements (SELECT/SHOW/EXPLAIN) are permitted",
                    ));
                }
            }
        }

        // ReBAC before the constraint policy — the same order as the pgwire
        // hook chain (main.rs `query_hooks`): an ungranted principal gets the
        // permission denial and learns nothing about the constraint posture.
        if let Some(authorizer) = &self.authorizer {
            authz::check_namespace(&self.ctx, &self.default_namespace)
                .map_err(|e| Status::permission_denied(e.to_string()))?;
            let user = principal.as_deref().unwrap_or("");
            for stmt in stmts {
                Self::check_system_schema_reads(stmt, &self.default_namespace)?;
                match authorizer.authorize_sql(user, stmt, &self.default_namespace) {
                    authz::Decision::Allow => {}
                    authz::Decision::Unsupported(reason) => {
                        return Err(Status::permission_denied(reason))
                    }
                    authz::Decision::Deny { action, target } => {
                        return Err(Status::permission_denied(authz::deny_message(
                            user, action, &target,
                        )))
                    }
                }
            }
        }

        if self.engine.enforce_pk() {
            for stmt in stmts {
                authz::check_constraint_statement(stmt, &self.ctx, &self.default_namespace)
                    .map_err(|e| Status::permission_denied(e.to_string()))?;
            }
        }
        Ok(checked)
    }

    /// The state a statement checked for `principal` is planned with. With
    /// an authorizer, the session's catalogs are seen through
    /// [`authz::ReadableCatalogList`], so `information_schema` rows obey the
    /// same ReadData decision as [`Self::discoverable`] (GetTables). Open
    /// mode plans against the shared state, as before.
    fn planning_state(&self, principal: &Option<String>) -> SessionState {
        let state = self.ctx.state();
        let Some(authorizer) = &self.authorizer else {
            return state;
        };
        let view = authz::ReadableCatalogList::new(
            state.catalog_list().clone(),
            authorizer.clone(),
            principal.clone().unwrap_or_default(),
        );
        SessionStateBuilder::new_from_existing(state)
            .with_catalog_list(Arc::new(view))
            .build()
    }

    /// With an authorizer, the system-schema reads Flight cannot serve per
    /// principal. `pg_catalog`'s emulation enumerates the unfiltered
    /// catalogs, so it is refused outright (it exists only on the tail-api
    /// listener, which shares pgwire's session). `information_schema` is
    /// filtered for reads planned through [`Self::planning_state`], but a
    /// write runs through the write engine's own planning, so a write that
    /// reads it (`INSERT … SELECT … FROM information_schema.tables`) is
    /// refused rather than copying unfiltered names into a table.
    fn check_system_schema_reads(
        stmt: &sqlparser::ast::Statement,
        default_namespace: &str,
    ) -> Result<(), Status> {
        let schemas = authz::system_schema_reads(stmt, default_namespace)
            .map_err(|e| Status::permission_denied(e.to_string()))?;
        if schemas.iter().any(|s| s == "pg_catalog") {
            return Err(Status::permission_denied(
                "pg_catalog is not served over Flight SQL when authorization is \
                 enabled; use GetCatalogs/GetDbSchemas/GetTables or information_schema",
            ));
        }
        if !schemas.is_empty() && !authz::is_read_only(stmt) {
            return Err(Status::permission_denied(
                "a write cannot read information_schema over Flight SQL when \
                 authorization is enabled",
            ));
        }
        Ok(())
    }

    /// Gate a tail-API read (which carries no SQL statement) as a read on
    /// the target table — the same ReBAC decision a `SELECT` would get.
    fn check_read(
        &self,
        principal: &Option<String>,
        ident: &iceberg::TableIdent,
    ) -> Result<(), Status> {
        check_read_with(&self.authorizer, principal, ident)
    }

    /// Metadata discovery (GetCatalogs / GetDbSchemas / GetTables): the
    /// schemas of the served catalog and, in each, the tables the caller may
    /// list, both sorted. With an authorizer a table is listed only when the
    /// same ReadData decision a `SELECT` gets allows it, and a schema only
    /// when it holds such a table — so the metadata RPCs never reveal a
    /// name, or a table's columns, that a query would be refused on. Without
    /// an authorizer (open mode) everything is listed, as before.
    fn discoverable(&self, principal: &Option<String>) -> Vec<(String, Vec<String>)> {
        let Some(catalog) = self.ctx.catalog(CATALOG_NAME) else {
            return Vec::new();
        };
        let mut schema_names = catalog.schema_names();
        schema_names.sort();
        let mut out = Vec::with_capacity(schema_names.len());
        for schema_name in schema_names {
            let Some(schema) = catalog.schema(&schema_name) else {
                continue;
            };
            let mut tables = schema.table_names();
            if let Some(authorizer) = &self.authorizer {
                let user = principal.as_deref().unwrap_or("");
                tables.retain(|table| {
                    authz::may_read(authorizer.as_ref(), user, &schema_name, table)
                });
                if tables.is_empty() {
                    continue;
                }
            }
            tables.sort();
            out.push((schema_name, tables));
        }
        out
    }

    /// Gate a bulk-ingest append (which carries no SQL statement) as a write on
    /// the target table.
    fn check_write(
        &self,
        principal: &Option<String>,
        namespace: &str,
        table: &str,
    ) -> Result<(), Status> {
        let Some(authorizer) = &self.authorizer else {
            return Ok(());
        };
        let user = principal.as_deref().unwrap_or("");
        let target = TableRef {
            namespace: namespace.to_string(),
            table: table.to_string(),
        };
        decision_status(
            user,
            authorizer.check(user, AuthzAction::WriteData, &target),
        )
    }

    /// Plan the checked statement to a DataFrame — `SessionContext::sql`
    /// minus its own parse: the AST `check_sql` gated is the AST planned.
    /// A SET/RESET, which DataFusion would apply to the context every
    /// request shares, is refused before it executes (session_set.rs).
    async fn plan(&self, checked: &CheckedSql) -> Result<DataFrame, Status> {
        let logical = checked
            .state
            .statement_to_plan(checked.df_statement()?)
            .await
            .map_err(|e| Status::invalid_argument(format!("planning failed: {e}")))?;
        if let Some(reason) = crate::session_set::refuses_flight_statement(&logical) {
            return Err(Status::unimplemented(reason));
        }
        self.ctx
            .execute_logical_plan(logical)
            .await
            .map_err(|e| Status::invalid_argument(format!("planning failed: {e}")))
    }

    /// Execute without collecting the result, including diagnostic timing mode.
    /// The outer RPC guard owns admission and the original deadline.
    async fn plan_to_stream(&self, plan: Arc<dyn ExecutionPlan>) -> Result<DoGetStream, Status> {
        let task_ctx = self.ctx.task_ctx();
        let schema = plan.schema();
        let stream = datafusion::physical_plan::execute_stream(plan, task_ctx)
            .map_err(|e| Status::internal(format!("execution failed: {e}")))?;
        let flight = FlightDataEncoderBuilder::new()
            .with_options(flight_ipc_options(self.ipc_compression))
            .with_schema(schema)
            .build(stream.map_err(|e| FlightError::ExternalError(Box::new(e))))
            .map_err(Status::from);
        Ok(Box::pin(flight))
    }

    /// Reject writes on a read-only listener. Two listeners set `read_only`:
    /// the tail-api port inside `icegres serve` (a Flight write there would
    /// bypass the pgwire BufferHook ordering fences), and any `flight-serve
    /// --read-only`. SQL-bearing writes are already caught earlier by
    /// `check_sql`; this guards the no-SQL bulk-ingest path (`DoPut` ingest).
    fn reject_if_read_only(&self) -> Result<(), Status> {
        if self.read_only {
            return Err(Status::permission_denied(
                "this Flight endpoint is read-only; INSERT/UPDATE/DELETE and \
                 bulk ingest are not permitted here",
            ));
        }
        Ok(())
    }

    /// UPDATE/DELETE arriving through the QUERY flow (ADBC `cursor.execute`
    /// runs everything as ExecuteQuery → GetFlightInfo/DoGet): execute
    /// through the copy-on-write engine and answer with a DataFusion-style
    /// one-row `count` batch — DataFusion itself plans these but cannot
    /// execute them (its Iceberg providers are append-only).
    async fn dml_via_doget(&self, checked: &CheckedSql) -> Result<Option<DoGetStream>, Status> {
        if self.enforced_insert(checked) {
            let rows = self.execute_update(checked, None).await?;
            return self.count_stream(rows).await.map(Some);
        }
        let Some((stmt, _tag)) = checked.single_dml()? else {
            return Ok(None);
        };
        self.reject_if_read_only()?;
        let outcome = self.engine.execute(&stmt).await.map_err(engine_status)?;
        let batch = RecordBatch::try_new(
            Arc::new(count_schema()),
            vec![Arc::new(UInt64Array::from(vec![outcome.rows]))],
        )
        .map_err(|e| Status::internal(format!("count batch failed: {e}")))?;
        Ok(Some(Self::batch_to_stream(batch)))
    }

    /// Execute a planned DataFrame into a DoGet Arrow stream.
    async fn df_to_stream(&self, df: DataFrame) -> Result<DoGetStream, Status> {
        let stream = df
            .execute_stream()
            .await
            .map_err(|e| Status::internal(format!("execution failed: {e}")))?;
        let schema = stream.schema();
        let flight = FlightDataEncoderBuilder::new()
            .with_options(flight_ipc_options(self.ipc_compression))
            .with_schema(schema)
            .build(stream.map_err(|e| FlightError::ExternalError(Box::new(e))))
            .map_err(Status::from);
        Ok(Box::pin(flight))
    }

    async fn admit(&self, started: Instant) -> Result<RpcLease, Status> {
        match &self.rpc_limiter {
            Some(admission) => admission.acquire(started).await,
            None => Ok(RpcLease::new(None, started)),
        }
    }

    fn prepared_is_read_only(&self, handle: &[u8]) -> bool {
        std::str::from_utf8(handle)
            .ok()
            .and_then(|h| {
                self.prepared
                    .lock()
                    .ok()
                    .map(|store| store.peek_read_only(h))
            })
            .unwrap_or(false)
    }

    fn guard_response(
        &self,
        response: Response<DoGetStream>,
        budget: RequestBudget,
        lease: RpcLease,
    ) -> Response<DoGetStream> {
        let (metadata, inner, extensions) = response.into_parts();
        Response::from_parts(
            metadata,
            Box::pin(GuardedStream::new(
                inner,
                budget,
                self.max_result_bytes,
                lease,
            )),
            extensions,
        )
    }

    /// One-batch DoGet stream (metadata responses).
    fn batch_to_stream(batch: RecordBatch) -> DoGetStream {
        let schema = batch.schema();
        let flight = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(stream::iter([Ok(batch)]))
            .map_err(Status::from);
        Box::pin(flight)
    }

    /// FlightInfo with `schema`, whose single endpoint's ticket is the
    /// encoded command message itself (do_get re-dispatches on it).
    fn make_info(
        schema: &Schema,
        ticket: impl ProstMessageExt,
        descriptor: FlightDescriptor,
    ) -> Result<FlightInfo, Status> {
        let endpoint = FlightEndpoint::new().with_ticket(Ticket {
            ticket: ticket.as_any().encode_to_vec().into(),
        });
        Ok(FlightInfo::new()
            .try_with_schema(schema)
            .map_err(|e| Status::internal(format!("schema encode failed: {e}")))?
            .with_endpoint(endpoint)
            .with_descriptor(descriptor))
    }

    /// Whether `--enforce-pk` routes this statement through the
    /// constraint-checked INSERT path (read from the checked AST).
    fn enforced_insert(&self, checked: &CheckedSql) -> bool {
        self.engine.enforce_pk()
            && matches!(
                checked.stmts.as_slice(),
                [sqlparser::ast::Statement::Insert(_)]
            )
    }

    async fn count_stream(&self, rows: i64) -> Result<DoGetStream, Status> {
        let batch = RecordBatch::try_new(
            Arc::new(count_schema()),
            vec![Arc::new(UInt64Array::from(vec![rows as u64]))],
        )
        .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Self::batch_to_stream(batch))
    }

    /// Execute a non-query statement (INSERT / UPDATE / DELETE) and return
    /// the affected-row count. UPDATE/DELETE go through the SAME translation
    /// and copy-on-write engine as the pgwire DmlHook (identical scope rules
    /// and sqlstate-typed errors); everything else executes through the
    /// session context (INSERT = iceberg-datafusion append, one commit).
    async fn execute_update(
        &self,
        checked: &CheckedSql,
        params: Option<ParamValues>,
    ) -> Result<i64, Status> {
        self.reject_if_read_only()?;
        if let Some((stmt, _tag)) = checked.single_dml()? {
            if params.is_some() {
                return Err(Status::unimplemented(
                    "parameterized UPDATE/DELETE ($n bind values) is not supported; \
                     inline the values",
                ));
            }
            let outcome = self.engine.execute(&stmt).await.map_err(engine_status)?;
            return Ok(outcome.rows as i64);
        }
        if self.enforced_insert(checked) {
            let stmt = &checked.stmts[0];
            let ident = crate::txn::insert_target(stmt).map_err(engine_status)?;
            let table = self
                .engine
                .catalog()
                .load_table(&ident)
                .await
                .map_err(|e| Status::internal(format!("failed to load INSERT target: {e}")))?;
            let (planned_ident, batches) =
                crate::txn::plan_insert_rows(&self.ctx, stmt, params.as_ref())
                    .await
                    .map_err(engine_status)?;
            if planned_ident != ident {
                return Err(Status::internal(
                    "INSERT target resolution changed while planning",
                ));
            }
            let outcome = self
                .engine
                .insert_enforced(&ident, batches, Some(table))
                .await
                .map_err(engine_status)?;
            return Ok(outcome.rows as i64);
        }
        let mut df = self.plan(checked).await?;
        if let Some(pv) = params {
            df = df
                .with_param_values(pv)
                .map_err(|e| Status::invalid_argument(format!("parameter binding failed: {e}")))?;
        }
        let batches = df
            .collect()
            .await
            .map_err(|e| Status::internal(format!("execution failed: {e}")))?;
        Ok(count_from_batches(&batches))
    }
}

/// The ReadData ReBAC check behind [`FlightSqlServiceImpl::check_read`],
/// free-standing so the Tables discovery filter (do_get_fallback) is
/// unit-testable: TailSnapshot/TailSubscribe deny with this exact decision,
/// and discovery filters with it, so a denied principal sees the table in
/// neither discovery nor data.
fn check_read_with(
    authorizer: &Option<SharedAuthorizer>,
    principal: &Option<String>,
    ident: &iceberg::TableIdent,
) -> Result<(), Status> {
    let Some(authorizer) = authorizer else {
        return Ok(());
    };
    let user = principal.as_deref().unwrap_or("");
    let target = TableRef {
        namespace: ident.namespace().clone().inner().join("."),
        table: ident.name().to_string(),
    };
    decision_status(user, authorizer.check(user, AuthzAction::ReadData, &target))
}

fn decision_status(user: &str, decision: authz::Decision) -> Result<(), Status> {
    match decision {
        authz::Decision::Allow => Ok(()),
        authz::Decision::Unsupported(reason) => Err(Status::permission_denied(reason)),
        authz::Decision::Deny { action, target } => Err(Status::permission_denied(
            authz::deny_message(user, action, &target),
        )),
    }
}

/// Map engine errors preserving the DML hook's typed semantics: constraint
/// violations surface as invalid-argument (sqlstate in the message), commit
/// conflicts as aborted (retryable), the rest as internal.
fn engine_status(e: anyhow::Error) -> Status {
    if let Some(v) = e.downcast_ref::<ConstraintViolation>() {
        Status::invalid_argument(format!("{}: {}", v.sqlstate, v.message))
    } else if let Some(c) = e.downcast_ref::<crate::overwrite::CommitUnknown>() {
        Status::unknown(format!("40003: {}", c.message))
    } else if let Some(c) = e.downcast_ref::<CommitConflict>() {
        Status::aborted(format!("40001: {}", c.message))
    } else {
        Status::internal(format!("{e:#}"))
    }
}

/// Affected-row count from a DML plan's result (DataFusion insert/DML plans
/// return a single batch with a `count` UInt64 column).
fn count_from_batches(batches: &[RecordBatch]) -> i64 {
    for batch in batches {
        if let Some(col) = batch.column_by_name("count") {
            if let Some(arr) = col.as_any().downcast_ref::<UInt64Array>() {
                if !arr.is_empty() {
                    return arr.value(0) as i64;
                }
            }
        }
    }
    0
}

/// IPC-encode an Arrow schema (dataset/parameter schema bytes of
/// `ActionCreatePreparedStatementResult`).
fn encode_schema(schema: &Schema) -> Result<prost::bytes::Bytes, Status> {
    let message: IpcMessage = SchemaAsIpc::new(schema, &IpcWriteOptions::default())
        .try_into()
        .map_err(|e| Status::internal(format!("schema encode failed: {e}")))?;
    Ok(message.0)
}

/// Decode the DoPut Arrow stream into record batches (fully buffered). Used by
/// the prepared-statement param-binding paths, where the payload is small
/// (bound parameter rows), not a bulk data upload.
async fn decode_put_stream(stream: PeekableFlightDataStream) -> Result<Vec<RecordBatch>, Status> {
    // into_peekable(), NOT into_inner(): the do_put dispatcher has already
    // peeked the first message (it carries the descriptor AND the schema),
    // and into_inner() would silently drop it.
    FlightRecordBatchStream::new_from_flight_data(stream.into_peekable().map_err(FlightError::from))
        .try_collect::<Vec<_>>()
        .await
        .map_err(|e| Status::invalid_argument(format!("cannot decode bound Arrow data: {e}")))
}

/// Decode the DoPut Arrow stream LAZILY: a batch stream that yields each
/// RecordBatch as it arrives off the wire, never collecting the whole upload.
/// This is what bulk ingest feeds into the streaming append so server memory
/// stays bounded regardless of ingest volume.
fn decode_put_stream_lazy(
    stream: PeekableFlightDataStream,
) -> impl futures::Stream<Item = anyhow::Result<RecordBatch>> {
    FlightRecordBatchStream::new_from_flight_data(stream.into_peekable().map_err(FlightError::from))
        .map(|r| r.map_err(|e| anyhow::anyhow!("cannot decode ingested Arrow data: {e}")))
}

/// Convert bound parameter batches into per-row `$1..$n` value sets.
fn batches_to_param_rows(batches: &[RecordBatch]) -> Result<Vec<Vec<ScalarValue>>, Status> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(batch.num_columns());
            for col in batch.columns() {
                values.push(ScalarValue::try_from_array(col, row).map_err(|e| {
                    Status::invalid_argument(format!("unsupported parameter value: {e}"))
                })?);
            }
            rows.push(values);
        }
    }
    Ok(rows)
}

/// SQL LIKE-style filter pattern (`%`, `_`) used by GetDbSchemas/GetTables.
fn like_match(pattern: &str, value: &str) -> bool {
    // Translate into a regex-free recursive matcher (patterns are tiny).
    fn rec(p: &[u8], v: &[u8]) -> bool {
        match p.first() {
            None => v.is_empty(),
            Some(b'%') => (0..=v.len()).any(|i| rec(&p[1..], &v[i..])),
            Some(b'_') => !v.is_empty() && rec(&p[1..], &v[1..]),
            Some(c) => v.first() == Some(c) && rec(&p[1..], &v[1..]),
        }
    }
    rec(pattern.as_bytes(), value.as_bytes())
}

/// Schema of the one-row `count` batch a DataFusion DML plan produces.
fn count_schema() -> Schema {
    Schema::new(vec![arrow::datatypes::Field::new(
        "count",
        arrow::datatypes::DataType::UInt64,
        false,
    )])
}

/// Flight SQL `CommandGetTableTypes` response schema (the metadata builder
/// for it is not exported by arrow-flight 57.3.3, so it is spelled out).
fn table_types_schema() -> Schema {
    Schema::new(vec![arrow::datatypes::Field::new(
        "table_type",
        arrow::datatypes::DataType::Utf8,
        false,
    )])
}

fn build_sql_info(read_only: bool) -> SqlInfoData {
    let mut builder = SqlInfoDataBuilder::new();
    builder.append(SqlInfo::FlightSqlServerName, "icegres");
    builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
    // Arrow IPC format version (Schema.fbs MetadataVersion V5).
    builder.append(SqlInfo::FlightSqlServerArrowVersion, "1.5");
    builder.append(SqlInfo::FlightSqlServerReadOnly, read_only);
    builder.append(SqlInfo::FlightSqlServerSql, true);
    builder.append(SqlInfo::FlightSqlServerSubstrait, false);
    builder.append(SqlInfo::FlightSqlServerTransaction, 0i32); // none
    builder.append(SqlInfo::FlightSqlServerCancel, false);
    // The killer feature: ADBC bulk ingest lands as one Iceberg commit.
    builder.append(SqlInfo::FlightSqlServerBulkIngestion, true);
    builder.append(SqlInfo::FlightSqlServerIngestTransactionsSupported, false);
    builder.append(SqlInfo::SqlIdentifierQuoteChar, "\"");
    builder.append(SqlInfo::SqlDdlCatalog, false);
    builder.append(SqlInfo::SqlDdlSchema, false);
    builder.append(SqlInfo::SqlDdlTable, false);
    builder.build().expect("static SqlInfo data must build")
}

#[tonic::async_trait]
impl FlightSqlService for FlightSqlServiceImpl {
    type FlightService = FlightSqlServiceImpl;

    /// Basic-auth handshake (only reachable flow the ADBC driver uses when
    /// username/password are set). Permissive mode accepts anything, like
    /// pgwire without --auth-file; enforcing mode verifies against the
    /// SCRAM verifier store and mints a per-boot bearer token.
    async fn do_handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<HandshakeStream>, Status> {
        // Authenticated principal bound to the minted token; empty when auth
        // is disabled (no identity, and authz is disabled too).
        let mut authenticated_user = String::new();
        if let Some(source) = &self.auth {
            let header = request
                .metadata()
                .get("authorization")
                .ok_or_else(|| Status::unauthenticated("authorization header not present"))?
                .to_str()
                .map_err(|_| Status::unauthenticated("authorization header not parsable"))?;
            let b64 = header.strip_prefix("Basic ").ok_or_else(|| {
                Status::unauthenticated(format!("only Basic auth is implemented, got {header:?}"))
            })?;
            // Same verification seam as the per-RPC Basic path: identical
            // per-peer backoff (audit #4), KDF off the executor, and a
            // shared success cache — the two credential surfaces cannot
            // drift in throttle or error behavior.
            let peer = request.remote_addr().map(|a| a.ip());
            let user =
                verify_basic_cached(b64, source, &self.basic_tokens, &self.throttle, peer).await?;
            // (verify_basic_cached already counts the failure metric + throttle.)
            info!(user, "flight handshake authenticated");
            authenticated_user = user;
        }
        let token = uuid::Uuid::new_v4().to_string();
        self.tokens.lock().expect("token lock").insert(
            token.clone(),
            TokenEntry {
                user: authenticated_user,
                issued: Instant::now(),
            },
        );
        let output: HandshakeStream = Box::pin(stream::iter([Ok(HandshakeResponse {
            protocol_version: 0,
            payload: token.clone().into_bytes().into(),
        })]));
        let mut response = Response::new(output);
        let bearer = format!("Bearer {token}");
        response.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str())
                .map_err(|_| Status::internal("token not header-safe"))?,
        );
        Ok(response)
    }

    // ------------------------------------------------------------------
    // Queries
    // ------------------------------------------------------------------

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = if sql_is_read_only(&query.query) {
            arrival
        } else {
            arrival.without_deadline()
        };
        let _lease = lease;
        budget
            .run(async {
                let principal = self.authorize(&request).await?;
                let checked = self.check_sql(&principal, &query.query)?;
                debug!(sql = %checked.sql, "GetFlightInfo(CommandStatementQuery)");
                // UPDATE/DELETE cannot physical-plan (append-only providers): keep
                // the historical shape — logical plan for the schema, raw-SQL ticket,
                // DoGet routes through the engine.
                if checked.single_dml()?.is_some() || self.enforced_insert(&checked) {
                    let df = self.plan(&checked).await?;
                    let schema = df.schema().as_arrow().clone();
                    let ticket = TicketStatementQuery {
                        statement_handle: checked.sql.into_bytes().into(),
                    };
                    return Ok(Response::new(Self::make_info(
                        &schema,
                        ticket,
                        request.into_inner(),
                    )?));
                }
                // Plan ONCE — to the optimized logical plan, stashed when it is
                // sound to pin (freshness-mode eligible; versions re-validated at
                // DoGet, which only adds physical planning) — and hand DoGet the
                // stash handle through the ticket, killing the historical double
                // planning (bench/COMPARISON.md caveat 4). The
                // SQL rides in the ticket as the miss fallback (version mismatch/
                // TTL/eviction/restart degrades to a re-plan); ineligible
                // statements (default mode, overlays, volatile shapes) get a
                // raw-SQL ticket so DoGet always re-plans them against fresh state.
                let (schema, pinned) = self.planner.plan_for_schema(&checked).await?;
                let statement_handle = match pinned {
                    Some(entry) => {
                        let owner = StashOwner {
                            sql: checked.sql.clone(),
                            principal,
                        };
                        encode_plan_ticket(&self.planner.stash_plan(owner, entry), &checked.sql)
                            .into()
                    }
                    None => checked.sql.into_bytes().into(),
                };
                let ticket = TicketStatementQuery { statement_handle };
                Ok(Response::new(Self::make_info(
                    &schema,
                    ticket,
                    request.into_inner(),
                )?))
            })
            .await
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self::FlightService as FlightService>::DoGetStream>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = if decode_plan_ticket(&ticket.statement_handle)
            .is_ok_and(|(_, sql)| sql_is_read_only(&sql))
        {
            arrival
        } else {
            arrival.without_deadline()
        };
        let response = budget
            .run(async {
                let principal = self.authorize(&request).await?;
                let (handle, sql) = decode_plan_ticket(&ticket.statement_handle)?;
                // Authorization stays per-RPC: the ticket's SQL is re-checked even
                // when the plan itself comes from the stash.
                let checked = self.check_sql(&principal, &sql)?;
                debug!(%sql, "DoGet(TicketStatementQuery)");
                if let Some(stream) = self.dml_via_doget(&checked).await? {
                    return Ok(Response::new(stream));
                }
                // One-shot stash hit: physical-plan the logical plan GetFlightInfo
                // already built — only if it was stashed for THIS SQL and THIS
                // principal, and after every table's current version re-validated
                // against the plan-time set; otherwise re-plan the checked statement.
                let owner = StashOwner {
                    sql: checked.sql.clone(),
                    principal,
                };
                let stashed = handle
                    .as_deref()
                    .and_then(|h| self.planner.take_stashed(h, &owner));
                let plan = self.planner.ticket_plan(stashed, &checked).await?;
                Ok(Response::new(self.plan_to_stream(plan).await?))
            })
            .await?;
        Ok(self.guard_response(response, budget, lease))
    }

    // ------------------------------------------------------------------
    // Prepared statements (ADBC parameterized queries)
    // ------------------------------------------------------------------

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = if sql_is_read_only(&query.query) {
            arrival
        } else {
            arrival.without_deadline()
        };
        let _lease = lease;
        budget
            .run(async {
                let principal = self.authorize(&request).await?;
                let checked = self.check_sql(&principal, &query.query)?;
                debug!(sql = %checked.sql, "CreatePreparedStatement");
                // Plan for the dataset schema; a plan with untyped `$n` placeholders
                // that DataFusion cannot infer still yields a schema for SELECTs.
                // For plain (non-DML) statements, ALSO try to physical-plan now so
                // the paired zero-params DoGet executes instead of re-planning
                // (ADBC's dbapi prepares EVERY statement, so this is the hot path).
                // DML and placeholder-bearing statements cannot physical-plan here;
                // they keep the logical-only schema pass.
                let is_dml = checked.single_dml()?.is_some() || self.enforced_insert(&checked);
                let (schema_ref, plan): (SchemaRef, Option<StashedPlan>) = if is_dml {
                    let df = self.plan(&checked).await?;
                    (Arc::new(df.schema().as_arrow().clone()), None)
                } else {
                    // Pins the create-time plan only when it is version-validatable
                    // (freshness-mode eligible); otherwise DoGet re-plans against
                    // fresh state. A statement plan_for_schema cannot plan at all
                    // falls back to the upstream logical pass for the schema.
                    match self.planner.plan_for_schema(&checked).await {
                        Ok((schema, pinned)) => (schema, pinned),
                        Err(_) => {
                            let df = self.plan(&checked).await?;
                            (Arc::new(df.schema().as_arrow().clone()), None)
                        }
                    }
                };
                let dataset_schema = encode_schema(&schema_ref)?;
                // Parameter types are not inferred (DataFusion resolves them at bind
                // time); advertise an empty parameter schema.
                let parameter_schema = encode_schema(&Schema::empty())?;
                let handle = uuid::Uuid::new_v4().to_string();
                self.prepared.lock().expect("prepared lock").insert(
                    handle.clone(),
                    Prepared {
                        owner: principal,
                        last_used: Instant::now(),
                        sql: checked.sql,
                        params: Vec::new(),
                        schema: schema_ref,
                        plan,
                    },
                )?;
                Ok(ActionCreatePreparedStatementResult {
                    prepared_statement_handle: handle.into_bytes().into(),
                    dataset_schema,
                    parameter_schema,
                })
            })
            .await
    }

    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<(), Status> {
        let principal = self.authorize(&request).await?;
        let handle = String::from_utf8(query.prepared_statement_handle.to_vec())
            .map_err(|_| Status::invalid_argument("invalid prepared statement handle"))?;
        // Only the owner's close removes it; otherwise a no-op, as for an
        // unknown handle.
        self.prepared
            .lock()
            .expect("prepared lock")
            .remove(&handle, &principal);
        Ok(())
    }

    async fn do_put_prepared_statement_query(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<DoPutPreparedStatementResult, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let _lease = lease;
        budget
            .run(async {
                let principal = self.authorize(&request).await?;
                let handle = String::from_utf8(query.prepared_statement_handle.to_vec())
                    .map_err(|_| Status::invalid_argument("invalid prepared statement handle"))?;
                let batches = decode_put_stream(request.into_inner()).await?;
                let rows = batches_to_param_rows(&batches)?;
                let mut prepared = self.prepared.lock().expect("prepared lock");
                prepared.get_mut(&handle, &principal)?.params = rows;
                Ok(DoPutPreparedStatementResult {
                    prepared_statement_handle: Some(query.prepared_statement_handle),
                })
            })
            .await
    }

    async fn get_flight_info_prepared_statement(
        &self,
        cmd: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let _lease = lease;
        budget
            .run(async {
                let principal = self.authorize(&request).await?;
                let handle = String::from_utf8(cmd.prepared_statement_handle.to_vec())
                    .map_err(|_| Status::invalid_argument("invalid prepared statement handle"))?;
                // Answer from the schema captured at create time — no second plan pass.
                let schema = {
                    let mut prepared = self.prepared.lock().expect("prepared lock");
                    prepared.get_mut(&handle, &principal)?.schema.clone()
                };
                Ok(Response::new(Self::make_info(
                    &schema,
                    cmd,
                    request.into_inner(),
                )?))
            })
            .await
    }

    async fn do_get_prepared_statement(
        &self,
        cmd: CommandPreparedStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self::FlightService as FlightService>::DoGetStream>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = if self.prepared_is_read_only(&cmd.prepared_statement_handle) {
            arrival
        } else {
            arrival.without_deadline()
        };
        let response = budget
            .run(async {
                let principal = self.authorize(&request).await?;
                let handle = String::from_utf8(cmd.prepared_statement_handle.to_vec())
                    .map_err(|_| Status::invalid_argument("invalid prepared statement handle"))?;
                let (sql, params, stashed) = {
                    let mut prepared = self.prepared.lock().expect("prepared lock");
                    let entry = prepared.get_mut(&handle, &principal)?;
                    // The create-time logical plan is consumed ONE-SHOT (a second
                    // execute of the same handle re-plans for a fresh snapshot).
                    (entry.sql.clone(), entry.params.clone(), entry.plan.take())
                };
                // Re-checked per execute (grants may have changed since create, and
                // the executing principal is the one authorized); the AST checked
                // here is the one planned below.
                let checked = self.check_sql(&principal, &sql)?;
                debug!(%sql, bound_rows = params.len(), "DoGet(CommandPreparedStatementQuery)");
                if self.enforced_insert(&checked) && !params.is_empty() {
                    if params.len() != 1 {
                        return Err(Status::unimplemented(
                            "bind one parameter row to a query INSERT",
                        ));
                    }
                    let rows = self
                        .execute_update(
                            &checked,
                            Some(ParamValues::from(
                                params.into_iter().next().expect("one row"),
                            )),
                        )
                        .await?;
                    return Ok(Response::new(self.count_stream(rows).await?));
                }
                // ADBC's dbapi prepares EVERY statement, so UPDATE/DELETE arrive
                // here too: same engine routing as the plain-statement flow.
                if params.is_empty() {
                    if let Some(stream) = self.dml_via_doget(&checked).await? {
                        return Ok(Response::new(stream));
                    }
                    // Zero-params SELECT: execute the plan built at create time
                    // (the double-planning fix) — only if every planned table is
                    // still at its plan-time version; a mismatch or TTL expiry
                    // re-plans instead.
                    let plan = self.planner.ticket_plan(stashed, &checked).await?;
                    return Ok(Response::new(self.plan_to_stream(plan).await?));
                } else if checked.single_dml()?.is_some() {
                    return Err(Status::unimplemented(
                        "parameterized UPDATE/DELETE ($n bind values) is not supported; \
                     inline the values",
                    ));
                }
                let mut df = self.plan(&checked).await?;
                match params.len() {
                    0 => {}
                    1 => {
                        df = df
                            .with_param_values(ParamValues::from(
                                params.into_iter().next().expect("one row"),
                            ))
                            .map_err(|e| {
                                Status::invalid_argument(format!("parameter binding failed: {e}"))
                            })?;
                    }
                    n => {
                        return Err(Status::unimplemented(format!(
                            "binding {n} parameter rows to a query is not supported (bind one row)"
                        )))
                    }
                }
                Ok(Response::new(self.df_to_stream(df).await?))
            })
            .await?;
        Ok(self.guard_response(response, budget, lease))
    }

    async fn do_put_prepared_statement_update(
        &self,
        query: CommandPreparedStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival.without_deadline();
        let _lease = lease;
        budget
            .run(async {
                let principal = self.authorize(&request).await?;
                let handle = String::from_utf8(query.prepared_statement_handle.to_vec())
                    .map_err(|_| Status::invalid_argument("invalid prepared statement handle"))?;
                let sql = {
                    let mut prepared = self.prepared.lock().expect("prepared lock");
                    prepared.get_mut(&handle, &principal)?.sql.clone()
                };
                let checked = self.check_sql(&principal, &sql)?;
                let batches = decode_put_stream(request.into_inner()).await?;
                let rows = batches_to_param_rows(&batches)?;
                debug!(%sql, bound_rows = rows.len(), "DoPut(CommandPreparedStatementUpdate)");
                if rows.is_empty() {
                    return self.execute_update(&checked, None).await;
                }
                // One execution (= one Iceberg commit) per bound row: correct but
                // slow for bulk data — that is exactly what CommandStatementIngest
                // (adbc_ingest) exists for, and the docs/bench say so.
                let mut affected = 0i64;
                for row in rows {
                    affected += self
                        .execute_update(&checked, Some(ParamValues::from(row)))
                        .await?;
                }
                Ok(affected)
            })
            .await
    }

    // ------------------------------------------------------------------
    // DML + bulk ingest
    // ------------------------------------------------------------------

    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival.without_deadline();
        let _lease = lease;
        budget
            .run(async {
                let principal = self.authorize(&request).await?;
                if ticket.transaction_id.is_some() {
                    return Err(Status::unimplemented(
                        "Flight SQL transactions are not supported",
                    ));
                }
                let checked = self.check_sql(&principal, &ticket.query)?;
                debug!(sql = %checked.sql, "DoPut(CommandStatementUpdate)");
                self.execute_update(&checked, None).await
            })
            .await
    }

    async fn do_put_statement_ingest(
        &self,
        ticket: CommandStatementIngest,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival.without_deadline();
        let _lease = lease;
        budget
            .run(async {
                let principal = self.authorize(&request).await?;
                self.reject_if_read_only()?;
                if ticket.transaction_id.is_some() {
                    return Err(Status::unimplemented(
                        "ingest transactions are not supported",
                    ));
                }
                if ticket.temporary {
                    return Err(Status::unimplemented(
                        "temporary-table ingest is not supported",
                    ));
                }
                if let Some(catalog) = &ticket.catalog {
                    if catalog != CATALOG_NAME {
                        return Err(Status::not_found(format!(
                            "unknown catalog {catalog:?} (only {CATALOG_NAME:?} is served)"
                        )));
                    }
                }
                let namespace = ticket
                    .schema
                    .clone()
                    .unwrap_or_else(|| DEFAULT_SCHEMA.to_string());
                let table = ticket.table.clone();
                self.check_write(&principal, &namespace, &table)?;

                // Scope: append into an EXISTING Iceberg table (ADBC mode="append").
                // mode="create"/"replace" would need DDL through the REST catalog —
                // rejected loudly rather than half-implemented.
                let exists = self
                    .ctx
                    .catalog(CATALOG_NAME)
                    .and_then(|c| c.schema(&namespace))
                    .is_some_and(|s| s.table_exist(&table));
                if !exists {
                    return Err(Status::not_found(format!(
                    "table {namespace}.{table} does not exist; icegres bulk ingest appends into \
                     existing tables only (ADBC mode=\"append\"; create the table first)"
                )));
                }
                if let Some(opts) = &ticket.table_definition_options {
                    if opts.if_exists() == TableExistsOption::Replace {
                        return Err(Status::unimplemented(
                            "ingest mode \"replace\" is not supported (append only)",
                        ));
                    }
                    if opts.if_exists() == TableExistsOption::Fail
                        && opts.if_not_exist() == TableNotExistOption::Create
                    {
                        return Err(Status::already_exists(format!(
                            "table {namespace}.{table} already exists (ADBC mode=\"create\"); \
                         use mode=\"append\""
                        )));
                    }
                }

                // Stream the upload straight into a rolling Parquet writer and commit
                // it as ONE fast-append: peak memory is bounded by the writer's target
                // file size, NOT the ingest volume. (The prior path collected every
                // batch into a Vec and re-held it in a MemTable through the INSERT, so
                // a large upload was resident in full.) Same one-commit atomicity.
                let ident = iceberg::TableIdent::from_strs([namespace.as_str(), table.as_str()])
                    .map_err(|e| Status::invalid_argument(format!("bad table identifier: {e}")))?;
                let batch_stream = decode_put_stream_lazy(request.into_inner());
                let outcome = self
                    .engine
                    .append_stream(&ident, batch_stream)
                    .await
                    .map_err(engine_status)?;
                info!(
                    table = %format!("{namespace}.{table}"),
                    rows = outcome.rows,
                    snapshot_id = ?outcome.snapshot_id,
                    "DoPut(CommandStatementIngest): streamed append committed as one Iceberg commit"
                );
                Ok(outcome.rows as i64)
            })
            .await
    }

    // ------------------------------------------------------------------
    // Catalog metadata (ADBC get_objects)
    // ------------------------------------------------------------------

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let _lease = lease;
        budget
            .run(async {
                self.authorize(&request).await?;
                let schema = GetCatalogsBuilder::new().schema();
                Ok(Response::new(Self::make_info(
                    &schema,
                    query,
                    request.into_inner(),
                )?))
            })
            .await
    }

    async fn do_get_catalogs(
        &self,
        _query: CommandGetCatalogs,
        request: Request<Ticket>,
    ) -> Result<Response<<Self::FlightService as FlightService>::DoGetStream>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let response = budget
            .run(async {
                let principal = self.authorize(&request).await?;
                let mut builder = GetCatalogsBuilder::new();
                // Under ReBAC a caller who may read nothing sees no catalog.
                if self.authorizer.is_none() || !self.discoverable(&principal).is_empty() {
                    builder.append(CATALOG_NAME);
                }
                let batch = builder
                    .build()
                    .map_err(|e| Status::internal(format!("catalogs batch failed: {e}")))?;
                Ok(Response::new(Self::batch_to_stream(batch)))
            })
            .await?;
        Ok(self.guard_response(response, budget, lease))
    }

    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let _lease = lease;
        budget
            .run(async {
                self.authorize(&request).await?;
                let schema = GetDbSchemasBuilder::new(None::<String>, None::<String>).schema();
                Ok(Response::new(Self::make_info(
                    &schema,
                    query,
                    request.into_inner(),
                )?))
            })
            .await
    }

    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<Ticket>,
    ) -> Result<Response<<Self::FlightService as FlightService>::DoGetStream>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let response = budget
            .run(async {
                let principal = self.authorize(&request).await?;
                let mut builder = GetDbSchemasBuilder::new(
                    query.catalog.clone(),
                    query.db_schema_filter_pattern.clone(),
                );
                if query.catalog.as_deref().is_none_or(|c| c == CATALOG_NAME) {
                    for (name, _tables) in self.discoverable(&principal) {
                        builder.append(CATALOG_NAME, name);
                    }
                }
                let batch = builder
                    .build()
                    .map_err(|e| Status::internal(format!("schemas batch failed: {e}")))?;
                Ok(Response::new(Self::batch_to_stream(batch)))
            })
            .await?;
        Ok(self.guard_response(response, budget, lease))
    }

    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let _lease = lease;
        budget
            .run(async {
                self.authorize(&request).await?;
                let schema = GetTablesBuilder::new(
                    None::<String>,
                    None::<String>,
                    None::<String>,
                    Vec::<String>::new(),
                    query.include_schema,
                )
                .schema();
                Ok(Response::new(Self::make_info(
                    &schema,
                    query,
                    request.into_inner(),
                )?))
            })
            .await
    }

    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        request: Request<Ticket>,
    ) -> Result<Response<<Self::FlightService as FlightService>::DoGetStream>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let response = budget
            .run(async {
                let principal = self.authorize(&request).await?;
                // The builder applies catalog/table-type filters itself; the schema
                // pattern is applied here (we enumerate schemas), the table pattern
                // by the builder at build() time. Only discoverable tables are
                // enumerated, so include_schema never reads a hidden table.
                let mut builder = GetTablesBuilder::new(
                    query.catalog.clone(),
                    query.db_schema_filter_pattern.clone(),
                    query.table_name_filter_pattern.clone(),
                    query.table_types.clone(),
                    query.include_schema,
                );
                let type_ok = query.table_types.is_empty()
                    || query.table_types.iter().any(|t| t == TABLE_TYPE);
                if type_ok && query.catalog.as_deref().is_none_or(|c| c == CATALOG_NAME) {
                    if let Some(catalog) = self.ctx.catalog(CATALOG_NAME) {
                        for (schema_name, table_names) in self.discoverable(&principal) {
                            if let Some(pat) = &query.db_schema_filter_pattern {
                                if !like_match(pat, &schema_name) {
                                    continue;
                                }
                            }
                            let Some(schema) = catalog.schema(&schema_name) else {
                                continue;
                            };
                            for table_name in table_names {
                                if let Some(pat) = &query.table_name_filter_pattern {
                                    if !like_match(pat, &table_name) {
                                        continue;
                                    }
                                }
                                let table_schema: Schema = if query.include_schema {
                                    match schema.table(&table_name).await {
                                        Ok(Some(provider)) => provider.schema().as_ref().clone(),
                                        _ => Schema::empty(),
                                    }
                                } else {
                                    Schema::empty()
                                };
                                builder
                                    .append(
                                        CATALOG_NAME,
                                        &schema_name,
                                        &table_name,
                                        TABLE_TYPE,
                                        &table_schema,
                                    )
                                    .map_err(|e| {
                                        Status::internal(format!("tables batch append failed: {e}"))
                                    })?;
                            }
                        }
                    }
                }
                let batch = builder
                    .build()
                    .map_err(|e| Status::internal(format!("tables batch failed: {e}")))?;
                Ok(Response::new(Self::batch_to_stream(batch)))
            })
            .await?;
        Ok(self.guard_response(response, budget, lease))
    }

    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let _lease = lease;
        budget
            .run(async {
                self.authorize(&request).await?;
                Ok(Response::new(Self::make_info(
                    &table_types_schema(),
                    query,
                    request.into_inner(),
                )?))
            })
            .await
    }

    async fn do_get_table_types(
        &self,
        _query: CommandGetTableTypes,
        request: Request<Ticket>,
    ) -> Result<Response<<Self::FlightService as FlightService>::DoGetStream>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let response = budget
            .run(async {
                self.authorize(&request).await?;
                let batch = RecordBatch::try_new(
                    Arc::new(table_types_schema()),
                    vec![Arc::new(arrow::array::StringArray::from(vec![TABLE_TYPE]))],
                )
                .map_err(|e| Status::internal(format!("table-types batch failed: {e}")))?;
                Ok(Response::new(Self::batch_to_stream(batch)))
            })
            .await?;
        Ok(self.guard_response(response, budget, lease))
    }

    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let _lease = lease;
        budget
            .run(async {
                self.authorize(&request).await?;
                let schema = self.sql_info.schema();
                Ok(Response::new(Self::make_info(
                    &schema,
                    query,
                    request.into_inner(),
                )?))
            })
            .await
    }

    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<Ticket>,
    ) -> Result<Response<<Self::FlightService as FlightService>::DoGetStream>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let lease = arrival.run(self.admit(arrival.started)).await?;
        // Publication is never cancelled by the read-query timer.
        let budget = arrival;
        let response = budget
            .run(async {
                self.authorize(&request).await?;
                let batch = self
                    .sql_info
                    .record_batch(query.info)
                    .map_err(|e| Status::internal(format!("sql-info batch failed: {e}")))?;
                Ok(Response::new(Self::batch_to_stream(batch)))
            })
            .await?;
        Ok(self.guard_response(response, budget, lease))
    }

    /// The open tail read API (tailapi.rs, docs/open-tail-protocol.md):
    /// `Tables` / `TailSnapshot` / `TailSubscribe` arrive as DoGet tickets
    /// with icegres.tail.v1.* type URLs. Served only where a WriteBuffer is
    /// attached (the tail-api listener inside a buffering `icegres serve`);
    /// `flight-serve` answers FAILED_PRECONDITION so consumers get a
    /// precise story instead of a generic unimplemented.
    async fn do_get_fallback(
        &self,
        request: Request<Ticket>,
        message: arrow_flight::sql::Any,
    ) -> Result<Response<<Self::FlightService as FlightService>::DoGetStream>, Status> {
        let arrival = RequestBudget::new(&request, self.statement_timeout)?;
        let subscription = matches!(
            crate::tailapi::TailTicket::from_any(&message),
            Ok(Some(crate::tailapi::TailTicket::Subscribe { .. }))
        );
        let lease = if subscription {
            RpcLease::new(
                Some(
                    self.subscription_limiter
                        .clone()
                        .try_acquire_owned()
                        .map_err(|_| {
                            Status::resource_exhausted("Flight tail subscription limit exceeded")
                        })?,
                ),
                arrival.started,
            )
        } else {
            arrival.run(self.admit(arrival.started)).await?
        };
        // Subscriptions are intentionally long-lived and have a separate cap.
        // Initial authentication/lookup still uses the request deadline.
        let response = arrival
            .run(async {
                let principal = self.authorize(&request).await?;
                let ticket = crate::tailapi::TailTicket::from_any(&message)
                    .map_err(|e| Status::invalid_argument(format!("{e:#}")))?;
                let Some(ticket) = ticket else {
                    return Err(Status::unimplemented(format!(
                        "do_get: The defined request is invalid: {}",
                        message.type_url
                    )));
                };
                let Some(buffer) = &self.write_buffer else {
                    return Err(Status::failed_precondition(
                        "this endpoint is not buffering: the open tail API is served by the \
                     buffering `icegres serve` process (--write-buffer-ms + a durable tail \
                     + --tail-api-port); reads here already see committed data exactly",
                    ));
                };
                match ticket {
                    crate::tailapi::TailTicket::Tables => {
                        // Discovery is filtered per table by the SAME ReadData check
                        // the Snapshot/Subscribe arms enforce, so a denied principal
                        // sees the table in neither discovery nor data.
                        Ok(Response::new(crate::tailapi::tables_stream(
                            buffer,
                            |ident| check_read_with(&self.authorizer, &principal, ident).is_ok(),
                        )?))
                    }
                    crate::tailapi::TailTicket::Snapshot { table } => {
                        self.check_read(&principal, &table)?;
                        Ok(Response::new(crate::tailapi::snapshot_stream(
                            buffer, &table,
                        )?))
                    }
                    crate::tailapi::TailTicket::Subscribe { table, from_seq } => {
                        self.check_read(&principal, &table)?;
                        Ok(Response::new(crate::tailapi::subscribe_stream(
                            buffer, &table, from_seq,
                        )?))
                    }
                }
            })
            .await?;
        if subscription {
            let (metadata, inner, extensions) = response.into_parts();
            Ok(Response::from_parts(
                metadata,
                Box::pin(GuardedStream::new(
                    inner,
                    arrival.without_deadline(),
                    None,
                    lease,
                )) as DoGetStream,
                extensions,
            ))
        } else {
            Ok(self.guard_response(response, arrival, lease))
        }
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

/// Load the basic-auth verifier for a Flight listener (`--auth-file`, same
/// file and semantics as pgwire; managed add-on). `None` = permissive, with
/// the same startup WARN as pgwire.
fn load_basic_auth(auth_file: &Option<PathBuf>) -> Result<Option<Arc<dyn BasicAuthVerifier>>> {
    match auth_file {
        Some(path) => {
            #[cfg(feature = "managed")]
            {
                let source = Arc::new(crate::pgauth::FileAuthSource::load(path)?);
                info!(
                    auth_file = %path.display(),
                    users = source.user_count(),
                    "Flight SQL basic-auth handshake enabled (bearer tokens per connection)"
                );
                Ok(Some(source as Arc<dyn BasicAuthVerifier>))
            }
            #[cfg(not(feature = "managed"))]
            {
                let _ = path;
                anyhow::bail!(
                    "--auth-file is a managed add-on: this open-source build was compiled \
                     without the `managed` feature. Rebuild with --features managed, or omit \
                     --auth-file to run the Flight SQL endpoint open."
                );
            }
        }
        None => {
            warn!(
                "authentication is DISABLED on the Flight SQL endpoint — any/no credentials \
                 accepted; pass --auth-file (env ICEGRES_AUTH_FILE) to require basic auth"
            );
            Ok(None)
        }
    }
}

/// Bind and spawn the tail-api Flight listener inside a buffering
/// `icegres serve` (`--tail-api-port`): the SAME Flight SQL service as
/// `flight-serve`, but constructed read-only and holding the serve
/// process's WriteBuffer — the only process that can answer
/// TailSnapshot/TailSubscribe (docs/open-tail-protocol.md). SQL reads on
/// this listener are union reads over the serve providers. The bind fails
/// startup loudly; the serving task then runs until process shutdown.
/// Plaintext only in v1 (run it on a trusted network; the pgwire listener
/// keeps its own TLS posture).
#[allow(clippy::too_many_arguments)]
pub async fn spawn_tail_api(
    ctx: Arc<SessionContext>,
    engine: Arc<OverwriteEngine>,
    buffer: Arc<WriteBuffer>,
    host: &str,
    port: u16,
    auth_file: Option<PathBuf>,
    authorizer: Option<SharedAuthorizer>,
) -> Result<()> {
    let timeout_ms = env_u64("ICEGRES_FLIGHT_STATEMENT_TIMEOUT_MS", 0)?;
    let result_bytes = env_u64("ICEGRES_FLIGHT_MAX_RESULT_BYTES", 0)?;
    let active = usize::try_from(env_u64("ICEGRES_FLIGHT_MAX_CONCURRENT_RPCS", 0)?)?;
    let queued = usize::try_from(env_u64("ICEGRES_FLIGHT_MAX_QUEUED_RPCS", 64)?)?;
    let prepared_limits = PreparedLimits::from_env()?;
    let auth = load_basic_auth(&auth_file)?;
    let service = FlightSqlServiceImpl {
        ctx,
        engine,
        auth,
        authorizer,
        default_namespace: DEFAULT_SCHEMA.to_string(),
        tokens: Mutex::new(HashMap::new()),
        prepared: Mutex::new(PreparedStore::new(prepared_limits)),
        sql_info: build_sql_info(true),
        write_buffer: Some(buffer),
        read_only: true,
        basic_tokens: Mutex::new(HashMap::new()),
        // Fixed ZSTD, NOT --result-compression: the tail-api's only consumers
        // are icegres peer replicas (--peer-tail) and the pyarrow tail reader,
        // both of which always support zstd. The flag exists for browser
        // clients on the main flight listener; gRPC-web is likewise never
        // enabled here (this listener serves no browsers).
        ipc_compression: Some(arrow::ipc::CompressionType::ZSTD),
        throttle: Arc::new(crate::ops::AuthThrottle::default()),
        statement_timeout: (timeout_ms > 0).then(|| Duration::from_millis(timeout_ms)),
        max_result_bytes: (result_bytes > 0).then_some(result_bytes),
        rpc_limiter: (active > 0)
            .then(|| Admission::new(active, queued))
            .transpose()?,
        subscription_limiter: subscription_limiter()?,
        planner: FlightPlanner::from_env(),
    };
    let addr: std::net::SocketAddr = format!("{host}:{port}")
        .parse()
        .with_context(|| format!("invalid tail-api listen address {host}:{port}"))?;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("cannot bind the tail-api listener on {addr}"))?;
    info!(
        %addr,
        "tail-api listener ready (open tail read API over Arrow Flight; read-only)"
    );
    let svc = FlightServiceServer::new(service)
        .max_decoding_message_size(64 * 1024 * 1024)
        .max_encoding_message_size(64 * 1024 * 1024);
    let shutdown = async {
        let sig = crate::ops::shutdown_signal().await;
        info!(signal = %sig, "shutdown signal received; draining tail-api RPCs");
    };
    tokio::spawn(async move {
        if let Err(e) = tuned_flight_server()
            .add_service(svc)
            .serve_with_incoming_shutdown(tcp_incoming(listener), shutdown)
            .await
        {
            tracing::error!("tail-api listener failed: {e:#}");
        }
    });
    Ok(())
}

fn env_u64(name: &str, default: u64) -> Result<u64> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .with_context(|| format!("{name} must be a nonnegative integer")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

fn subscription_limiter() -> Result<Arc<tokio::sync::Semaphore>> {
    let limit = usize::try_from(env_u64("ICEGRES_FLIGHT_MAX_SUBSCRIPTIONS", 64)?)?;
    anyhow::ensure!(
        limit > 0 && limit <= tokio::sync::Semaphore::MAX_PERMITS,
        "ICEGRES_FLIGHT_MAX_SUBSCRIPTIONS is out of range"
    );
    Ok(Arc::new(tokio::sync::Semaphore::new(limit)))
}

/// Listener configuration for [`run`] beyond the bind address (kept as a
/// struct so the CLI surface can grow without another parameter each time).
pub struct ListenerOpts {
    pub auth_file: Option<PathBuf>,
    pub enforce_pk: bool,
    pub authorizer: Option<SharedAuthorizer>,
    pub tls: Option<(String, String)>,
    pub freshness_ms: u64,
    /// Also answer gRPC-web (`--grpc-web`): tonic-web translates the
    /// fetch()-compatible framing in-process so browsers can run Flight SQL
    /// against this port directly; native gRPC clients are unaffected.
    pub grpc_web: bool,
    /// CORS origin echoed on gRPC-web responses/preflights (`--cors-origin`).
    pub cors_origin: String,
    /// Result-batch IPC compression (`--result-compression`).
    pub ipc_compression: Option<arrow::ipc::CompressionType>,
    /// Per-query wall-clock ceiling (`--flight-statement-timeout-ms`).
    pub statement_timeout: Option<Duration>,
    /// Per-result byte ceiling (`--flight-max-result-bytes`).
    pub max_result_bytes: Option<u64>,
    /// Active SQL/metadata RPC cap, including planning and writes.
    pub max_concurrent_rpcs: Option<usize>,
    pub max_queued_rpcs: usize,
    /// HTTP liveness/metrics port (`--health-port`); `None` = not served.
    pub health_port: Option<u16>,
    /// Reject every write on this listener (`--read-only`).
    pub read_only: bool,
    /// Prepared-statement idle TTL and caps (`--flight-prepared-idle-ttl-secs`,
    /// `--flight-max-prepared-per-principal`, `--flight-max-prepared`).
    pub prepared_limits: PreparedLimits,
}

/// Run the Flight SQL endpoint (blocks until SIGINT).
pub async fn run(
    opts: &CatalogOpts,
    host: &str,
    port: u16,
    listener_opts: ListenerOpts,
) -> Result<()> {
    let ListenerOpts {
        auth_file,
        enforce_pk,
        authorizer,
        tls,
        freshness_ms,
        grpc_web,
        cors_origin,
        ipc_compression,
        statement_timeout,
        max_result_bytes,
        max_concurrent_rpcs,
        max_queued_rpcs,
        health_port,
        read_only,
        prepared_limits,
    } = listener_opts;
    let start = std::time::Instant::now();
    // Validate the CORS origin up front: it is inserted into response headers
    // verbatim, so a non-header-safe value must abort startup, not per-RPC.
    let cors_origin = http::HeaderValue::from_str(&cors_origin)
        .with_context(|| format!("--cors-origin {cors_origin:?} is not a valid header value"))?;
    // Build the TLS acceptor up front so a bad cert/key aborts startup (no
    // silent plaintext fallback), exactly like the pgwire listener.
    let tls_acceptor = match &tls {
        // gRPC is HTTP/2 over TLS: advertise the `h2` ALPN token so clients
        // negotiate HTTP/2 instead of refusing the connection. With
        // --grpc-web, also offer `http/1.1` — gRPC-web is legal over either,
        // and fetch() in some proxies/browsers lands on HTTP/1.1.
        Some((cert, key)) => Some(crate::ops::build_tls_acceptor_with_alpn(
            cert,
            key,
            if grpc_web {
                &[b"h2", b"http/1.1"]
            } else {
                &[b"h2"]
            },
        )?),
        None => None,
    };
    let auth = load_basic_auth(&auth_file)?;
    // Mirror the pgwire listener's posture warnings: gRPC-web auth is a
    // per-RPC Basic header, so WITHOUT TLS the password itself crosses the
    // wire on every call — louder than the handshake-once flow, same fix.
    if auth.is_some() && grpc_web && tls.is_none() {
        warn!(
            "--grpc-web with --auth-file but WITHOUT --tls-cert/--tls-key: browser clients send \
             Basic credentials in CLEARTEXT on every RPC; terminate TLS here or in front"
        );
    }
    if auth.is_some() && grpc_web && cors_origin == http::HeaderValue::from_static("*") {
        warn!(
            "--grpc-web with --auth-file but --cors-origin '*': every web origin may drive this \
             authenticated SQL surface from a visitor's browser; pin --cors-origin to the \
             dashboard origin"
        );
    }

    info!(
        catalog_uri = %opts.catalog_uri,
        warehouse = %opts.warehouse,
        s3_endpoint = %opts.s3_endpoint,
        "connecting to Iceberg REST catalog"
    );
    let catalog = context::connect_catalog(opts).await?;
    // Optional HTTP liveness/metrics listener so a standalone flight-serve is
    // scrapeable (the Flight per-RPC metrics render on the same /metrics as
    // pgwire's). No write buffer here — flight-serve does not buffer.
    if let Some(hp) = health_port {
        crate::ops::spawn_health_listener(host, hp, catalog.clone(), None).await?;
    }
    // Same copy-on-write engine as `icegres serve` for UPDATE/DELETE (main
    // branch, using this listener's explicit constraint policy).
    let engine = Arc::new(OverwriteEngine::connect(catalog.clone(), opts, enforce_pk, None).await?);
    // Same session wiring as `icegres serve`: snapshot-aware caching schema
    // providers (cache.rs) — reads refresh on snapshot change, so flight
    // clients see pgwire commits and vice versa. `--freshness-ms > 0` rides
    // the same bounded-staleness machinery as `icegres serve` (freshness.rs)
    // and enables the reusable plan cache below.
    if freshness_ms > 0 {
        warn!(
            freshness_ms,
            "bounded-staleness reads are ENABLED on the Flight SQL endpoint \
             (--freshness-ms): scans serve the cached snapshot with NO per-scan \
             catalog check; commits from OTHER writers become visible within ~{} ms \
             plus one refresh round trip (same contract as `icegres serve`). Also \
             enables the physical-plan cache for repeated statements.",
            freshness_ms
        );
    }
    let ctx = context::build_session_context_with(catalog, None, None, None, freshness_ms).await?;
    if freshness_ms > 0 {
        crate::freshness::spawn_refresher(Duration::from_millis(freshness_ms));
    }

    if authorizer.is_some() {
        info!("ReBAC authorization enabled on the Flight SQL endpoint (managed add-on; per-RPC gating, same policy as pgwire)");
    }
    let service = FlightSqlServiceImpl {
        ctx: Arc::new(ctx),
        engine,
        auth,
        authorizer,
        default_namespace: DEFAULT_SCHEMA.to_string(),
        tokens: Mutex::new(HashMap::new()),
        prepared: Mutex::new(PreparedStore::new(prepared_limits)),
        sql_info: build_sql_info(read_only),
        write_buffer: None,
        read_only,
        basic_tokens: Mutex::new(HashMap::new()),
        ipc_compression,
        throttle: Arc::new(crate::ops::AuthThrottle::default()),
        statement_timeout,
        max_result_bytes,
        rpc_limiter: max_concurrent_rpcs
            .map(|n| Admission::new(n, max_queued_rpcs))
            .transpose()?,
        subscription_limiter: subscription_limiter()?,
        planner: FlightPlanner::from_env(),
    };

    let addr: std::net::SocketAddr = format!("{host}:{port}")
        .parse()
        .with_context(|| format!("invalid listen address {host}:{port}"))?;
    // Bind explicitly before serving so "port accepts" == "catalog wired".
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("cannot bind {addr}"))?;
    info!(
        %addr,
        tls = tls_acceptor.is_some(),
        grpc_web,
        read_only,
        statement_timeout_ms = statement_timeout.map(|d| d.as_millis() as u64),
        max_result_bytes,
        max_concurrent_rpcs,
        startup_ms = start.elapsed().as_millis() as u64,
        "flight-serve ready (Arrow Flight SQL)"
    );

    let svc = FlightServiceServer::new(service)
        // Raise the gRPC message ceilings from tonic's 4 MB default so ADBC
        // bulk-ingest DoPut chunks and large single-batch DoGet responses are
        // not rejected mid-stream.
        .max_decoding_message_size(64 * 1024 * 1024)
        .max_encoding_message_size(64 * 1024 * 1024);
    // Drain on SIGTERM (k8s/systemd) as well as SIGINT — tonic stops accepting
    // and lets in-flight RPCs finish before returning.
    let shutdown = async {
        let sig = crate::ops::shutdown_signal().await;
        info!(signal = %sig, "shutdown signal received; draining Flight RPCs");
    };

    // With --grpc-web the same port answers both wires: tonic-web recognizes
    // the `application/grpc-web*` content types and translates them; native
    // gRPC (h2 + `application/grpc`) passes through untouched. CORS sits
    // OUTSIDE the translator so browser preflights (OPTIONS never reaches a
    // gRPC service) are answered before protocol dispatch.
    match (tls_acceptor, grpc_web) {
        (Some(acceptor), true) => {
            tuned_flight_server()
                .accept_http1(true)
                .layer(CorsLayer::new(cors_origin))
                .layer(tonic_web::GrpcWebLayer::new())
                .add_service(svc)
                .serve_with_incoming_shutdown(tls_incoming(listener, acceptor), shutdown)
                .await
                .context("flight sql server (TLS, grpc-web) failed")?;
        }
        (Some(acceptor), false) => {
            tuned_flight_server()
                .add_service(svc)
                .serve_with_incoming_shutdown(tls_incoming(listener, acceptor), shutdown)
                .await
                .context("flight sql server (TLS) failed")?;
        }
        (None, true) => {
            tuned_flight_server()
                .accept_http1(true)
                .layer(CorsLayer::new(cors_origin))
                .layer(tonic_web::GrpcWebLayer::new())
                .add_service(svc)
                .serve_with_incoming_shutdown(tcp_incoming(listener), shutdown)
                .await
                .context("flight sql server (grpc-web) failed")?;
        }
        (None, false) => {
            tuned_flight_server()
                .add_service(svc)
                .serve_with_incoming_shutdown(tcp_incoming(listener), shutdown)
                .await
                .context("flight sql server failed")?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// CORS for gRPC-web (browser dashboards)
// ---------------------------------------------------------------------------
//
// Browsers gate cross-origin fetch() behind CORS; a gRPC-web call from a
// dashboard origin needs the preflight answered and the response marked.
// Hand-rolled as ~80 lines instead of adding tower-http to the supply chain
// for three headers. Scope is deliberately exactly gRPC-web's needs: POST
// with the grpc-web content types plus the OPTIONS preflight.

/// Headers a browser is allowed to send on gRPC-web calls. `authorization`
/// is present because per-RPC Basic credentials are the only auth flow the
/// protocol can carry (no Handshake stream).
const CORS_ALLOW_HEADERS: &str = "content-type, x-grpc-web, x-user-agent, authorization, \
     grpc-timeout, grpc-accept-encoding, connect-protocol-version, connect-timeout-ms";
/// Trailer-carried gRPC status surfaced as headers by the grpc-web protocol —
/// the browser client cannot read them unless they are exposed.
const CORS_EXPOSE_HEADERS: &str =
    "grpc-status, grpc-message, grpc-status-details-bin, grpc-encoding";

#[derive(Clone)]
struct CorsLayer {
    origin: http::HeaderValue,
}

impl CorsLayer {
    fn new(origin: http::HeaderValue) -> Self {
        Self { origin }
    }
}

impl<S> tower::Layer<S> for CorsLayer {
    type Service = CorsService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        CorsService {
            inner,
            origin: self.origin.clone(),
        }
    }
}

#[derive(Clone)]
struct CorsService<S> {
    inner: S,
    origin: http::HeaderValue,
}

impl<S, B> tower::Service<http::Request<B>> for CorsService<S>
where
    S: tower::Service<http::Request<B>, Response = http::Response<tonic::body::Body>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = futures::future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        if req.method() == http::Method::OPTIONS {
            // Preflight: answer directly — OPTIONS never reaches gRPC.
            let resp = http::Response::builder()
                .status(http::StatusCode::NO_CONTENT)
                .header("access-control-allow-origin", self.origin.clone())
                .header("access-control-allow-methods", "POST, OPTIONS")
                .header("access-control-allow-headers", CORS_ALLOW_HEADERS)
                .header("access-control-max-age", "86400")
                // The preflight answer is origin-specific too: a shared cache
                // must not replay it for a different Origin.
                .header("vary", "Origin")
                .body(tonic::body::Body::empty())
                .expect("static preflight response");
            return Box::pin(futures::future::ok(resp));
        }
        let origin = self.origin.clone();
        let fut = self.inner.call(req);
        Box::pin(async move {
            let mut resp = fut.await?;
            let headers = resp.headers_mut();
            headers.insert("access-control-allow-origin", origin);
            headers.insert(
                "access-control-expose-headers",
                http::HeaderValue::from_static(CORS_EXPOSE_HEADERS),
            );
            // Responses differ per Origin: keep shared caches honest.
            headers.insert("vary", http::HeaderValue::from_static("Origin"));
            Ok(resp)
        })
    }
}

/// IPC write options for Flight result streams: ZSTD-compress the Arrow buffers.
///
/// Compression is applied at the Arrow IPC layer (not gRPC-level) so each buffer
/// stays independently decodable and we avoid double-compression. Requires the
/// arrow `ipc_compression` feature; if it were ever built without it,
/// `try_with_compression` errors and we fall back to uncompressed rather than
/// failing the stream.
fn flight_ipc_options(
    compression: Option<arrow::ipc::CompressionType>,
) -> arrow::ipc::writer::IpcWriteOptions {
    arrow::ipc::writer::IpcWriteOptions::default()
        .try_with_compression(compression)
        .unwrap_or_default()
}

/// A tonic server preconfigured for large, long-lived Flight streams.
///
/// An adaptive HTTP/2 flow-control window lets a big columnar `DoGet` grow past
/// hyper's 64 KB default stream window (which otherwise throttles the stream to
/// one window per round trip over any non-loopback RTT), and keepalives keep the
/// connection alive through load balancers during long result streams.
fn tuned_flight_server() -> Server {
    Server::builder()
        .http2_adaptive_window(Some(true))
        .http2_keepalive_interval(Some(std::time::Duration::from_secs(20)))
        .http2_keepalive_timeout(Some(std::time::Duration::from_secs(10)))
        .tcp_keepalive(Some(std::time::Duration::from_secs(30)))
}

/// Adapt a bound TcpListener into the incoming stream tonic expects.
fn tcp_incoming(
    listener: tokio::net::TcpListener,
) -> impl Stream<Item = std::io::Result<tokio::net::TcpStream>> {
    stream::unfold(listener, |listener| async move {
        // Disable Nagle: the ADBC Flight handshake is a sequence of small
        // request/small response RPCs, so Nagle + delayed-ACK adds a ~40 ms
        // loopback stall to every point query. Mirrors icegresd's listeners.
        let item = listener.accept().await.map(|(s, _)| {
            let _ = s.set_nodelay(true);
            s
        });
        Some((item, listener))
    })
}

// ---------------------------------------------------------------------------
// In-process TLS (production-readiness audit #13)
// ---------------------------------------------------------------------------
//
// tonic 0.14 removed server-side TLS from `tonic::transport` (only the client
// `Endpoint` keeps `tls_config`), so we terminate TLS ourselves with the SAME
// rustls stack the pgwire listener uses (`ops::build_tls_acceptor`, pgwire's
// re-exported `tokio_rustls`) and hand tonic a stream of already-handshaked
// connections via `serve_with_incoming`. `TlsConn` is the minimal newtype that
// makes a `TlsStream` usable as a tonic connection: it delegates the byte
// plumbing and reports the peer address through tonic's `Connected` trait —
// this avoids enabling tonic's own `tls-*` feature (which would pull a second
// tokio-rustls and risk a rustls version split against the pinned matrix).

use datafusion_postgres::pgwire::tokio::tokio_rustls::server::TlsStream;
use datafusion_postgres::pgwire::tokio::TlsAcceptor;
use std::net::SocketAddr;
use std::task::Context;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::transport::server::{Connected, TcpConnectInfo};

/// A TLS-terminated connection presented to tonic. Delegates all IO to the
/// inner `TlsStream` and exposes the peer address as its `ConnectInfo`.
///
/// The ConnectInfo type MUST be `TcpConnectInfo`: `Request::remote_addr()`
/// only reads that extension (or `TlsConnectInfo<TcpConnectInfo>`), so a
/// bespoke type here silently returns `None` for every TLS peer — which
/// would disarm the per-peer failed-auth throttle on exactly the
/// TLS-terminated listeners production runs.
struct TlsConn {
    inner: TlsStream<tokio::net::TcpStream>,
    remote: Option<SocketAddr>,
}

impl Connected for TlsConn {
    type ConnectInfo = TcpConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        TcpConnectInfo {
            local_addr: None,
            remote_addr: self.remote,
        }
    }
}

impl AsyncRead for TlsConn {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for TlsConn {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Accept TCP, TLS-handshake each connection in its own task (so one slow
/// handshake can't stall the accept loop, mirroring the pgwire per-connection
/// model), and yield the completed `TlsConn`s to tonic. A failed handshake is
/// logged and dropped — never surfaced as a stream error that would stop the
/// server.
fn tls_incoming(
    listener: tokio::net::TcpListener,
    acceptor: TlsAcceptor,
) -> impl Stream<Item = std::io::Result<TlsConn>> {
    use futures::SinkExt;
    let (tx, rx) = futures::channel::mpsc::channel::<std::io::Result<TlsConn>>(1024);
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((tcp, peer)) => {
                    let _ = tcp.set_nodelay(true);
                    let acceptor = acceptor.clone();
                    let mut tx = tx.clone();
                    tokio::spawn(async move {
                        match acceptor.accept(tcp).await {
                            Ok(tls) => {
                                let _ = tx
                                    .send(Ok(TlsConn {
                                        inner: tls,
                                        remote: Some(peer),
                                    }))
                                    .await;
                            }
                            Err(e) => warn!(%peer, "Flight TLS handshake failed: {e}"),
                        }
                    });
                }
                Err(e) => {
                    warn!("Flight accept error: {e}");
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
            // tonic dropped the receiver (shutdown): stop accepting.
            if tx.is_closed() {
                break;
            }
        }
    });
    rx
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn like_pattern_semantics() {
        assert!(like_match("%", "anything"));
        assert!(like_match("tri%", "trips"));
        assert!(like_match("%rips", "trips"));
        assert!(like_match("tr_ps", "trips"));
        assert!(!like_match("tri", "trips"));
        assert!(!like_match("x%", "trips"));
        assert!(like_match("demo", "demo"));
        assert!(like_match("", ""));
        assert!(!like_match("", "x"));
    }

    #[test]
    fn flight_ipc_options_zstd_roundtrips() {
        // The arrow `ipc_compression` feature must be compiled in for Flight
        // result compression to take effect; this proves it is on AND that a
        // ZSTD-compressed IPC stream decodes back to the identical batch.
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::ipc::reader::StreamReader;
        use arrow::ipc::writer::StreamWriter;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
            ],
        )
        .unwrap();

        // Options must actually carry a compression codec (not silently None).
        let opts = flight_ipc_options(Some(arrow::ipc::CompressionType::ZSTD));
        let mut buf = Vec::new();
        {
            let mut w = StreamWriter::try_new_with_options(&mut buf, &schema, opts).unwrap();
            w.write(&batch).unwrap();
            w.finish().unwrap();
        }
        let mut reader = StreamReader::try_new(std::io::Cursor::new(&buf), None).unwrap();
        let decoded = reader.next().unwrap().unwrap();
        assert_eq!(decoded, batch);

        // --result-compression none: the stream must stay decodable AND be
        // larger than the compressed one (proof compression was really off).
        let plain_opts = flight_ipc_options(None);
        let mut plain = Vec::new();
        {
            let mut w =
                StreamWriter::try_new_with_options(&mut plain, &schema, plain_opts).unwrap();
            // Repetitive payload so ZSTD has something to win on.
            let big = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![7; 4096])),
                    Arc::new(StringArray::from(vec!["repetitive"; 4096])),
                ],
            )
            .unwrap();
            w.write(&big).unwrap();
            w.finish().unwrap();
        }
        let mut zstd = Vec::new();
        {
            let mut w = StreamWriter::try_new_with_options(
                &mut zstd,
                &schema,
                flight_ipc_options(Some(arrow::ipc::CompressionType::ZSTD)),
            )
            .unwrap();
            let big = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![7; 4096])),
                    Arc::new(StringArray::from(vec!["repetitive"; 4096])),
                ],
            )
            .unwrap();
            w.write(&big).unwrap();
            w.finish().unwrap();
        }
        assert!(zstd.len() < plain.len() / 2, "zstd should compress heavily");
        let mut reader = StreamReader::try_new(std::io::Cursor::new(&plain), None).unwrap();
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 4096);
    }

    #[test]
    fn basic_credentials_decode_padded_and_unpadded() {
        // Padded (standard clients) and unpadded (Go ADBC) both decode.
        let padded = base64::engine::general_purpose::STANDARD.encode("u:pw");
        assert_eq!(
            decode_basic_credentials(&padded).unwrap(),
            ("u".into(), "pw".into())
        );
        let unpadded = padded.trim_end_matches('=').to_string();
        assert_eq!(
            decode_basic_credentials(&unpadded).unwrap(),
            ("u".into(), "pw".into())
        );
        // Password may itself contain ':' — only the FIRST split counts.
        let tricky = base64::engine::general_purpose::STANDARD.encode("u:p:w");
        assert_eq!(
            decode_basic_credentials(&tricky).unwrap(),
            ("u".into(), "p:w".into())
        );
        assert!(decode_basic_credentials("!!notbase64!!").is_err());
        let no_colon = base64::engine::general_purpose::STANDARD.encode("nocolon");
        assert!(decode_basic_credentials(&no_colon).is_err());
    }

    /// Stub verifier counting KDF invocations, so the cache behavior of
    /// per-RPC Basic auth is observable.
    struct CountingVerifier {
        calls: std::sync::atomic::AtomicUsize,
    }
    impl BasicAuthVerifier for CountingVerifier {
        fn verify_password(&self, user: &str, password: &str) -> bool {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            user == "bench" && password == "secret"
        }
    }

    #[test]
    fn timeout_metadata_parser_is_total_and_checked() {
        for invalid in ["", "1", "é", "1é", "123456789S", "-1S", "1x", " 1S"] {
            assert!(parse_grpc_timeout(invalid).is_err(), "{invalid:?}");
        }
        assert_eq!(
            parse_grpc_timeout("99999999H").unwrap(),
            Duration::from_secs(99999999 * 3600)
        );
        assert_eq!(
            parse_grpc_timeout("25m").unwrap(),
            Duration::from_millis(25)
        );
        let mut request = Request::new(());
        request.set_timeout(Duration::from_millis(10));
        let budget = RequestBudget::new(&request, Some(Duration::from_secs(5))).unwrap();
        assert!(
            budget.deadline.unwrap() <= tokio::time::Instant::now() + Duration::from_millis(10)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn admission_bounds_queue_and_expires_without_starting_work() {
        let admission = Admission::new(1, 1).unwrap();
        let first = admission.acquire(Instant::now()).await.unwrap();
        let waiting = admission.clone();
        let queued = tokio::spawn(async move {
            let budget =
                RequestBudget::new(&Request::new(()), Some(Duration::from_millis(50))).unwrap();
            budget.run(waiting.acquire(budget.started)).await
        });
        tokio::task::yield_now().await;
        assert_eq!(admission.queued.available_permits(), 0);
        assert_eq!(
            admission.acquire(Instant::now()).await.unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
        tokio::time::advance(Duration::from_millis(51)).await;
        assert_eq!(
            queued.await.unwrap().unwrap_err().code(),
            tonic::Code::DeadlineExceeded
        );
        assert_eq!(admission.queued.available_permits(), 1);
        assert_eq!(admission.active.available_permits(), 0);
        drop(first);
        assert_eq!(admission.active.available_permits(), 1);
        let no_queue = Admission::new(1, 0).unwrap();
        let _active = no_queue.acquire(Instant::now()).await.unwrap();
        assert_eq!(
            no_queue.acquire(Instant::now()).await.unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
    }

    #[tokio::test(start_paused = true)]
    async fn planning_and_idle_stream_share_one_absolute_deadline() {
        let admission = Admission::new(1, 1).unwrap();
        let budget =
            RequestBudget::new(&Request::new(()), Some(Duration::from_millis(50))).unwrap();
        let lease = budget.run(admission.acquire(budget.started)).await.unwrap();
        budget
            .run(async {
                tokio::time::sleep(Duration::from_millis(30)).await;
                Ok(())
            })
            .await
            .unwrap();
        let mut output = GuardedStream::new(
            Box::pin(stream::repeat(Ok(fd(10)))) as DoGetStream,
            budget,
            None,
            lease,
        );
        tokio::task::yield_now().await;
        // Never poll the consumer before the original 50ms deadline. The
        // producer blocks behind one queued item and must still release IO.
        tokio::time::advance(Duration::from_millis(21)).await;
        tokio::task::yield_now().await;
        assert_eq!(admission.active.available_permits(), 1);
        assert_eq!(
            output.next().await.unwrap().unwrap_err().code(),
            tonic::Code::DeadlineExceeded
        );
        assert!(output.next().await.is_none());
        assert_eq!(
            budget.run(async { Ok(()) }).await.unwrap_err().code(),
            tonic::Code::DeadlineExceeded
        );
    }

    #[tokio::test]
    async fn idle_consumer_cannot_retain_execution_after_result_cap() {
        let admission = Admission::new(1, 0).unwrap();
        let lease = admission.acquire(Instant::now()).await.unwrap();
        let budget = RequestBudget::new(&Request::new(()), None).unwrap();
        let mut output = GuardedStream::new(
            Box::pin(stream::iter([Ok(fd(60)), Ok(fd(60))])),
            budget,
            Some(100),
            lease,
        );
        tokio::task::yield_now().await;
        assert_eq!(
            admission.active.available_permits(),
            1,
            "cap failure releases admission without a consumer poll"
        );
        assert!(output.next().await.unwrap().is_ok());
        assert_eq!(
            output.next().await.unwrap().unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
        assert!(output.next().await.is_none());
        let mut data = fd(0);
        data.app_metadata = vec![0; 200].into();
        let mut output = guarded(vec![Ok(data)], None, Some(100));
        assert_eq!(
            output.next().await.unwrap().unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
    }

    #[tokio::test(start_paused = true)]
    async fn write_execution_is_outside_server_read_timer() {
        for sql in [
            "INSERT INTO t VALUES (1)",
            "EXPLAIN ANALYZE INSERT INTO t VALUES (1)",
            "CREATE TABLE t AS SELECT 1",
            "DELETE FROM t",
        ] {
            assert!(!sql_is_read_only(sql), "{sql}");
        }
        assert!(sql_is_read_only("SELECT 1"));
        let budget = RequestBudget::new(&Request::new(()), Some(Duration::from_millis(5))).unwrap();
        budget
            .without_deadline()
            .run(async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn client_transport_deadline_does_not_prove_write_rollback() {
        // A synthetic remote publication survives cancellation of its RPC
        // handler. This captures the transport limitation, not an engine
        // reconciliation guarantee.
        struct Probe {
            applied: Arc<tokio::sync::Notify>,
        }
        #[tonic::async_trait]
        impl FlightSqlService for Probe {
            type FlightService = Self;
            async fn get_flight_info_statement(
                &self,
                _: CommandStatementQuery,
                request: Request<FlightDescriptor>,
            ) -> Result<Response<FlightInfo>, Status> {
                let budget = RequestBudget::new(&request, None)?.without_deadline();
                let applied = self.applied.clone();
                let (sender, receiver) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    applied.notify_one();
                    let _ = sender.send(());
                });
                budget
                    .run(async {
                        let _ = receiver.await;
                        Ok(Response::new(FlightInfo::default()))
                    })
                    .await
            }
            async fn register_sql_info(&self, _: i32, _: &SqlInfo) {}
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let applied = Arc::new(tokio::sync::Notify::new());
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(
            Server::builder()
                .add_service(FlightServiceServer::new(Probe {
                    applied: applied.clone(),
                }))
                .serve_with_incoming_shutdown(tcp_incoming(listener), async {
                    let _ = shutdown.await;
                }),
        );
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = arrow_flight::flight_service_client::FlightServiceClient::new(channel);
        let mut request = Request::new(FlightDescriptor::new_cmd(
            CommandStatementQuery {
                query: "INSERT INTO t VALUES (1)".into(),
                transaction_id: None,
            }
            .as_any()
            .encode_to_vec(),
        ));
        request.set_timeout(Duration::from_millis(30));
        let error = client.get_flight_info(request).await.unwrap_err();
        assert!(matches!(
            error.code(),
            tonic::Code::Cancelled | tonic::Code::DeadlineExceeded
        ));
        tokio::time::timeout(Duration::from_secs(2), applied.notified())
            .await
            .unwrap();
        let _ = stop.send(());
        server.await.unwrap().unwrap();
    }

    /// Build a GuardedStream over `items` with the given guards (no permit).
    fn guarded(
        items: Vec<Result<arrow_flight::FlightData, Status>>,
        timeout: Option<Duration>,
        byte_budget: Option<u64>,
    ) -> GuardedStream {
        GuardedStream::new(
            Box::pin(stream::iter(items)),
            RequestBudget::new(&Request::new(()), timeout).unwrap(),
            byte_budget,
            RpcLease::new(None, Instant::now()),
        )
    }

    fn fd(body_len: usize) -> arrow_flight::FlightData {
        arrow_flight::FlightData {
            data_body: vec![0u8; body_len].into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn guarded_stream_enforces_result_byte_cap() {
        // Budget 100 bytes: the first 60-byte batch passes, the second (total
        // 120 > 100) is replaced by RESOURCE_EXHAUSTED and the stream ends.
        let mut s = guarded(vec![Ok(fd(60)), Ok(fd(60)), Ok(fd(60))], None, Some(100));
        assert!(s.next().await.unwrap().is_ok());
        let err = s.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        assert!(s.next().await.is_none(), "stream fuses after the cap");
    }

    #[tokio::test(start_paused = true)]
    async fn guarded_stream_enforces_statement_timeout() {
        use futures::stream::StreamExt as _;
        // A stream that never yields, guarded by a 50 ms deadline: advancing
        // the paused clock past it makes poll_next return DEADLINE_EXCEEDED
        // even though the inner stream is still pending.
        let inner: DoGetStream = Box::pin(stream::pending());
        let mut s = GuardedStream::new(
            inner,
            RequestBudget::new(&Request::new(()), Some(Duration::from_millis(50))).unwrap(),
            None,
            RpcLease::new(None, Instant::now()),
        );
        tokio::time::advance(Duration::from_millis(60)).await;
        let err = s.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
    }

    #[tokio::test(start_paused = true)]
    async fn per_rpc_basic_auth_caches_successes_and_throttles_failures() {
        let verifier = Arc::new(CountingVerifier {
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let auth: Arc<dyn BasicAuthVerifier> = verifier.clone();
        let cache = Mutex::new(HashMap::new());
        let throttle = crate::ops::AuthThrottle::default();
        let peer = Some(std::net::IpAddr::from([10, 0, 0, 7]));
        let good = base64::engine::general_purpose::STANDARD.encode("bench:secret");
        let bad = base64::engine::general_purpose::STANDARD.encode("bench:wrong");

        // First success runs the KDF; the repeat is served from the cache.
        let got = verify_basic_cached(&good, &auth, &cache, &throttle, peer).await;
        assert_eq!(got.unwrap(), "bench");
        let got = verify_basic_cached(&good, &auth, &cache, &throttle, peer).await;
        assert_eq!(got.unwrap(), "bench");
        assert_eq!(verifier.calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        // Failures are never cached: every wrong attempt pays the KDF — and
        // escalates the same per-peer backoff pgwire applies (visible here as
        // paused-clock time consumed by the pre-verification sleep).
        let t0 = tokio::time::Instant::now();
        assert!(verify_basic_cached(&bad, &auth, &cache, &throttle, peer)
            .await
            .is_err());
        assert_eq!(t0.elapsed(), Duration::ZERO, "first failure pays no delay");
        assert!(verify_basic_cached(&bad, &auth, &cache, &throttle, peer)
            .await
            .is_err());
        assert!(
            t0.elapsed() >= Duration::from_millis(250),
            "second attempt from the throttled peer must back off"
        );
        assert_eq!(verifier.calls.load(std::sync::atomic::Ordering::SeqCst), 3);

        // A throttled peer does NOT slow already-authenticated traffic: the
        // cached credential still short-circuits before the penalty.
        let t1 = tokio::time::Instant::now();
        let got = verify_basic_cached(&good, &auth, &cache, &throttle, peer).await;
        assert_eq!(got.unwrap(), "bench");
        assert_eq!(t1.elapsed(), Duration::ZERO, "cache hits skip the backoff");
    }

    /// Inner stub for the CORS layer: answers every request with 200 and a
    /// marker header, so pass-through vs short-circuit is distinguishable.
    #[derive(Clone)]
    struct OkService;
    impl tower::Service<http::Request<()>> for OkService {
        type Response = http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = futures::future::Ready<Result<Self::Response, Self::Error>>;
        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn call(&mut self, _req: http::Request<()>) -> Self::Future {
            let resp = http::Response::builder()
                .status(200)
                .header("x-inner", "reached")
                .body(tonic::body::Body::empty())
                .unwrap();
            futures::future::ready(Ok(resp))
        }
    }

    #[tokio::test]
    async fn cors_layer_preflight_and_response_marking() {
        use tower::Layer as _;
        let origin = http::HeaderValue::from_static("https://dash.example");
        let mut svc = CorsLayer::new(origin).layer(OkService);

        // OPTIONS preflight is answered by the layer itself (never reaches
        // the gRPC service) with the allow set browsers require.
        let preflight = http::Request::builder()
            .method(http::Method::OPTIONS)
            .uri("/arrow.flight.protocol.FlightService/DoGet")
            .body(())
            .unwrap();
        let resp = tower::Service::call(&mut svc, preflight).await.unwrap();
        assert_eq!(resp.status(), http::StatusCode::NO_CONTENT);
        assert!(
            resp.headers().get("x-inner").is_none(),
            "must not pass through"
        );
        assert_eq!(
            resp.headers().get("access-control-allow-origin").unwrap(),
            "https://dash.example"
        );
        let allowed = resp
            .headers()
            .get("access-control-allow-headers")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(
            allowed.contains("authorization"),
            "Basic auth header must be allowed"
        );
        assert_eq!(
            resp.headers().get("vary").unwrap(),
            "Origin",
            "preflight is origin-specific: shared caches must not replay it"
        );

        // A normal call passes through and gets origin + exposed trailers.
        let post = http::Request::builder()
            .method(http::Method::POST)
            .uri("/arrow.flight.protocol.FlightService/DoGet")
            .body(())
            .unwrap();
        let resp = tower::Service::call(&mut svc, post).await.unwrap();
        assert_eq!(resp.status(), http::StatusCode::OK);
        assert_eq!(resp.headers().get("x-inner").unwrap(), "reached");
        assert_eq!(
            resp.headers().get("access-control-allow-origin").unwrap(),
            "https://dash.example"
        );
        assert!(resp
            .headers()
            .get("access-control-expose-headers")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("grpc-status"));
        // A per-origin ACAO response must carry Vary: Origin so shared caches
        // do not serve one origin's allow header to another.
        assert_eq!(resp.headers().get("vary").unwrap(), "Origin");
    }

    #[test]
    fn plan_ticket_roundtrip_and_raw_sql_fallback() {
        // Plan-carrying tickets round-trip handle + SQL (the SQL may itself
        // contain the separator — only the FIRST split counts) …
        let bytes = encode_plan_ticket("abc-123", "select * from t where x = '\x1f? no'");
        let (handle, sql) = decode_plan_ticket(&bytes).unwrap();
        assert_eq!(handle.as_deref(), Some("abc-123"));
        assert_eq!(sql, "select * from t where x = '\x1f? no'");
        // … and a marker-less ticket (pre-P1 / hand-built) is raw SQL.
        let (handle, sql) = decode_plan_ticket(b"select 1").unwrap();
        assert_eq!(handle, None);
        assert_eq!(sql, "select 1");
    }

    // Malformed client-supplied ticket bytes must never panic (SOTA fuzz
    // deliverable). `decode_plan_ticket` is private to this module, so its
    // fuzz target lives here, driven by the shared harness in `crate::fuzz`.
    #[test]
    fn fuzz_decode_plan_ticket_never_panics() {
        let corpus = crate::fuzz::plan_ticket_corpus();
        crate::fuzz::run(
            "decode_plan_ticket",
            0x0DEC_0DE0_0000_0007,
            16_000,
            &corpus,
            |b| {
                let _ = decode_plan_ticket(b);
            },
        );
    }

    #[test]
    fn stashed_plan_version_mismatch_forces_replan() {
        let plan = Arc::new(
            datafusion::logical_expr::LogicalPlanBuilder::empty(false)
                .build()
                .unwrap(),
        );
        let v1: MetadataVersion = (Some("v1".into()), Some(1));
        let v2: MetadataVersion = (Some("v2".into()), Some(2));
        let entry = |tables: Vec<(String, MetadataVersion)>, created: Instant| StashedPlan {
            plan: plan.clone(),
            created,
            tables,
        };
        let pinned = vec![("demo\u{1f}t".to_string(), v1.clone())];
        // Fresh entry, every table still at its plan-time version: the
        // one-shot plan is consumable.
        assert!(entry(pinned.clone(), Instant::now())
            .take_if_valid_with(|_| Some(v1.clone()))
            .is_some());
        // The table committed since plan time (current version moved): NOT
        // consumable — DoGet re-plans (the stale-ticket fix). Never an error.
        assert!(entry(pinned.clone(), Instant::now())
            .take_if_valid_with(|_| Some(v2.clone()))
            .is_none());
        // Table no longer resolvable (invalidated/deregistered/default
        // mode): re-plan.
        assert!(entry(pinned.clone(), Instant::now())
            .take_if_valid_with(|_| None)
            .is_none());
        // TTL still bounds abandoned entries, version match notwithstanding.
        let expired = Instant::now() - (STASH_TTL + Duration::from_secs(1));
        assert!(entry(pinned, expired)
            .take_if_valid_with(|_| Some(v1.clone()))
            .is_none());
        // A table-less plan has no version to go stale.
        assert!(entry(Vec::new(), Instant::now())
            .take_if_valid_with(|_| None)
            .is_some());
    }

    #[cfg(feature = "managed")]
    #[test]
    fn tables_discovery_filter_hides_denied_tables() {
        // The exact filter do_get_fallback applies to Tables discovery:
        // a principal denied ReadData on a table must not learn the table
        // exists (same decision the Snapshot/Subscribe arms enforce).
        let policy = std::env::temp_dir().join(format!("icegres-authz-{}", uuid::Uuid::new_v4()));
        std::fs::write(&policy, "grant alice read demo.visible\n").unwrap();
        let authorizer: Option<SharedAuthorizer> = Some(Arc::new(
            crate::authz::FileAuthorizer::load(&policy).unwrap(),
        ));
        std::fs::remove_file(&policy).ok();
        let ident = |name: &str| iceberg::TableIdent::from_strs(["demo", name]).unwrap();
        let mut tables = vec![ident("visible"), ident("secret")];
        let principal = Some("alice".to_string());
        tables.retain(|t| check_read_with(&authorizer, &principal, t).is_ok());
        assert_eq!(tables, vec![ident("visible")]);
        // Snapshot/Subscribe deny the same table with the same decision.
        assert!(check_read_with(&authorizer, &principal, &ident("secret")).is_err());
        // Without an authorizer (open mode) nothing is filtered.
        let mut tables = vec![ident("visible"), ident("secret")];
        tables.retain(|t| check_read_with(&None, &principal, t).is_ok());
        assert_eq!(tables.len(), 2);
    }

    #[test]
    fn read_only_write_classification() {
        // The exact predicate check_sql uses under --read-only: a statement is
        // refused unless it is positively classified read-only. Fail-closed
        // and statement-form based (never string matching), so it catches a
        // write no matter which RPC path executes it.
        let writes = |sql: &str| {
            let stmts = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
            stmts.iter().any(|stmt| !authz::is_read_only(stmt))
        };
        // Reads pass.
        assert!(!writes("SELECT * FROM demo.trips"));
        assert!(!writes("WITH t AS (SELECT 1) SELECT * FROM t"));
        assert!(!writes(
            "SELECT city, count(*) FROM demo.trips GROUP BY city"
        ));
        assert!(!writes("EXPLAIN SELECT * FROM demo.trips"));
        assert!(!writes("SHOW search_path"));
        // DML is caught — including INSERT, which executes through the DoGet
        // query flow and so is NOT covered by reject_if_read_only.
        assert!(writes("INSERT INTO demo.trips (trip_id) VALUES (1)"));
        assert!(writes("UPDATE demo.trips SET city = 'x' WHERE trip_id = 1"));
        assert!(writes("DELETE FROM demo.trips WHERE trip_id = 1"));
        assert!(writes("DROP TABLE demo.trips"));
        // DDL is caught too — required_checks emits no data-plane check for
        // these, so they would slip past a WriteData/DropTable-only test.
        assert!(writes("CREATE TABLE demo.evil AS SELECT * FROM demo.trips"));
        assert!(writes("CREATE TABLE demo.evil (x INT)"));
        assert!(writes("TRUNCATE TABLE demo.trips"));
        assert!(writes("ALTER TABLE demo.trips ADD COLUMN x INT"));
        // EXPLAIN ANALYZE executes its inner statement: read-only only when
        // that statement is.
        assert!(!writes("EXPLAIN ANALYZE SELECT * FROM demo.trips"));
        assert!(writes(
            "EXPLAIN ANALYZE INSERT INTO demo.trips (trip_id) VALUES (1)"
        ));
        // A write wrapped in a top-level query (parses as Statement::Query with
        // a write body) must NOT slip past the Query arm.
        assert!(writes(
            "WITH t AS (SELECT 1) INSERT INTO demo.trips SELECT * FROM t"
        ));
        // Benign metadata reads stay allowed (not denied by the tightening).
        assert!(!writes("SHOW TABLES"));
        assert!(!writes("DESCRIBE demo.trips"));
    }

    #[test]
    fn count_extraction_defaults_to_zero() {
        assert_eq!(count_from_batches(&[]), 0);
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "count",
            arrow::datatypes::DataType::UInt64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![42u64]))]).unwrap();
        assert_eq!(count_from_batches(&[batch]), 42);
    }
    #[test]
    fn unknown_commit_status_preserves_40003_without_retryable_aborted() {
        let status = engine_status(anyhow::anyhow!(crate::overwrite::CommitUnknown {
            message: "catalog response lost".into(),
        }));
        assert_eq!(status.code(), tonic::Code::Unknown);
        assert!(status.message().contains("40003"));
    }

    // -----------------------------------------------------------------
    // In-process Flight SQL wire tests (gate/plan agreement, ticket binding)
    // -----------------------------------------------------------------

    use arrow_flight::sql::client::FlightSqlServiceClient;
    use tonic::transport::Channel;

    /// A read under the PostgreSQL dialect (the `--` comment ends at `\r`,
    /// the rest is a block comment) and a two-table UNION under Generic
    /// (the `--` comment runs to `\n`, the block opener is commented out).
    const READ_BYPASS: &str =
        "SELECT a FROM allowed --x\r/*\nUNION ALL SELECT a FROM secret\n-- */";
    /// `SELECT 1` under the PostgreSQL dialect, an INSERT under Generic.
    const WRITE_BYPASS: &str = "--x\rSELECT 1 /*\nINSERT INTO allowed VALUES (7) --*/";

    /// Grants `read` on `demo.allowed` and nothing else, to everyone.
    struct ReadAllowedOnly;
    impl authz::Authorizer for ReadAllowedOnly {
        fn check(
            &self,
            _principal: &str,
            action: AuthzAction,
            target: &TableRef,
        ) -> authz::Decision {
            if action == AuthzAction::ReadData
                && target.namespace == "demo"
                && target.table == "allowed"
            {
                authz::Decision::Allow
            } else {
                authz::Decision::Deny {
                    action,
                    target: target.clone(),
                }
            }
        }
    }

    /// Accepts `alice` and `bob`, both with password `pw`.
    struct TwoUsers;
    impl BasicAuthVerifier for TwoUsers {
        fn verify_password(&self, user: &str, password: &str) -> bool {
            matches!(user, "alice" | "bob") && password == "pw"
        }
    }

    /// A session with `demo.allowed = [1]` and `demo.secret = [42]`
    /// (writable MemTables, column `a BIGINT`).
    fn wire_ctx(config: datafusion::execution::context::SessionConfig) -> Arc<SessionContext> {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field};
        use datafusion::catalog::MemTable;
        use datafusion::common::TableReference;

        let ctx = SessionContext::new_with_config(config);
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        for (name, value) in [("allowed", 1i64), ("secret", 42)] {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![value]))],
            )
            .unwrap();
            ctx.register_table(
                TableReference::partial("demo", name),
                Arc::new(MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap()),
            )
            .unwrap();
        }
        Arc::new(ctx)
    }

    async fn wire_service(
        ctx: Arc<SessionContext>,
        auth: Option<Arc<dyn BasicAuthVerifier>>,
        authorizer: Option<SharedAuthorizer>,
        read_only: bool,
    ) -> Arc<FlightSqlServiceImpl> {
        use iceberg::memory::MemoryCatalogBuilder;
        use iceberg::CatalogBuilder;
        let catalog: Arc<dyn iceberg::Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "test",
                    HashMap::from([("warehouse".to_string(), "memory://warehouse".to_string())]),
                )
                .await
                .unwrap(),
        );
        Arc::new(FlightSqlServiceImpl {
            ctx,
            engine: Arc::new(OverwriteEngine::for_tests(catalog, false)),
            auth,
            authorizer,
            default_namespace: DEFAULT_SCHEMA.to_string(),
            tokens: Mutex::new(HashMap::new()),
            prepared: Mutex::new(PreparedStore::new(PreparedLimits::default())),
            sql_info: build_sql_info(read_only),
            write_buffer: None,
            read_only,
            basic_tokens: Mutex::new(HashMap::new()),
            ipc_compression: None,
            throttle: Arc::new(crate::ops::AuthThrottle::default()),
            statement_timeout: None,
            max_result_bytes: None,
            rpc_limiter: None,
            subscription_limiter: subscription_limiter().unwrap(),
            planner: FlightPlanner::from_env(),
        })
    }

    /// Serve `svc` on a loopback port and return a connected channel.
    async fn serve_in_process(svc: Arc<FlightSqlServiceImpl>) -> Channel {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            tuned_flight_server()
                .add_service(FlightServiceServer::from_arc(svc))
                .serve_with_incoming(tcp_incoming(listener)),
        );
        tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap()
    }

    fn client_as(channel: &Channel, user: Option<&str>) -> FlightSqlServiceClient<Channel> {
        let mut client = FlightSqlServiceClient::new(channel.clone());
        if let Some(user) = user {
            let creds = base64::engine::general_purpose::STANDARD.encode(format!("{user}:pw"));
            client.set_header("authorization", format!("Basic {creds}"));
        }
        client
    }

    /// DoGet every endpoint of `info`; column 0 of every row, as text.
    async fn fetch(
        client: &mut FlightSqlServiceClient<Channel>,
        info: FlightInfo,
    ) -> Result<Vec<String>, String> {
        let mut out = Vec::new();
        for endpoint in info.endpoint {
            let ticket = endpoint.ticket.expect("endpoint ticket");
            out.extend(fetch_ticket(client, ticket).await?);
        }
        Ok(out)
    }

    async fn fetch_ticket(
        client: &mut FlightSqlServiceClient<Channel>,
        ticket: Ticket,
    ) -> Result<Vec<String>, String> {
        let batches: Vec<RecordBatch> = client
            .do_get(ticket)
            .await
            .map_err(|e| e.to_string())?
            .try_collect()
            .await
            .map_err(|e| e.to_string())?;
        Ok(column_text(&batches))
    }

    fn column_text(batches: &[RecordBatch]) -> Vec<String> {
        let mut out = Vec::new();
        for batch in batches {
            let col =
                arrow::compute::cast(batch.column(0), &arrow::datatypes::DataType::Utf8).unwrap();
            let col = col
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            out.extend((0..col.len()).map(|i| col.value(i).to_string()));
        }
        out
    }

    async fn table_values(ctx: &SessionContext, table: &str) -> Vec<String> {
        let batches = ctx
            .sql(&format!("SELECT a FROM demo.{table} ORDER BY a"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        column_text(&batches)
    }

    /// The gate and the planner read the same AST: a `\r`-terminated `--`
    /// comment cannot hide a UNION from ReBAC (DoGet, prepared) nor an
    /// INSERT from it (DoPut update, prepared update). The session uses the
    /// served config, so the PostgreSQL session dialect and AST planning
    /// both stand behind this.
    #[tokio::test]
    async fn flight_gates_and_plans_the_same_statement_under_rebac() {
        let ctx = wire_ctx(crate::context::session_config(Some(1)).unwrap());
        let svc = wire_service(ctx.clone(), None, Some(Arc::new(ReadAllowedOnly)), false).await;
        let channel = serve_in_process(svc).await;
        let mut client = client_as(&channel, None);

        // Sanity: the policy is live on this endpoint.
        assert!(client
            .execute("SELECT a FROM secret".into(), None)
            .await
            .is_err());
        assert!(client
            .execute_update("INSERT INTO allowed VALUES (7)".into(), None)
            .await
            .is_err());

        // Statement flow: GetFlightInfo + DoGet.
        let info = client.execute(READ_BYPASS.into(), None).await.unwrap();
        let rows = fetch(&mut client, info).await.unwrap();
        assert_eq!(
            rows,
            vec!["1".to_string()],
            "statement read leaked: {rows:?}"
        );

        // Prepared flow: create + GetFlightInfo + DoGet.
        let mut prepared = client.prepare(READ_BYPASS.into(), None).await.unwrap();
        let info = prepared.execute().await.unwrap();
        let rows = fetch(&mut client, info).await.unwrap();
        assert_eq!(
            rows,
            vec!["1".to_string()],
            "prepared read leaked: {rows:?}"
        );

        // DoPut update, plain and prepared: whatever they answer, no write.
        let _ = client.execute_update(WRITE_BYPASS.into(), None).await;
        if let Ok(mut prepared) = client.prepare(WRITE_BYPASS.into(), None).await {
            let _ = prepared.execute_update().await;
        }
        // And the query flow (ADBC runs everything as a query).
        if let Ok(info) = client.execute(WRITE_BYPASS.into(), None).await {
            let _ = fetch(&mut client, info).await;
        }
        assert_eq!(table_values(&ctx, "allowed").await, vec!["1".to_string()]);
    }

    /// AST planning on its own: a Generic-dialect session (no ReBAC, so
    /// `check_namespace` never runs) behind `--read-only` still executes
    /// only the statement the read-only gate saw.
    #[tokio::test]
    async fn read_only_flight_plans_the_checked_ast_under_a_generic_session() {
        let config = datafusion::execution::context::SessionConfig::new()
            .with_default_catalog_and_schema(CATALOG_NAME, DEFAULT_SCHEMA);
        assert!(matches!(
            config.options().sql_parser.dialect,
            datafusion::common::config::Dialect::Generic
        ));
        let ctx = wire_ctx(config);
        let svc = wire_service(ctx.clone(), None, None, true).await;
        let channel = serve_in_process(svc).await;
        let mut client = client_as(&channel, None);

        assert!(client
            .execute("INSERT INTO allowed VALUES (7)".into(), None)
            .await
            .is_err());
        let info = client.execute(WRITE_BYPASS.into(), None).await.unwrap();
        let rows = fetch(&mut client, info).await.unwrap();
        assert_eq!(
            rows,
            vec!["1".to_string()],
            "not the gated SELECT 1: {rows:?}"
        );
        let mut prepared = client.prepare(WRITE_BYPASS.into(), None).await.unwrap();
        let info = prepared.execute().await.unwrap();
        let _ = fetch(&mut client, info).await;
        assert_eq!(table_values(&ctx, "allowed").await, vec!["1".to_string()]);
    }

    /// The statement handle inside a stashed-plan ticket for `handle`, with
    /// `sql` as the ticket's text.
    fn forged_ticket(handle: &str, sql: &str) -> Ticket {
        let cmd = TicketStatementQuery {
            statement_handle: encode_plan_ticket(handle, sql).into(),
        };
        Ticket {
            ticket: cmd.as_any().encode_to_vec().into(),
        }
    }

    fn stash_handle(info: &FlightInfo) -> (Ticket, String) {
        let ticket = info.endpoint[0].ticket.clone().expect("ticket");
        let any = arrow_flight::sql::Any::decode(&*ticket.ticket).unwrap();
        let cmd: TicketStatementQuery = any.unpack().unwrap().expect("statement ticket");
        let (handle, _sql) = decode_plan_ticket(&cmd.statement_handle).unwrap();
        (ticket, handle.expect("a table-less SELECT is stashed"))
    }

    /// A stashed plan runs only for the SQL and the principal it was
    /// planned for. Another caller presenting the handle — with harmless
    /// SQL or with the owner's SQL — gets its own statement re-planned, the
    /// owner's entry stays in place, and the owner still consumes it.
    #[tokio::test]
    async fn stashed_plan_tickets_are_bound_to_sql_and_principal() {
        let ctx = wire_ctx(crate::context::session_config(Some(1)).unwrap());
        let svc = wire_service(ctx, Some(Arc::new(TwoUsers)), None, false).await;
        let channel = serve_in_process(svc.clone()).await;
        let mut alice = client_as(&channel, Some("alice"));
        let mut bob = client_as(&channel, Some("bob"));

        let alice_sql = "SELECT 'alice-only' AS v";
        let info = alice.execute(alice_sql.into(), None).await.unwrap();
        let (alice_ticket, handle) = stash_handle(&info);
        let stashed = || svc.planner.stash.lock().unwrap().contains_key(&handle);
        assert!(stashed());

        // Bob, harmless SQL, Alice's handle: Bob's statement, not Alice's plan.
        let rows = fetch_ticket(&mut bob, forged_ticket(&handle, "SELECT 'bob' AS v"))
            .await
            .unwrap();
        assert_eq!(rows, vec!["bob".to_string()]);
        assert!(stashed(), "a foreign DoGet must not consume the entry");

        // Bob, Alice's exact SQL: re-planned for Bob, entry still Alice's.
        let rows = fetch_ticket(&mut bob, forged_ticket(&handle, alice_sql))
            .await
            .unwrap();
        assert_eq!(rows, vec!["alice-only".to_string()]);
        assert!(stashed(), "the principal is part of the binding");

        // Alice, her own SQL under a different text: still not her plan.
        let rows = fetch_ticket(&mut alice, forged_ticket(&handle, "SELECT 'other' AS v"))
            .await
            .unwrap();
        assert_eq!(rows, vec!["other".to_string()]);
        assert!(stashed(), "the SQL text is part of the binding");

        // The owner's own ticket consumes it.
        let rows = fetch_ticket(&mut alice, alice_ticket).await.unwrap();
        assert_eq!(rows, vec!["alice-only".to_string()]);
        assert!(!stashed());
    }

    /// Every batch behind `info`.
    async fn fetch_batches(
        client: &mut FlightSqlServiceClient<Channel>,
        info: FlightInfo,
    ) -> Vec<RecordBatch> {
        let mut out = Vec::new();
        for endpoint in info.endpoint {
            let ticket = endpoint.ticket.expect("endpoint ticket");
            let batches: Vec<RecordBatch> = client
                .do_get(ticket)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            out.extend(batches);
        }
        out
    }

    /// Column `name` of every row, as text.
    fn text_column(batches: &[RecordBatch], name: &str) -> Vec<String> {
        let mut out = Vec::new();
        for batch in batches {
            let col = batch.column_by_name(name).expect("column");
            let col = arrow::compute::cast(col, &arrow::datatypes::DataType::Utf8).unwrap();
            let col = col
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            out.extend((0..col.len()).map(|i| col.value(i).to_string()));
        }
        out
    }

    /// What GetCatalogs, GetDbSchemas and GetTables (with table schemas)
    /// list for `client`: (catalogs, schemas, "schema.table" names, the
    /// decoded table schemas).
    async fn discovery(
        client: &mut FlightSqlServiceClient<Channel>,
    ) -> (Vec<String>, Vec<String>, Vec<String>, Vec<Schema>) {
        let info = client.get_catalogs().await.unwrap();
        let catalogs = text_column(&fetch_batches(client, info).await, "catalog_name");
        let info = client
            .get_db_schemas(CommandGetDbSchemas {
                catalog: None,
                db_schema_filter_pattern: None,
            })
            .await
            .unwrap();
        let schemas = text_column(&fetch_batches(client, info).await, "db_schema_name");
        let info = client
            .get_tables(CommandGetTables {
                catalog: None,
                db_schema_filter_pattern: None,
                table_name_filter_pattern: None,
                table_types: Vec::new(),
                include_schema: true,
            })
            .await
            .unwrap();
        let batches = fetch_batches(client, info).await;
        let tables = text_column(&batches, "db_schema_name")
            .into_iter()
            .zip(text_column(&batches, "table_name"))
            .map(|(s, t)| format!("{s}.{t}"))
            .collect();
        let mut table_schemas = Vec::new();
        for batch in &batches {
            let col = batch
                .column_by_name("table_schema")
                .expect("include_schema column")
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .expect("binary table_schema");
            for i in 0..col.len() {
                table_schemas
                    .push(arrow::ipc::convert::try_schema_from_ipc_buffer(col.value(i)).unwrap());
            }
        }
        (catalogs, schemas, tables, table_schemas)
    }

    /// Flight metadata goes through the read authorizer: a principal with a
    /// read grant on one table lists that table, its schema and its catalog,
    /// and nothing else — not the denied table next to it, not a schema
    /// holding only denied tables, not information_schema. Open mode (no
    /// authorizer) still lists everything.
    #[tokio::test]
    async fn flight_metadata_lists_only_what_the_caller_may_read() {
        use datafusion::catalog::{MemTable, MemorySchemaProvider};
        let ctx = wire_ctx(crate::context::session_config(Some(1)).unwrap());
        // A second schema whose only table is denied.
        let hidden_schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "h",
            arrow::datatypes::DataType::Utf8,
            true,
        )]));
        ctx.catalog(CATALOG_NAME)
            .unwrap()
            .register_schema("hidden", Arc::new(MemorySchemaProvider::new()))
            .unwrap();
        ctx.register_table(
            datafusion::common::TableReference::partial("hidden", "t"),
            Arc::new(MemTable::try_new(hidden_schema, vec![vec![]]).unwrap()),
        )
        .unwrap();

        let svc = wire_service(
            ctx.clone(),
            Some(Arc::new(TwoUsers)),
            Some(Arc::new(ReadAllowedOnly)),
            false,
        )
        .await;
        let channel = serve_in_process(svc).await;
        let mut alice = client_as(&channel, Some("alice"));
        let (catalogs, schemas, tables, table_schemas) = discovery(&mut alice).await;
        assert_eq!(catalogs, vec![CATALOG_NAME.to_string()]);
        assert_eq!(schemas, vec!["demo".to_string()]);
        assert_eq!(tables, vec!["demo.allowed".to_string()]);
        assert_eq!(table_schemas.len(), 1);
        let fields: Vec<&str> = table_schemas[0]
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(fields, vec!["a"]);

        // Open mode: no authorizer, nothing filtered.
        let svc = wire_service(ctx, None, None, false).await;
        let channel = serve_in_process(svc).await;
        let mut anyone = client_as(&channel, None);
        let (catalogs, schemas, tables, _) = discovery(&mut anyone).await;
        assert_eq!(catalogs, vec![CATALOG_NAME.to_string()]);
        assert!(schemas.contains(&"hidden".to_string()), "{schemas:?}");
        assert!(tables.contains(&"demo.secret".to_string()), "{tables:?}");
        assert!(tables.contains(&"hidden.t".to_string()), "{tables:?}");
    }

    /// `information_schema` over Flight SQL lists what `GetTables` lists:
    /// alice (read on `demo.allowed` only) sees neither the denied table next
    /// to it nor a schema holding only denied tables, through the statement
    /// flow and the prepared flow alike. `pg_catalog`, which cannot be
    /// filtered per principal, is refused, and so is a write that reads
    /// `information_schema`. Open mode still lists everything.
    #[tokio::test]
    async fn flight_information_schema_lists_only_what_the_caller_may_read() {
        use datafusion::catalog::{MemTable, MemorySchemaProvider};
        let ctx = wire_ctx(crate::context::session_config(Some(1)).unwrap());
        let hidden_schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "ssn",
            arrow::datatypes::DataType::Utf8,
            true,
        )]));
        ctx.catalog(CATALOG_NAME)
            .unwrap()
            .register_schema("hidden", Arc::new(MemorySchemaProvider::new()))
            .unwrap();
        ctx.register_table(
            datafusion::common::TableReference::partial("hidden", "t"),
            Arc::new(MemTable::try_new(hidden_schema, vec![vec![]]).unwrap()),
        )
        .unwrap();

        const COLUMNS: &str = "SELECT table_schema || '.' || table_name || '.' || column_name \
             FROM information_schema.columns WHERE table_schema IN ('demo', 'hidden') ORDER BY 1";
        const TABLES: &str = "SELECT table_schema || '.' || table_name \
             FROM information_schema.tables WHERE table_schema IN ('demo', 'hidden') ORDER BY 1";
        const SCHEMAS: &str = "SELECT schema_name FROM information_schema.schemata \
             WHERE schema_name IN ('demo', 'hidden') ORDER BY 1";

        let svc = wire_service(
            ctx.clone(),
            Some(Arc::new(TwoUsers)),
            Some(Arc::new(ReadAllowedOnly)),
            false,
        )
        .await;
        let channel = serve_in_process(svc).await;
        let mut alice = client_as(&channel, Some("alice"));
        for (sql, expected) in [
            (COLUMNS, vec!["demo.allowed.a"]),
            (TABLES, vec!["demo.allowed"]),
            (SCHEMAS, vec!["demo"]),
        ] {
            let info = alice.execute(sql.into(), None).await.unwrap();
            let rows = fetch(&mut alice, info).await.unwrap();
            assert_eq!(rows, expected, "statement flow leaked: {sql}");

            let mut prepared = alice.prepare(sql.into(), None).await.unwrap();
            let info = prepared.execute().await.unwrap();
            let rows = fetch(&mut alice, info).await.unwrap();
            assert_eq!(rows, expected, "prepared flow leaked: {sql}");
        }

        let refused = alice
            .execute("SELECT relname FROM pg_catalog.pg_class".into(), None)
            .await
            .expect_err("pg_catalog must be refused with an authorizer");
        let refused = refused.to_string();
        assert!(refused.contains("pg_catalog is not served"), "{refused}");

        let refused = alice
            .execute_update(
                "INSERT INTO demo.allowed SELECT count(*) FROM information_schema.tables".into(),
                None,
            )
            .await
            .expect_err("a write reading information_schema must be refused");
        assert!(
            refused.to_string().contains("information_schema"),
            "{refused}"
        );

        // Open mode: no authorizer, nothing filtered.
        let svc = wire_service(ctx, None, None, false).await;
        let channel = serve_in_process(svc).await;
        let mut anyone = client_as(&channel, None);
        let info = anyone.execute(TABLES.into(), None).await.unwrap();
        let rows = fetch(&mut anyone, info).await.unwrap();
        assert_eq!(rows, vec!["demo.allowed", "demo.secret", "hidden.t"]);
    }

    // -----------------------------------------------------------------
    // Prepared statements: owner binding, idle TTL, caps
    // -----------------------------------------------------------------

    /// `msg` with `user`'s per-RPC Basic credentials (password `pw`).
    fn as_user<T>(msg: T, user: &str) -> Request<T> {
        let mut request = Request::new(msg);
        let creds = base64::engine::general_purpose::STANDARD.encode(format!("{user}:pw"));
        request
            .metadata_mut()
            .insert("authorization", format!("Basic {creds}").parse().unwrap());
        request
    }

    /// Every prepared-statement RPC `user` can send for `handle`, on the raw
    /// Flight client (the Flight SQL client hides handles): GetFlightInfo,
    /// DoGet, DoPut bind, DoPut update and Close, each as its Status.
    async fn prepared_rpcs_as(
        channel: &Channel,
        user: &str,
        handle: &str,
    ) -> Vec<(&'static str, Result<(), Status>)> {
        use arrow_flight::flight_service_client::FlightServiceClient;
        let mut raw = FlightServiceClient::new(channel.clone());
        let query = CommandPreparedStatementQuery {
            prepared_statement_handle: handle.to_string().into_bytes().into(),
        };
        let update = CommandPreparedStatementUpdate {
            prepared_statement_handle: handle.to_string().into_bytes().into(),
        };
        let mut out = Vec::new();

        let info = raw
            .get_flight_info(as_user(
                FlightDescriptor::new_cmd(query.as_any().encode_to_vec()),
                user,
            ))
            .await
            .map(|_| ());
        out.push(("get_flight_info", info));

        let ticket = Ticket {
            ticket: query.as_any().encode_to_vec().into(),
        };
        let get = match raw.do_get(as_user(ticket, user)).await {
            Ok(response) => {
                let mut stream = response.into_inner();
                let mut result = Ok(());
                while let Some(next) = stream.next().await {
                    if let Err(status) = next {
                        result = Err(status);
                        break;
                    }
                }
                result
            }
            Err(status) => Err(status),
        };
        out.push(("do_get", get));

        for (name, cmd) in [
            ("bind", query.as_any().encode_to_vec()),
            ("update", update.as_any().encode_to_vec()),
        ] {
            // What the Flight SQL client sends: the descriptor on an empty
            // parameter schema message.
            let data: Vec<arrow_flight::FlightData> = FlightDataEncoderBuilder::new()
                .with_schema(Arc::new(Schema::empty()))
                .with_flight_descriptor(Some(FlightDescriptor::new_cmd(cmd)))
                .build(stream::iter(Vec::<Result<RecordBatch, FlightError>>::new()))
                .try_collect()
                .await
                .unwrap();
            let put = match raw.do_put(as_user(stream::iter(data), user)).await {
                Ok(response) => {
                    let mut stream = response.into_inner();
                    let mut result = Ok(());
                    while let Some(next) = stream.next().await {
                        if let Err(status) = next {
                            result = Err(status);
                            break;
                        }
                    }
                    result
                }
                Err(status) => Err(status),
            };
            out.push((name, put));
        }

        let close = ActionClosePreparedStatementRequest {
            prepared_statement_handle: handle.to_string().into_bytes().into(),
        };
        let action = Action {
            r#type: "ClosePreparedStatement".to_string(),
            body: close.as_any().encode_to_vec().into(),
        };
        let closed = match raw.do_action(as_user(action, user)).await {
            Ok(response) => {
                let mut stream = response.into_inner();
                let mut result = Ok(());
                while let Some(next) = stream.next().await {
                    if let Err(status) = next {
                        result = Err(status);
                        break;
                    }
                }
                result
            }
            Err(status) => Err(status),
        };
        out.push(("close", closed));
        out
    }

    /// The only handle in the listener's prepared store.
    fn only_handle(svc: &FlightSqlServiceImpl) -> String {
        let store = svc.prepared.lock().unwrap();
        assert_eq!(store.entries.len(), 1);
        store.entries.keys().next().unwrap().clone()
    }

    /// A prepared statement belongs to its creator: another principal's
    /// get-info, execute, bind and update get the very error an unknown
    /// handle gets, close is a no-op, and none of it touches the entry —
    /// the owner then still executes and closes it.
    #[tokio::test]
    async fn prepared_statements_are_bound_to_their_creator() {
        let ctx = wire_ctx(crate::context::session_config(Some(1)).unwrap());
        let svc = wire_service(ctx, Some(Arc::new(TwoUsers)), None, false).await;
        let channel = serve_in_process(svc.clone()).await;
        let mut alice = client_as(&channel, Some("alice"));

        let mut prepared = alice
            .prepare("SELECT a FROM allowed".into(), None)
            .await
            .unwrap();
        let handle = only_handle(&svc);
        let snapshot = |svc: &FlightSqlServiceImpl| {
            let store = svc.prepared.lock().unwrap();
            let entry = store.entries.get(&handle).expect("entry still present");
            (
                entry.owner.clone(),
                entry.last_used,
                entry.params.len(),
                entry.plan.is_some(),
            )
        };
        let before = snapshot(&svc);
        assert_eq!(before.0.as_deref(), Some("alice"));

        let unknown = format!("unknown prepared statement {handle}");
        for (rpc, result) in prepared_rpcs_as(&channel, "bob", &handle).await {
            if rpc == "close" {
                assert!(result.is_ok(), "close is a no-op: {result:?}");
                continue;
            }
            let status = result.expect_err(rpc);
            assert_eq!(status.code(), tonic::Code::NotFound, "{rpc}: {status:?}");
            assert_eq!(
                status.message(),
                unknown,
                "{rpc}: not the unknown-handle error"
            );
        }
        assert_eq!(snapshot(&svc), before, "bob's calls touched alice's entry");

        // A handle nobody created answers identically.
        let other = uuid::Uuid::new_v4().to_string();
        for (rpc, result) in prepared_rpcs_as(&channel, "bob", &other).await {
            if rpc != "close" {
                assert_eq!(
                    result.expect_err(rpc).message(),
                    format!("unknown prepared statement {other}")
                );
            }
        }

        // The owner still runs and closes it.
        let info = prepared.execute().await.unwrap();
        assert_eq!(
            fetch(&mut alice, info).await.unwrap(),
            vec!["1".to_string()]
        );
        prepared.close().await.unwrap();
        assert!(svc.prepared.lock().unwrap().entries.is_empty());
    }

    /// An idle prepared statement expires: the owner's next call is
    /// NOT_FOUND and the entry is gone; use keeps a statement alive.
    #[tokio::test]
    async fn prepared_statements_expire_when_idle() {
        let ctx = wire_ctx(crate::context::session_config(Some(1)).unwrap());
        let svc = wire_service(ctx, Some(Arc::new(TwoUsers)), None, false).await;
        svc.prepared.lock().unwrap().limits.idle_ttl = Duration::from_secs(60);
        let channel = serve_in_process(svc.clone()).await;
        let mut alice = client_as(&channel, Some("alice"));
        let mut prepared = alice
            .prepare("SELECT a FROM allowed".into(), None)
            .await
            .unwrap();
        let handle = only_handle(&svc);
        let backdate = |by: Duration| {
            let mut store = svc.prepared.lock().unwrap();
            let entry = store.entries.get_mut(&handle).unwrap();
            entry.last_used = Instant::now().checked_sub(by).unwrap();
        };

        // Idle for less than the TTL: still served, and the clock resets.
        backdate(Duration::from_secs(59));
        let info = prepared.execute().await.unwrap();
        assert_eq!(
            fetch(&mut alice, info).await.unwrap(),
            vec!["1".to_string()]
        );
        assert!(
            svc.prepared.lock().unwrap().entries[&handle]
                .last_used
                .elapsed()
                < Duration::from_secs(30)
        );

        // Idle past the TTL: gone.
        backdate(Duration::from_secs(61));
        let (rpc, result) = prepared_rpcs_as(&channel, "alice", &handle)
            .await
            .into_iter()
            .next()
            .unwrap();
        let status = result.expect_err(rpc);
        assert_eq!(status.code(), tonic::Code::NotFound);
        assert!(svc.prepared.lock().unwrap().entries.is_empty());
    }

    /// The listener-wide cap refuses a new statement with
    /// RESOURCE_EXHAUSTED instead of evicting another principal's; a
    /// principal at its own cap replaces its least recently used one.
    #[tokio::test]
    async fn prepared_statement_caps_are_enforced() {
        let ctx = wire_ctx(crate::context::session_config(Some(1)).unwrap());
        let svc = wire_service(ctx, Some(Arc::new(TwoUsers)), None, false).await;
        svc.prepared.lock().unwrap().limits = PreparedLimits::new(60, 1, 1).unwrap();
        let channel = serve_in_process(svc.clone()).await;
        let mut alice = client_as(&channel, Some("alice"));
        let mut bob = client_as(&channel, Some("bob"));

        alice.prepare("SELECT 1".into(), None).await.unwrap();
        let first = only_handle(&svc);
        let err = bob.prepare("SELECT 2".into(), None).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("too many open prepared statements"),
            "{err}"
        );
        assert_eq!(only_handle(&svc), first, "bob evicted alice's statement");

        // Alice at her own cap: her new statement replaces her old one.
        alice.prepare("SELECT 3".into(), None).await.unwrap();
        let second = only_handle(&svc);
        assert_ne!(second, first);
        assert_eq!(
            svc.prepared.lock().unwrap().entries[&second]
                .owner
                .as_deref(),
            Some("alice")
        );
    }

    fn dummy_prepared(owner: &str) -> Prepared {
        Prepared {
            owner: Some(owner.to_string()),
            last_used: Instant::now(),
            sql: "SELECT 1".to_string(),
            params: Vec::new(),
            schema: Arc::new(Schema::empty()),
            plan: None,
        }
    }

    #[test]
    fn prepared_store_evicts_only_the_owners_least_recently_used() {
        let mut store = PreparedStore::new(PreparedLimits::new(60, 2, 3).unwrap());
        store.insert("a1".into(), dummy_prepared("alice")).unwrap();
        store.insert("a2".into(), dummy_prepared("alice")).unwrap();
        store.insert("b1".into(), dummy_prepared("bob")).unwrap();
        // a2 is alice's least recently used.
        let ago = |s| Instant::now().checked_sub(Duration::from_secs(s)).unwrap();
        store.entries.get_mut("a1").unwrap().last_used = ago(1);
        store.entries.get_mut("a2").unwrap().last_used = ago(2);
        store.entries.get_mut("b1").unwrap().last_used = ago(30);
        store.insert("a3".into(), dummy_prepared("alice")).unwrap();
        let mut keys: Vec<_> = store.entries.keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, ["a1", "a3", "b1"]);
        // Full listener: carol is refused, nobody is evicted.
        let err = store
            .insert("c1".into(), dummy_prepared("carol"))
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        assert_eq!(store.entries.len(), 3);
        // Idle entries are dropped first, which makes room.
        store.entries.get_mut("b1").unwrap().last_used = ago(61);
        store.insert("c1".into(), dummy_prepared("carol")).unwrap();
        assert!(!store.entries.contains_key("b1"));
        // Foreign access is NOT_FOUND and leaves the entry alone.
        let before = store.entries["c1"].last_used;
        let bob = Some("bob".to_string());
        assert_eq!(
            store.get_mut("c1", &bob).err().unwrap().code(),
            tonic::Code::NotFound
        );
        store.remove("c1", &bob);
        assert_eq!(store.entries["c1"].last_used, before);
    }

    #[test]
    fn prepared_limits_are_validated() {
        assert!(PreparedLimits::new(0, 1, 1).is_err());
        assert!(PreparedLimits::new(1, 0, 1).is_err());
        assert!(PreparedLimits::new(1, 2, 1).is_err());
        assert_eq!(
            PreparedLimits::new(900, 256, 4096).unwrap(),
            PreparedLimits::default()
        );
    }
}

#[cfg(test)]
#[path = "flight_plan_tests.rs"]
mod plan_reexecution_tests;
