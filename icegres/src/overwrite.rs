//! Copy-on-write write engine over Iceberg (SPEC B2/B3/B4/B5), zero data
//! replication: a sequence of buffered operations against one table becomes
//! ONE new Iceberg snapshot that reuses every untouched data file and
//! rewrites only the files that actually contain affected rows.
//!
//! Three entry points share the same snapshot-production core
//! ([`prepare_commit`]):
//!
//! * [`OverwriteEngine::execute`] — one autocommit UPDATE/DELETE
//!   (B2/B3), anchored at the current `main` snapshot with bounded
//!   refresh-and-retry on optimistic-concurrency conflicts;
//! * [`OverwriteEngine::insert_enforced`] — one autocommit INSERT under
//!   `--enforce-pk` (B5): uniqueness is validated against the same snapshot
//!   the commit is anchored to, and a 409 retry re-validates against fresh
//!   metadata, so two racing INSERTs of the same key can never both land;
//! * [`OverwriteEngine::commit_pinned`] — an explicit transaction's COMMIT
//!   (B4): the whole buffered op list (appends + UPDATE/DELETE, in statement
//!   order) is applied as one snapshot anchored at the snapshot pinned at
//!   BEGIN. NO retry: if `main` moved since BEGIN the commit aborts with a
//!   serialization failure (first-committer-wins snapshot isolation) —
//!   retrying silently would invalidate the row counts already reported to
//!   the client at statement time.
//!
//! # Why hand-rolled snapshot production
//!
//! The pinned iceberg-rust 0.9.1 `Transaction` API exposes only
//! `fast_append` — there is no overwrite/rewrite-files action, and
//! `TableCommit`'s constructor is `pub(crate)`, so `Catalog::update_table`
//! cannot be fed a hand-built commit. All the *building blocks* are public,
//! however: `ManifestWriterBuilder` (ADDED/EXISTING/DELETED entries),
//! `ManifestListWriter`, `Snapshot`/`TableUpdate`/`TableRequirement`, and
//! the data-file writer stack. This module assembles them exactly the way
//! `Transaction`'s own `SnapshotProducer` does (see iceberg-0.9.1
//! `src/transaction/snapshot.rs`) and commits the result through the
//! Iceberg REST protocol (`POST /v1/{prefix}/namespaces/{ns}/tables/{tbl}`,
//! which Lakekeeper implements in full, including snapshot refs).
//!
//! # Algorithm (per prepared commit)
//!
//! 1. Caller supplies a freshly-loaded table; its current `main` snapshot id
//!    becomes the optimistic-concurrency anchor.
//! 2. If the op list contains any UPDATE/DELETE (or a PK must be enforced),
//!    every live data file is read once and the DML ops are folded over its
//!    rows in statement order; the file is classified **kept** (no op
//!    matched — the common case, zero-copy), **removed** (nothing survived),
//!    or **rewritten**. Append-only op lists skip the file scan entirely.
//! 3. Buffered append batches are themselves folded through every DML op
//!    that came *after* them in the transaction, then written (together with
//!    rewritten survivors) to new Parquet file(s) with the standard
//!    iceberg-rust writer stack.
//! 4. A new manifest records ADDED/EXISTING/DELETED entries; manifests whose
//!    files are all kept are carried into the new manifest list untouched.
//! 5. The new snapshot (`append`, `overwrite`, or `delete`) is committed
//!    with requirements `assert-table-uuid` + `assert-ref-snapshot-id
//!    main=<anchor>`.
//!
//! # Atomicity, durability, concurrency
//!
//! The catalog commit is the *only* mutation: readers see either the old
//! snapshot or the new one, never an intermediate state — this is what makes
//! a multi-statement transaction's COMMIT atomic per table. Parquet/Avro
//! files written by a failed or abandoned attempt are unreferenced by any
//! snapshot and therefore harmless orphans (standard Iceberg semantics).
//! Time travel keeps working: pre-commit snapshots and their files are never
//! mutated.
//!
//! Setting `ICEGRES_DML_INJECT_CONFLICT=1` (test-only knob) deliberately
//! corrupts the first attempt's `assert-ref-snapshot-id` requirement in
//! [`OverwriteEngine::execute`] so the catalog rejects it with 409, proving
//! the server-side check and the refresh-and-retry path end to end (used by
//! icegres/tests/e2e.sh).
//!
//! # Primary-key enforcement (SPEC B5, opt-in via `--enforce-pk`)
//!
//! A table declares its key with the table property
//! `icegres.primary-key = "col[,col...]"`. When enforcement is on and a
//! commit appends rows or rewrites a PK column, the FINAL row set's key
//! columns (kept files are read key-columns-only) are checked for NULLs and
//! duplicates before the commit is posted; violations abort with Postgres
//! sqlstates 23502/23505. Because the check runs against the very snapshot
//! the commit is anchored to, a concurrent writer cannot sneak a duplicate
//! past it: either the check saw their rows, or the commit 409s and the
//! retry re-checks. Enforcement is off by default — it makes every INSERT
//! read the key columns of every live data file.
//!
//! # Bounds & limitations (fail loudly, never wrong)
//!
//! * Format v2, unpartitioned tables, Parquet data files, no delete
//!   manifests — anything else is rejected before any write.
//! * Deterministic row-local DML streams decoded batches from ranged Parquet
//!   reads. Unsupported expression forms fall back to one decoded file.
//!   Up to two compressed row groups during prefix replay, writer buffers,
//!   transaction rows and the final PK set remain outside the query memory pool.
//! * Predicates/assignment values must be self-contained row expressions:
//!   subqueries are rejected (they would otherwise be evaluated per-file
//!   and yield wrong answers).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context as _, Result};
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{
    DataType, Field, Int64Type, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
};
use datafusion::datasource::MemTable;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::arrow::{parquet_to_arrow_schema, PARQUET_FIELD_ID_META_KEY};
use datafusion::parquet::file::metadata::{FooterTail, ParquetMetaDataReader};
use datafusion::parquet::file::FOOTER_SIZE;
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::arrow::{schema_to_arrow_schema, FieldMatchMode};
use iceberg::spec::{
    DataFile, DataFileFormat, FormatVersion, ManifestContentType, ManifestFile, ManifestListWriter,
    ManifestWriter, ManifestWriterBuilder, Operation, Snapshot, SnapshotReference,
    SnapshotRetention, Summary, MAIN_BRANCH, UNASSIGNED_SEQUENCE_NUMBER,
};
use iceberg::table::Table;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, TableIdent, TableRequirement, TableUpdate};
use iceberg_catalog_rest::CommitTableRequest;
use uuid::Uuid;

use crate::context::CATALOG_NAME;
use crate::CatalogOpts;

mod streaming;

/// Upper bound on optimistic-concurrency attempts (initial try + retries
/// after 409 conflicts) for AUTOCOMMIT statements. Each retry recomputes
/// from fresh table metadata. Explicit transactions never retry (see
/// [`OverwriteEngine::commit_pinned`]).
pub const MAX_COMMIT_ATTEMPTS: u32 = 3;

/// Table property naming the enforced primary-key columns (comma-separated).
pub const PK_PROPERTY: &str = "icegres.primary-key";

/// The Iceberg REST capability identifier for the multi-table transaction
/// endpoint, exactly as advertised in `GET /v1/config`'s `endpoints` array
/// (spec form: `"<HTTP verb> <path template>"`).
const TXN_COMMIT_ENDPOINT: &str = "POST /v1/{prefix}/transactions/commit";

/// What a DML statement does to matched rows.
#[derive(Debug, Clone)]
pub enum DmlKind {
    /// Remove matched rows.
    Delete,
    /// Rewrite matched rows: `(column, value-expression SQL)` pairs.
    Update { assignments: Vec<(String, String)> },
}

/// A validated, engine-ready UPDATE/DELETE statement.
#[derive(Debug, Clone)]
pub struct DmlStatement {
    pub kind: DmlKind,
    /// Iceberg namespace (single level, e.g. "demo").
    pub namespace: String,
    /// Table name within the namespace.
    pub table: String,
    /// Optional table alias from the original statement (needed so a
    /// predicate like `t.fare > 5` keeps resolving).
    pub alias: Option<String>,
    /// WHERE clause SQL (absent = all rows match).
    pub predicate: Option<String>,
}

/// One buffered operation against a table, in statement order.
#[derive(Debug, Clone)]
pub enum TableOp {
    /// Rows appended by INSERT (already aligned to the table Arrow schema).
    Append(Vec<RecordBatch>),
    /// Data files already written to object storage, to be included in the
    /// ADDED set of this commit without buffering their rows. Used by the
    /// streaming ingest path, which writes the upload straight to Parquet as
    /// it arrives rather than materializing every batch first.
    AppendFiles(Vec<DataFile>),
    /// A buffered UPDATE/DELETE.
    Dml(DmlStatement),
}

/// A constraint violation (opt-in PK enforcement), carrying the Postgres
/// sqlstate the wire layer should answer with (23502/23505).
#[derive(Debug)]
pub struct ConstraintViolation {
    pub sqlstate: &'static str,
    pub message: String,
}

impl std::fmt::Display for ConstraintViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}
impl std::error::Error for ConstraintViolation {}

/// A transaction COMMIT lost the optimistic-concurrency race (another
/// writer moved `main` after BEGIN). Maps to Postgres sqlstate 40001
/// (serialization_failure) on the wire; the client should retry the whole
/// transaction.
#[derive(Debug)]
pub struct CommitConflict {
    pub message: String,
}

impl std::fmt::Display for CommitConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}
impl std::error::Error for CommitConflict {}

/// The catalog may have committed, but neither the response nor retained
/// metadata establishes the outcome. Callers must reconcile instead of retrying.
#[derive(Debug)]
pub struct CommitUnknown {
    pub message: String,
}

impl std::fmt::Display for CommitUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for CommitUnknown {}

/// Write requests include the response body in their deadline. Never retry an
/// ambiguous POST automatically. Reconciliation has a separate, short budget.
const DEFAULT_WRITE_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 3_000;
const RECONCILE_TIMEOUT: Duration = Duration::from_secs(5);

fn positive_timeout(name: &str, default_ms: u64) -> Result<Duration> {
    let millis = match std::env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .with_context(|| format!("{name} must be a positive integer"))?,
        Err(std::env::VarError::NotPresent) => default_ms,
        Err(e) => return Err(e.into()),
    };
    if millis == 0 {
        bail!("{name} must be positive; catalog write deadlines cannot be disabled");
    }
    Ok(Duration::from_millis(millis))
}

fn commit_http_client(token: Option<&str>) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(positive_timeout(
            "ICEGRES_CATALOG_CONNECT_TIMEOUT_MS",
            DEFAULT_CONNECT_TIMEOUT_MS,
        )?)
        .timeout(positive_timeout(
            "ICEGRES_CATALOG_WRITE_TIMEOUT_MS",
            DEFAULT_WRITE_TIMEOUT_MS,
        )?)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never());
    if let Some(token) = token {
        use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION};
        let mut headers = HeaderMap::new();
        let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
            .context("--catalog-token is not a valid HTTP header value")?;
        value.set_sensitive(true);
        headers.insert(AUTHORIZATION, value);
        builder = builder.default_headers(headers);
    }
    builder
        .build()
        .context("failed to build the catalog commit HTTP client")
}

/// Result of a committed (or no-op) DML statement.
#[derive(Debug)]
pub struct DmlOutcome {
    /// Rows deleted/updated.
    pub rows: u64,
    /// Commit attempts consumed (1 = no conflict).
    pub attempts: u32,
    /// New snapshot id; `None` when nothing matched (no commit was made).
    pub snapshot_id: Option<i64>,
}

/// Executes copy-on-write commits against one Iceberg REST catalog.
pub struct OverwriteEngine {
    catalog: Arc<dyn Catalog>,
    http: reqwest::Client,
    /// REST base, e.g. `http://127.0.0.1:8181/catalog`.
    catalog_uri: String,
    /// Catalog path prefix from `GET /v1/config` (may be empty).
    prefix: String,
    /// Opt-in PK enforcement (`--enforce-pk`); when off, `pk_columns`
    /// always answers `None` and no enforcement work happens anywhere.
    enforce_pk: bool,
    /// Snapshot ref (branch) every commit anchors to and publishes on
    /// (`--branch`, SPEC D6). Default `main` — byte-for-byte the historical
    /// behavior. A non-`main` branch must already exist on the target table
    /// (`icegres branch create`); commits carry
    /// `assert-ref-snapshot-id <branch>=<head>` so two servers on different
    /// branches of the same table never conflict with each other.
    branch: String,
    /// Whether the catalog implements the multi-table transaction endpoint
    /// (`POST /v1/{prefix}/transactions/commit`). Seeded from the config
    /// response's `endpoints` capability list when the catalog advertises
    /// one (Lakekeeper does); otherwise resolved on first use by an explicit
    /// DATA-FREE probe ([`Self::probe_txn_endpoint`]) — never learned from a
    /// real commit's response, so a commit-level 404 (e.g. a missing table)
    /// or a transient routing failure can never poison this cache. Unset =
    /// unknown yet.
    txn_endpoint: OnceLock<bool>,
}

#[cfg(test)]
impl OverwriteEngine {
    /// An engine for in-process wire tests that never commit through it:
    /// no `/v1/config` handshake, and a catalog URI nothing listens on.
    pub(crate) fn for_tests(catalog: Arc<dyn Catalog>, enforce_pk: bool) -> Self {
        OverwriteEngine {
            catalog,
            http: reqwest::Client::new(),
            catalog_uri: "http://127.0.0.1:9/catalog".to_string(),
            prefix: String::new(),
            enforce_pk,
            branch: "main".to_string(),
            txn_endpoint: OnceLock::from(true),
        }
    }
}

#[cfg(test)]
impl OverwriteEngine {
    /// An engine for in-process wire tests that DO commit: through `url`,
    /// a [`test_commit_server`].
    pub(crate) fn for_tests_at(catalog: Arc<dyn Catalog>, url: String) -> Self {
        OverwriteEngine {
            catalog_uri: url,
            ..Self::for_tests(catalog, false)
        }
    }
}

/// A scripted Iceberg REST commit endpoint for wire tests: it answers the
/// next `conflicts` commits 409 (after `conflict_delay_ms`, running
/// `on_conflict` first), and publishes every other one into `catalog` (the
/// way a REST catalog would) before answering 200.
#[cfg(test)]
pub(crate) mod test_commit_server {
    use super::*;
    use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[derive(Default)]
    pub(crate) struct Script {
        pub conflicts: AtomicU32,
        pub conflict_delay_ms: AtomicU64,
        pub on_conflict: Option<Box<dyn Fn() + Send + Sync>>,
        /// Commits answered so far (409s included).
        pub requests: AtomicU32,
    }

    /// Start the endpoint; returns its base URL.
    pub(crate) async fn start(catalog: Arc<dyn Catalog>, script: Arc<Script>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serve(socket, catalog.clone(), script.clone()));
            }
        });
        url
    }

    async fn serve(
        mut socket: tokio::net::TcpStream,
        catalog: Arc<dyn Catalog>,
        script: Arc<Script>,
    ) {
        let mut bytes = Vec::new();
        let mut buf = [0u8; 4096];
        let (offset, length) = loop {
            let Ok(n) = socket.read(&mut buf).await else {
                return;
            };
            if n == 0 {
                return;
            }
            bytes.extend_from_slice(&buf[..n]);
            if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&bytes[..end]).to_ascii_lowercase();
                let length: usize = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length:"))
                    .map_or(0, |v| v.trim().parse().unwrap());
                break (end + 4, length);
            }
        };
        while bytes.len() < offset + length {
            let Ok(n) = socket.read(&mut buf).await else {
                return;
            };
            if n == 0 {
                return;
            }
            bytes.extend_from_slice(&buf[..n]);
        }
        script.requests.fetch_add(1, Ordering::SeqCst);
        let conflict = script
            .conflicts
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        let status = if conflict {
            if let Some(hook) = &script.on_conflict {
                hook();
            }
            let delay = script.conflict_delay_ms.load(Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(delay)).await;
            "409 Conflict"
        } else {
            let body: serde_json::Value =
                serde_json::from_slice(&bytes[offset..offset + length]).unwrap();
            let changes = body
                .get("table-changes")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_else(|| vec![body]);
            for change in changes {
                let request: CommitTableRequest = serde_json::from_value(change).unwrap();
                let table = catalog
                    .load_table(request.identifier.as_ref().unwrap())
                    .await
                    .unwrap();
                for requirement in &request.requirements {
                    requirement.check(Some(table.metadata())).unwrap();
                }
                let mut builder = table.metadata().clone().into_builder(None);
                for update in &request.updates {
                    builder = update.clone().apply(builder).unwrap();
                }
                builder
                    .build()
                    .unwrap()
                    .metadata
                    .write_to(table.file_io(), table.metadata_location().unwrap())
                    .await
                    .unwrap();
            }
            "200 OK"
        };
        let response =
            format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        let _ = socket.write_all(response.as_bytes()).await;
    }
}

impl OverwriteEngine {
    /// Build an engine over an already-connected catalog, resolving the REST
    /// path prefix from `GET /v1/config?warehouse=...` (same handshake the
    /// REST catalog client performs). `branch = None` means `main`.
    pub async fn connect(
        catalog: Arc<dyn Catalog>,
        opts: &CatalogOpts,
        enforce_pk: bool,
        branch: Option<String>,
    ) -> Result<Self> {
        // Custom write requests share finite deadlines and the static bearer.
        // OAuth client-credential refresh remains owned by the read catalog.
        let http = commit_http_client(opts.catalog_token.as_deref())?;
        let config_url = format!(
            "{}/v1/config?warehouse={}",
            opts.catalog_uri.trim_end_matches('/'),
            urlencode(&opts.warehouse)
        );
        let config: serde_json::Value = http
            .get(&config_url)
            .send()
            .await
            .with_context(|| format!("failed to fetch catalog config from {config_url}"))?
            .error_for_status()
            .with_context(|| format!("catalog config request rejected ({config_url})"))?
            .json()
            .await
            .context("catalog config response is not JSON")?;
        let prefix = config
            .pointer("/overrides/prefix")
            .or_else(|| config.pointer("/defaults/prefix"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        // Multi-table transaction capability. Test-only knob
        // ICEGRES_TXN_DISABLE_ATOMIC forces the "catalog lacks the endpoint"
        // path so the ordered fallback (and strict-mode refusal) stays
        // e2e-provable against a catalog that DOES support it.
        let txn_endpoint = OnceLock::new();
        if std::env::var_os("ICEGRES_TXN_DISABLE_ATOMIC").is_some() {
            tracing::warn!(
                "ICEGRES_TXN_DISABLE_ATOMIC set (test-only): treating the catalog as if it \
                 lacked {TXN_COMMIT_ENDPOINT:?}"
            );
            let _ = txn_endpoint.set(false);
        } else if let Some(endpoints) = config.get("endpoints").and_then(|v| v.as_array()) {
            // The catalog advertises its capabilities: trust the list.
            let supported = endpoints
                .iter()
                .any(|e| e.as_str() == Some(TXN_COMMIT_ENDPOINT));
            let _ = txn_endpoint.set(supported);
        }
        Ok(Self {
            catalog,
            http,
            catalog_uri: opts.catalog_uri.trim_end_matches('/').to_string(),
            prefix,
            enforce_pk,
            branch: branch.unwrap_or_else(|| MAIN_BRANCH.to_string()),
            txn_endpoint,
        })
    }

    /// Whether `--enforce-pk` is on for this engine.
    pub fn enforce_pk(&self) -> bool {
        self.enforce_pk
    }

    /// The connected catalog (metadata-only callers — branch diff/merge —
    /// load tables through the same client the engine commits with).
    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }

    /// The snapshot ref this engine commits to (`main` by default).
    pub fn branch(&self) -> &str {
        &self.branch
    }

    /// Whether this engine writes to the `main` branch (the default mode,
    /// where autocommit INSERTs without PK enforcement may use the stock
    /// fast_append path).
    pub fn is_main_branch(&self) -> bool {
        self.branch == MAIN_BRANCH
    }

    /// The enforced PK columns of `table`, or `None` when enforcement is off
    /// or the table declares no `icegres.primary-key` property. Unknown
    /// columns in the property are a loud error, never silently ignored.
    pub fn pk_columns(&self, table: &Table) -> Result<Option<Vec<String>>> {
        if !self.enforce_pk {
            return Ok(None);
        }
        pk_columns_of(table)
    }

    /// Execute one AUTOCOMMIT DML statement: classify/rewrite data files,
    /// produce an overwrite snapshot, and commit it via the REST catalog
    /// with bounded optimistic-concurrency retries.
    pub async fn execute(&self, stmt: &DmlStatement) -> Result<DmlOutcome> {
        let ident = TableIdent::from_strs([stmt.namespace.as_str(), stmt.table.as_str()])
            .map_err(|e| anyhow!("bad table identifier: {e}"))?;
        let ops = [TableOp::Dml(stmt.clone())];
        let mut conflicts: Vec<String> = Vec::new();
        let mut original_identity = None;
        for attempt in 1..=MAX_COMMIT_ATTEMPTS {
            // ICEGRES_QUERY_TIMING write budget: one line per attempt, so the
            // retry loop's cost is visible as extra `commit_attempt` records.
            let attempt_started = crate::timing::enabled().then(Instant::now);
            let table = self
                .catalog
                .load_table(&ident)
                .await
                .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
            match original_identity {
                Some(identity) => validate_write_identity(&table, identity)?,
                None => original_identity = Some(WriteIdentity::of(&table)),
            }
            let pk = self.pk_columns(&table)?;
            let prepared = prepare_commit(&table, &ops, pk.as_deref(), &self.branch, None)
                .await
                .with_context(|| format!("DML against {ident} failed"))?;
            let Some(mut prepared) = prepared else {
                // Nothing matched: Postgres semantics — succeed with 0 rows,
                // commit nothing.
                return Ok(DmlOutcome {
                    rows: 0,
                    attempts: attempt,
                    snapshot_id: None,
                });
            };
            // Test-only conflict injection: corrupt the ref requirement on
            // the FIRST attempt so the server's optimistic-concurrency check
            // rejects it and the retry path is exercised for real.
            if attempt == 1 && std::env::var_os("ICEGRES_DML_INJECT_CONFLICT").is_some() {
                corrupt_ref_requirement(&mut prepared.request);
                tracing::warn!(
                    "ICEGRES_DML_INJECT_CONFLICT set: sabotaging attempt 1's \
                     assert-ref-snapshot-id to force a 409"
                );
            }
            let rows = prepared.rows_by_op[0];
            match self
                .post_commit(&stmt.namespace, &stmt.table, &prepared.request)
                .await?
            {
                CommitOutcome::Committed => {
                    if let Some(t) = attempt_started {
                        crate::timing::record("commit_attempt", t.elapsed());
                    }
                    tracing::info!(
                        table = %ident,
                        rows,
                        snapshot_id = prepared.snapshot_id,
                        attempt,
                        "DML committed (copy-on-write overwrite snapshot)"
                    );
                    return Ok(DmlOutcome {
                        rows,
                        attempts: attempt,
                        snapshot_id: Some(prepared.snapshot_id),
                    });
                }
                CommitOutcome::Conflict(msg) => {
                    if let Some(t) = attempt_started {
                        crate::timing::record("commit_retry", t.elapsed());
                    }
                    tracing::warn!(
                        table = %ident,
                        attempt,
                        "commit conflict (409), refreshing metadata and retrying: {msg}"
                    );
                    conflicts.push(msg);
                }
            }
        }
        Err(anyhow!(CommitConflict {
            message: format!(
                "DML on {ident} lost the optimistic-concurrency race {MAX_COMMIT_ATTEMPTS} times; \
             giving up (no partial effects were committed). Conflicts: {}",
                conflicts.join(" | ")
            ),
        }))
    }

    /// Commit one AUTOCOMMIT INSERT under PK enforcement. The uniqueness
    /// check runs against the same snapshot the commit is anchored to; a 409
    /// retry reloads fresh metadata and re-checks, so racing duplicate
    /// INSERTs cannot both land (one commits, the other sees the committed
    /// row on retry and fails with 23505).
    ///
    /// `preloaded`: the table the CALLER just loaded (txn.rs loads it to
    /// resolve the PK/branch routing decision) — attempt 1 anchors to it
    /// instead of paying a second, redundant `load_table` microseconds
    /// later. Semantics unchanged: the commit's `assert-ref-snapshot-id`
    /// requirement is the real guard, and every RETRY reloads fresh
    /// metadata exactly as before.
    pub async fn insert_enforced(
        &self,
        ident: &TableIdent,
        batches: Vec<RecordBatch>,
        preloaded: Option<Table>,
    ) -> Result<DmlOutcome> {
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let ops = [TableOp::Append(batches)];
        let mut conflicts: Vec<String> = Vec::new();
        let mut preloaded = preloaded;
        let mut original_identity = None;
        for attempt in 1..=MAX_COMMIT_ATTEMPTS {
            // Same per-attempt timing record as `execute` (write budget).
            let attempt_started = crate::timing::enabled().then(Instant::now);
            let table = match preloaded.take() {
                Some(t) => t,
                None => self
                    .catalog
                    .load_table(ident)
                    .await
                    .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?,
            };
            match original_identity {
                Some(identity) => validate_write_identity(&table, identity)?,
                None => original_identity = Some(WriteIdentity::of(&table)),
            }
            let pk = self.pk_columns(&table)?;
            let prepared = prepare_commit(&table, &ops, pk.as_deref(), &self.branch, None)
                .await
                .with_context(|| format!("INSERT into {ident} failed"))?;
            let Some(prepared) = prepared else {
                return Ok(DmlOutcome {
                    rows: 0,
                    attempts: attempt,
                    snapshot_id: None,
                });
            };
            match self
                .post_commit(
                    &ident.namespace().to_url_string(),
                    ident.name(),
                    &prepared.request,
                )
                .await?
            {
                CommitOutcome::Committed => {
                    if let Some(t) = attempt_started {
                        crate::timing::record("commit_attempt", t.elapsed());
                    }
                    return Ok(DmlOutcome {
                        rows,
                        attempts: attempt,
                        snapshot_id: Some(prepared.snapshot_id),
                    });
                }
                CommitOutcome::Conflict(msg) => {
                    if let Some(t) = attempt_started {
                        crate::timing::record("commit_retry", t.elapsed());
                    }
                    tracing::warn!(
                        table = %ident,
                        attempt,
                        "INSERT commit conflict (409), re-validating against fresh metadata: {msg}"
                    );
                    conflicts.push(msg);
                }
            }
        }
        Err(anyhow!(CommitConflict {
            message: format!(
                "INSERT into {ident} lost the optimistic-concurrency race {MAX_COMMIT_ATTEMPTS} \
             times; giving up (no partial effects were committed). Conflicts: {}",
                conflicts.join(" | ")
            ),
        }))
    }

    /// Stream-append a batch stream into an existing table as ONE fast-append
    /// commit, holding only the current batch (plus the small per-file
    /// metadata) in memory — never the whole upload. This is the bulk-ingest
    /// path: the Flight DoPut stream is written straight to Parquet as it
    /// arrives, so peak memory is bounded by the rolling writer's target file
    /// size regardless of ingest volume.
    ///
    /// The data files are written ONCE, before the commit loop. On an
    /// optimistic-concurrency conflict the retry only re-runs the metadata
    /// commit against fresh table state — the already-durable data files are
    /// never re-encoded. Atomicity is preserved: either the single snapshot
    /// lands or nothing does (a lost race leaves the files as unreferenced
    /// orphans that GC reclaims). Constrained ingestion is refused before
    /// consuming the stream because this path cannot validate uniqueness.
    pub async fn append_stream<S>(&self, ident: &TableIdent, stream: S) -> Result<DmlOutcome>
    where
        S: futures::Stream<Item = Result<RecordBatch>>,
    {
        use futures::StreamExt;

        // Anchor the writer to the load-time schema; data files carry field
        // ids, so a later commit against refreshed metadata stays sound.
        let table = self
            .catalog
            .load_table(ident)
            .await
            .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
        self.reject_constrained_ingest(&table)?;
        let original_identity = WriteIdentity::of(&table);
        let arrow_target: ArrowSchemaRef = Arc::new(
            schema_to_arrow_schema(table.metadata().current_schema())
                .map_err(|e| anyhow!("schema conversion failed: {e}"))?,
        );
        let commit_uuid = Uuid::new_v4();
        let mut writer = new_data_writer(&table, &commit_uuid).await?;
        let mut rows: u64 = 0;
        futures::pin_mut!(stream);
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            rows += batch.num_rows() as u64;
            let aligned = align_batch(&batch, &arrow_target)?;
            writer
                .write(aligned)
                .await
                .map_err(|e| anyhow!("failed to write ingested rows: {e}"))?;
        }
        let data_files = writer
            .close()
            .await
            .map_err(|e| anyhow!("failed to close ingest data writer: {e}"))?;
        if rows == 0 || data_files.is_empty() {
            return Ok(DmlOutcome {
                rows: 0,
                attempts: 0,
                snapshot_id: None,
            });
        }

        // Commit the pre-written files as a fast append, with the same
        // optimistic-concurrency retry as the other write paths. prepare_commit
        // borrows the ops each attempt (it clones the DataFile metadata into the
        // manifest), so the files are reused across retries without rewriting.
        let ops = [TableOp::AppendFiles(data_files)];
        let mut conflicts: Vec<String> = Vec::new();
        for attempt in 1..=MAX_COMMIT_ATTEMPTS {
            let table = self
                .catalog
                .load_table(ident)
                .await
                .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
            validate_write_identity(&table, original_identity)?;
            self.reject_constrained_ingest(&table)?;
            let prepared = prepare_commit(&table, &ops, None, &self.branch, None)
                .await
                .with_context(|| format!("ingest into {ident} failed"))?;
            let Some(prepared) = prepared else {
                return Ok(DmlOutcome {
                    rows: 0,
                    attempts: attempt,
                    snapshot_id: None,
                });
            };
            match self
                .post_commit(
                    &ident.namespace().to_url_string(),
                    ident.name(),
                    &prepared.request,
                )
                .await?
            {
                CommitOutcome::Committed => {
                    return Ok(DmlOutcome {
                        rows,
                        attempts: attempt,
                        snapshot_id: Some(prepared.snapshot_id),
                    });
                }
                CommitOutcome::Conflict(msg) => {
                    tracing::warn!(
                        table = %ident,
                        attempt,
                        "ingest commit conflict (409), re-committing against fresh metadata: {msg}"
                    );
                    conflicts.push(msg);
                }
            }
        }
        Err(anyhow!(CommitConflict {
            message: format!(
                "ingest into {ident} lost the optimistic-concurrency race \
             {MAX_COMMIT_ATTEMPTS} times; giving up (the written data files are \
             unreferenced orphans, reclaimed by GC). Conflicts: {}",
                conflicts.join(" | ")
            ),
        }))
    }

    fn reject_constrained_ingest(&self, table: &Table) -> Result<()> {
        if self.pk_columns(table)?.is_some() {
            return Err(anyhow!(ConstraintViolation {
                sqlstate: "0A000",
                message: "bulk ingestion into a primary-key-enforced table is not supported; use INSERT so uniqueness is validated".into(),
            }));
        }
        Ok(())
    }

    /// Commit a transaction's buffered op list for one table as ONE snapshot
    /// anchored at the snapshot pinned at BEGIN (`expected_head`, the head of
    /// this engine's branch at pin time).
    ///
    /// NO retry on conflict: statement-level results (row counts, reads)
    /// were computed against the pin, so if the branch moved the only honest
    /// outcome is a serialization failure ([`CommitConflict`], wire sqlstate
    /// 40001) — exactly what Postgres REPEATABLE READ does. Returns the new
    /// snapshot id, or `None` when the ops net out to no change.
    pub async fn commit_pinned(
        &self,
        ident: &TableIdent,
        expected_head: Option<i64>,
        expected_identity: WriteIdentity,
        ops: &[TableOp],
    ) -> Result<Option<i64>> {
        // Fresh metadata supplies sequence numbers; retained identity and
        // snapshot requirements protect the original transaction pin. If the branch already moved, abort
        // cheaply before doing any work (the POSTed requirement is the real
        // guard).
        let table = self
            .catalog
            .load_table(ident)
            .await
            .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
        validate_write_identity(&table, expected_identity)?;
        let fresh_head = branch_head(table.metadata(), &self.branch)?.map(|s| s.snapshot_id());
        if fresh_head != expected_head {
            let show = |s: Option<i64>| {
                s.map(|id| id.to_string())
                    .unwrap_or_else(|| "<none>".to_string())
            };
            return Err(anyhow!(CommitConflict {
                message: format!(
                    "could not serialize access due to concurrent update: table {ident} \
                     (branch {}) moved from snapshot {} (pinned at BEGIN) to {}; retry \
                     the transaction",
                    self.branch,
                    show(expected_head),
                    show(fresh_head)
                ),
            }));
        }
        let pk = self.pk_columns(&table)?;
        let prepared = prepare_commit(&table, ops, pk.as_deref(), &self.branch, None)
            .await
            .with_context(|| format!("transaction COMMIT against {ident} failed"))?;
        let Some(prepared) = prepared else {
            return Ok(None);
        };
        match self
            .post_commit(
                &ident.namespace().to_url_string(),
                ident.name(),
                &prepared.request,
            )
            .await?
        {
            CommitOutcome::Committed => {
                tracing::info!(
                    table = %ident,
                    snapshot_id = prepared.snapshot_id,
                    ops = ops.len(),
                    "transaction committed (single composed snapshot)"
                );
                Ok(Some(prepared.snapshot_id))
            }
            CommitOutcome::Conflict(msg) => Err(anyhow!(CommitConflict {
                message: format!(
                    "could not serialize access due to concurrent update: catalog rejected \
                     the commit for {ident} (409): {msg}; retry the transaction"
                ),
            })),
        }
    }

    /// Commit a transaction's buffered op lists for SEVERAL tables as ONE
    /// atomic multi-table catalog transaction
    /// (`POST /v1/{prefix}/transactions/commit`, Iceberg REST spec;
    /// implemented by Lakekeeper). Per table the request carries exactly the
    /// requirements/updates [`commit_pinned`] would post — including the
    /// `assert-ref-snapshot-id <branch>=<pin>` anchor — so the semantics are
    /// the single-table semantics, made all-or-nothing across tables:
    ///
    /// * every table commits, or NONE does (the catalog checks all
    ///   requirements against freshly-loaded metadata before touching
    ///   anything, and applies all pointer swaps in one transaction);
    /// * any conflict (a branch moved since its pin) is a
    ///   [`CommitConflict`] → wire sqlstate 40001, retryable because
    ///   nothing was applied;
    /// * NO retry, same reason as [`commit_pinned`]: statement-time row
    ///   counts were computed against the pins.
    ///
    /// Returns [`MultiTableCommit::Unsupported`] — with nothing applied AND
    /// nothing staged — when the catalog does not implement the endpoint
    /// (known from the config capability list, or resolved here by a
    /// data-free probe BEFORE any table is prepared); the caller falls back
    /// to the ordered per-table path (or refuses, in strict mode) without a
    /// single data file having been written twice.
    pub async fn commit_pinned_multi(
        &self,
        tables: &[(&TableIdent, Option<i64>, WriteIdentity, &[TableOp])],
    ) -> Result<MultiTableCommit> {
        // Resolve the endpoint capability BEFORE staging (writing Parquet
        // for) any table: when unknown this costs one data-free probe, so an
        // unsupported catalog is discovered — and strict mode can refuse —
        // with zero staging work done.
        if !self.probe_txn_endpoint().await? {
            return Ok(MultiTableCommit::Unsupported);
        }
        // Prepare every table first (all data/manifest files durable before
        // any catalog mutation), with the same cheap pre-check as
        // commit_pinned so a stale pin aborts before staging N tables.
        let mut prepared_all: Vec<Option<PreparedCommit>> = Vec::with_capacity(tables.len());
        for (ident, expected_head, expected_identity, ops) in tables {
            let table = self
                .catalog
                .load_table(ident)
                .await
                .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
            validate_write_identity(&table, *expected_identity)?;
            let fresh_head = branch_head(table.metadata(), &self.branch)?.map(|s| s.snapshot_id());
            if fresh_head != *expected_head {
                let show = |s: Option<i64>| {
                    s.map(|id| id.to_string())
                        .unwrap_or_else(|| "<none>".to_string())
                };
                return Err(anyhow!(CommitConflict {
                    message: format!(
                        "could not serialize access due to concurrent update: table {ident} \
                         (branch {}) moved from snapshot {} (pinned at BEGIN) to {}; nothing \
                         was applied — retry the transaction",
                        self.branch,
                        show(*expected_head),
                        show(fresh_head)
                    ),
                }));
            }
            let pk = self.pk_columns(&table)?;
            let prepared = prepare_commit(&table, ops, pk.as_deref(), &self.branch, None)
                .await
                .with_context(|| format!("transaction COMMIT against {ident} failed"))?;
            prepared_all.push(prepared);
        }
        let live: Vec<&PreparedCommit> = prepared_all.iter().flatten().collect();
        if live.is_empty() {
            // Every table's ops net out to no change: nothing to commit.
            return Ok(MultiTableCommit::Committed);
        }
        let requests: Vec<&CommitTableRequest> = live.iter().map(|p| &p.request).collect();
        match self.post_transaction(&requests).await? {
            TxnCommitOutcome::Committed => {
                let snapshot_ids: Vec<i64> = live.iter().map(|p| p.snapshot_id).collect();
                tracing::info!(
                    tables = tables.len(),
                    committed = live.len(),
                    snapshot_ids = ?snapshot_ids,
                    "transaction committed atomically via transactions/commit \
                     (one all-or-nothing multi-table catalog commit)"
                );
                Ok(MultiTableCommit::Committed)
            }
            TxnCommitOutcome::Conflict(msg) => Err(anyhow!(CommitConflict {
                message: format!(
                    "could not serialize access due to concurrent update: catalog rejected \
                     the multi-table transaction commit (409): {msg}; nothing was applied — \
                     retry the transaction"
                ),
            })),
            TxnCommitOutcome::Unsupported => Ok(MultiTableCommit::Unsupported),
        }
    }

    /// POST an externally-prepared commit (see [`prepare_commit`]) for
    /// `ident`. Used by the write buffer's group-commit flusher, which
    /// needs the prepare/post split so it can tag in-flight rows with the
    /// new snapshot id between the two steps (buffer.rs).
    pub async fn post_prepared(
        &self,
        ident: &TableIdent,
        prepared: &PreparedCommit,
    ) -> Result<CommitOutcome> {
        self.post_commit(
            &ident.namespace().to_url_string(),
            ident.name(),
            &prepared.request,
        )
        .await
    }

    /// Create branch `name` on `ident` pointing at `at_snapshot` (must exist
    /// in the table's metadata) or, when `None`, at the current `main` head.
    /// Zero-copy: the commit only adds a snapshot ref — no data or metadata
    /// file is rewritten. The `assert-ref-snapshot-id <name>=null`
    /// requirement makes the create atomic: if the ref already exists the
    /// catalog answers 409 and this fails loudly. When forking from `main`'s
    /// head (no `at_snapshot`), the request additionally anchors
    /// `assert-ref-snapshot-id main=<head>` so the branch is guaranteed to
    /// fork the head that was actually read — a concurrent commit yields a
    /// clean 409 (retry) instead of silently branching a superseded state.
    /// An explicit `at_snapshot` carries no main anchor: the user chose the
    /// snapshot, main is free to move. Returns the snapshot id the new
    /// branch points at.
    pub async fn create_branch(
        &self,
        ident: &TableIdent,
        name: &str,
        at_snapshot: Option<i64>,
    ) -> Result<i64> {
        anyhow::ensure!(
            name != MAIN_BRANCH,
            "branch {MAIN_BRANCH:?} always exists; pick another name"
        );
        let table = self
            .catalog
            .load_table(ident)
            .await
            .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
        let metadata = table.metadata();
        let src = match at_snapshot {
            Some(id) => {
                anyhow::ensure!(
                    metadata.snapshot_by_id(id).is_some(),
                    "snapshot {id} does not exist in table {ident}"
                );
                id
            }
            None => metadata.current_snapshot_id().ok_or_else(|| {
                anyhow!("table {ident} has no snapshot yet; write to it before branching")
            })?,
        };
        let request =
            set_branch_ref_request(ident, metadata.uuid(), name, src, at_snapshot.is_none());
        match self
            .post_commit(&ident.namespace().to_url_string(), ident.name(), &request)
            .await?
        {
            CommitOutcome::Committed => Ok(src),
            CommitOutcome::Conflict(msg) => bail!(
                "branch {name:?} already exists on {ident}, or main moved concurrently \
                 (nothing was applied — retry the create): {msg}"
            ),
        }
    }

    /// Drop branch `name` from `ident`. Zero-copy and non-destructive: only
    /// the ref is removed; the snapshots it pointed at stay in table
    /// metadata (time travel keeps working) until snapshot expiry. Anchored
    /// with `assert-ref-snapshot-id <name>=<head>` so a concurrent commit to
    /// the branch is never silently discarded. Returns the head the branch
    /// pointed at when dropped.
    pub async fn drop_branch(&self, ident: &TableIdent, name: &str) -> Result<i64> {
        anyhow::ensure!(
            name != MAIN_BRANCH,
            "refusing to drop {MAIN_BRANCH:?} — it is the table's default branch"
        );
        let table = self
            .catalog
            .load_table(ident)
            .await
            .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
        let head = table
            .metadata()
            .snapshot_for_ref(name)
            .ok_or_else(|| anyhow!("branch {name:?} does not exist on table {ident}"))?
            .snapshot_id();
        let request = remove_branch_ref_request(ident, table.metadata().uuid(), name, head);
        match self
            .post_commit(&ident.namespace().to_url_string(), ident.name(), &request)
            .await?
        {
            CommitOutcome::Committed => Ok(head),
            CommitOutcome::Conflict(msg) => bail!(
                "branch {name:?} on {ident} moved while dropping it (concurrent commit?): {msg}"
            ),
        }
    }

    /// Every table in the catalog — NESTED namespaces included: the Iceberg
    /// REST `list_namespaces` answers one level per call, so this walks the
    /// namespace tree depth-first (`list_namespaces(Some(parent))` per
    /// namespace), accumulating tables at every level. A visited set guards
    /// (defensively) against a catalog answering cyclic or duplicated
    /// listings; the result is sorted by qualified name for deterministic
    /// whole-lakehouse operations.
    pub async fn list_all_tables(&self) -> Result<Vec<TableIdent>> {
        let mut out: Vec<TableIdent> = Vec::new();
        let mut visited: HashSet<iceberg::NamespaceIdent> = HashSet::new();
        let mut stack: Vec<iceberg::NamespaceIdent> = self
            .catalog
            .list_namespaces(None)
            .await
            .map_err(|e| anyhow!("failed to list namespaces: {e}"))?;
        while let Some(ns) = stack.pop() {
            if !visited.insert(ns.clone()) {
                // Defensive: a misbehaving catalog repeating a namespace (or
                // cycling) must not loop or double-count.
                continue;
            }
            let tables = self
                .catalog
                .list_tables(&ns)
                .await
                .map_err(|e| anyhow!("failed to list tables of namespace {ns:?}: {e}"))?;
            out.extend(tables);
            let children = self
                .catalog
                .list_namespaces(Some(&ns))
                .await
                .map_err(|e| anyhow!("failed to list child namespaces of {ns:?}: {e}"))?;
            stack.extend(children);
        }
        out.sort_by_key(|i| i.to_string());
        Ok(out)
    }

    /// `icegres branch create-all`: create branch `name` on EVERY table in
    /// the catalog in ONE atomic multi-table transaction — a
    /// consistent-or-nothing cross-table cut of the whole lakehouse. Each
    /// table carries the `assert-ref-snapshot-id <name>=null` creation guard
    /// AND an `assert-ref-snapshot-id main=<head captured at load>` anchor:
    /// the commit succeeds only if every captured `main` head is STILL
    /// current at commit time, so the cut can never show half of a
    /// concurrent (even atomic multi-table) commit that landed between the
    /// per-table loads — any such race is a clean 409 with nothing applied
    /// (retry the create-all). A table without a snapshot cannot hold a
    /// ref at all (Iceberg refs point at snapshots) and is SKIPPED — the cut
    /// covers every table that has history; skipped tables are returned so
    /// the caller can warn loudly. Requires a catalog that implements
    /// `transactions/commit`; without it the command errors cleanly rather
    /// than applying a partial cut. Returns the branched
    /// `(table, snapshot_id)` pairs plus the skipped (snapshot-less) tables.
    #[allow(clippy::type_complexity)]
    pub async fn create_branch_all(
        &self,
        name: &str,
    ) -> Result<(Vec<(TableIdent, i64)>, Vec<TableIdent>)> {
        anyhow::ensure!(
            name != MAIN_BRANCH,
            "branch {MAIN_BRANCH:?} always exists; pick another name"
        );
        let idents = self.list_all_tables().await?;
        anyhow::ensure!(!idents.is_empty(), "the catalog has no tables to branch");
        let mut requests: Vec<CommitTableRequest> = Vec::with_capacity(idents.len());
        let mut branched: Vec<(TableIdent, i64)> = Vec::with_capacity(idents.len());
        let mut skipped: Vec<TableIdent> = Vec::new();
        for ident in &idents {
            let table = self
                .catalog
                .load_table(ident)
                .await
                .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
            let metadata = table.metadata();
            let Some(src) = metadata.current_snapshot_id() else {
                skipped.push(ident.clone());
                continue;
            };
            // Branch source is always main's head here: anchor main to the
            // captured head so a torn cross-table cut is impossible.
            requests.push(set_branch_ref_request(
                ident,
                metadata.uuid(),
                name,
                src,
                true,
            ));
            branched.push((ident.clone(), src));
        }
        anyhow::ensure!(
            !branched.is_empty(),
            "no table in the catalog has a snapshot yet, so branch {name:?} cannot point \
             anywhere (write to at least one table first)"
        );
        let refs: Vec<&CommitTableRequest> = requests.iter().collect();
        match self.post_transaction(&refs).await? {
            TxnCommitOutcome::Committed => Ok((branched, skipped)),
            TxnCommitOutcome::Conflict(msg) => bail!(
                "branch {name:?} already exists on at least one table, or a table's main \
                 head moved between load and commit (the per-table \
                 `assert-ref-snapshot-id main=<captured head>` anchors reject a torn \
                 cross-table cut) — the whole-lakehouse create is all-or-nothing and \
                 NOTHING was applied; retry the create-all: {msg}"
            ),
            TxnCommitOutcome::Unsupported => bail!(
                "the catalog does not implement the multi-table transaction endpoint \
                 ({TXN_COMMIT_ENDPOINT:?}), so a whole-lakehouse branch cannot be created \
                 atomically; NOTHING was applied. Create branches per table instead: \
                 icegres branch create <table> {name}"
            ),
        }
    }

    /// `icegres branch drop-all`: remove branch `name` from every table that
    /// has it, in ONE atomic multi-table transaction (each removal anchored
    /// with `assert-ref-snapshot-id <name>=<head>`, so a concurrent commit
    /// to the branch aborts the whole request with nothing applied).
    /// Tables without the ref are skipped; if NO table has it, errors.
    /// Returns the dropped `(table, head)` pairs plus the skipped count.
    pub async fn drop_branch_all(&self, name: &str) -> Result<(Vec<(TableIdent, i64)>, usize)> {
        anyhow::ensure!(
            name != MAIN_BRANCH,
            "refusing to drop {MAIN_BRANCH:?} — it is every table's default branch"
        );
        let idents = self.list_all_tables().await?;
        let mut requests: Vec<CommitTableRequest> = Vec::new();
        let mut dropped: Vec<(TableIdent, i64)> = Vec::new();
        let mut skipped = 0usize;
        for ident in &idents {
            let table = self
                .catalog
                .load_table(ident)
                .await
                .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
            let Some(head) = table
                .metadata()
                .snapshot_for_ref(name)
                .map(|s| s.snapshot_id())
            else {
                skipped += 1;
                continue;
            };
            requests.push(remove_branch_ref_request(
                ident,
                table.metadata().uuid(),
                name,
                head,
            ));
            dropped.push((ident.clone(), head));
        }
        anyhow::ensure!(
            !dropped.is_empty(),
            "branch {name:?} does not exist on any table in the catalog"
        );
        let refs: Vec<&CommitTableRequest> = requests.iter().collect();
        match self.post_transaction(&refs).await? {
            TxnCommitOutcome::Committed => Ok((dropped, skipped)),
            TxnCommitOutcome::Conflict(msg) => bail!(
                "branch {name:?} moved on at least one table while dropping it (concurrent \
                 commit?) — the whole-lakehouse drop is all-or-nothing and NOTHING was \
                 applied: {msg}"
            ),
            TxnCommitOutcome::Unsupported => bail!(
                "the catalog does not implement the multi-table transaction endpoint \
                 ({TXN_COMMIT_ENDPOINT:?}), so a whole-lakehouse branch drop cannot be \
                 applied atomically; NOTHING was applied. Drop branches per table instead: \
                 icegres branch drop <table> {name}"
            ),
        }
    }

    /// `icegres branch merge --execute`: fast-forward ref `to` to ref
    /// `from`'s head on every planned table in ONE atomic multi-table
    /// transaction. Each table's request pins BOTH observed heads —
    /// `assert-ref-snapshot-id <to>=<to_head>` (the fast-forward
    /// eligibility itself: `to` must still sit at the fork point) and
    /// `assert-ref-snapshot-id <from>=<from_head>` (the merged state is
    /// exactly the one the plan reported) — so a foreign commit racing the
    /// merge on EITHER ref makes the whole transaction a clean 409 with
    /// NOTHING applied (first-committer-wins; re-plan and retry). A single
    /// planned table posts the identical request through the plain
    /// per-table commit endpoint instead, so `--table` merges work against
    /// catalogs without `transactions/commit`; multi-table sets require the
    /// endpoint and error cleanly otherwise (never a partial fast-forward).
    pub async fn merge_fast_forward_all(
        &self,
        from: &str,
        to: &str,
        moves: &[FastForwardMove],
    ) -> Result<()> {
        anyhow::ensure!(!moves.is_empty(), "no tables to merge");
        let mut requests: Vec<CommitTableRequest> = Vec::with_capacity(moves.len());
        for mv in moves {
            requests.push(fast_forward_request(mv, from, to));
        }
        // Test-only race injection (same pattern as ICEGRES_DML_INJECT_CONFLICT):
        // corrupt the pinned heads so the catalog's requirement check answers a
        // REAL server-side 409 — proving the whole merge aborts cleanly when a
        // foreign commit lands between plan and commit.
        if std::env::var_os("ICEGRES_MERGE_INJECT_CONFLICT").is_some() {
            for request in &mut requests {
                corrupt_ref_requirement(request);
            }
            tracing::warn!(
                "ICEGRES_MERGE_INJECT_CONFLICT set (test-only): sabotaging the merge's \
                 pinned to/from heads to force a 409"
            );
        }
        if let [request] = requests.as_slice() {
            // One table: the plain requirement-checked commit endpoint carries
            // the identical request (works on any REST catalog).
            let ident = request
                .identifier
                .clone()
                .expect("fast_forward_request always sets the identifier");
            return match self
                .post_commit(&ident.namespace().to_url_string(), ident.name(), request)
                .await?
            {
                CommitOutcome::Committed => Ok(()),
                CommitOutcome::Conflict(msg) => bail!(
                    "branch {to:?} or {from:?} on {ident} moved between plan and commit \
                     (a foreign commit won the race) — NOTHING was applied; re-run the \
                     merge: {msg}"
                ),
            };
        }
        let refs: Vec<&CommitTableRequest> = requests.iter().collect();
        match self.post_transaction(&refs).await? {
            TxnCommitOutcome::Committed => Ok(()),
            TxnCommitOutcome::Conflict(msg) => bail!(
                "branch {to:?} or {from:?} moved on at least one table between plan and \
                 commit (a foreign commit won the race) — the merge is all-or-nothing \
                 and NOTHING was applied; re-run the merge: {msg}"
            ),
            TxnCommitOutcome::Unsupported => bail!(
                "the catalog does not implement the multi-table transaction endpoint \
                 ({TXN_COMMIT_ENDPOINT:?}), so a multi-table merge cannot commit \
                 atomically; NOTHING was applied. Merge one table at a time instead: \
                 icegres branch merge {from} {to} --table <ns.table> --execute"
            ),
        }
    }

    /// Expire old snapshots of `ident`, keeping the newest `keep_last` by
    /// commit timestamp plus every snapshot that is still reachable from a
    /// branch/tag ref (so time-travel over live refs and the current head
    /// never break). Metadata-only: the removed snapshots' data/manifest
    /// files are left in object storage — `icegres maintain remove-orphans`
    /// (maintain.rs) reclaims them — but they drop out of table metadata so
    /// `$snapshots` shrinks and metadata stops growing unbounded. Anchored with `assert-table-uuid`
    /// and a `assert-ref-snapshot-id main=<head>` guard so a snapshot written
    /// concurrently is never expired out from under the writer. Returns the
    /// number of snapshots removed.
    pub async fn expire_snapshots(&self, ident: &TableIdent, keep_last: usize) -> Result<usize> {
        let table = self
            .catalog
            .load_table(ident)
            .await
            .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
        let metadata = table.metadata();

        // Snapshots still reachable from a ref must always be kept, regardless
        // of age — expiring them would strand the branch/tag on a missing
        // snapshot. The current head is ref-referenced by `main`, so this
        // also protects it.
        let referenced: HashSet<i64> = self
            .list_refs(ident)
            .await?
            .into_iter()
            .map(|(_, id, _)| id)
            .collect();

        // Newest-first by commit time; ties broken by id for determinism.
        let mut ordered: Vec<(i64, i64)> = metadata
            .snapshots()
            .map(|s| (s.timestamp_ms(), s.snapshot_id()))
            .collect();
        ordered.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));

        // Keep the newest `keep_last` plus everything a ref points at.
        let mut keep: HashSet<i64> = referenced.clone();
        for (_, id) in ordered.iter().take(keep_last) {
            keep.insert(*id);
        }

        let expire: Vec<i64> = ordered
            .iter()
            .map(|(_, id)| *id)
            .filter(|id| !keep.contains(id))
            .collect();
        if expire.is_empty() {
            return Ok(0);
        }

        let head = metadata.current_snapshot_id();
        let mut requirements = vec![TableRequirement::UuidMatch {
            uuid: metadata.uuid(),
        }];
        // If the table has a main head, pin it so a concurrent append (which
        // moves main) forces us to reload and recompute rather than expiring a
        // stale set.
        if let Some(head) = head {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: Some(head),
            });
        }
        let request = CommitTableRequest {
            identifier: Some(ident.clone()),
            requirements,
            updates: vec![TableUpdate::RemoveSnapshots {
                snapshot_ids: expire.clone(),
            }],
        };
        match self
            .post_commit(&ident.namespace().to_url_string(), ident.name(), &request)
            .await?
        {
            CommitOutcome::Committed => Ok(expire.len()),
            CommitOutcome::Conflict(msg) => bail!(
                "table {ident} changed while expiring snapshots (concurrent commit?); \
                 retry: {msg}"
            ),
        }
    }

    /// List every snapshot ref (branch/tag) of `ident` as
    /// `(name, snapshot_id, type)` tuples, `main` first then sorted by name.
    /// Read through the raw REST metadata because iceberg-rust 0.9.1 exposes
    /// no public accessor for the full refs map.
    pub async fn list_refs(&self, ident: &TableIdent) -> Result<Vec<(String, i64, String)>> {
        let prefix_seg = if self.prefix.is_empty() {
            String::new()
        } else {
            format!("/{}", urlencode(&self.prefix))
        };
        let url = format!(
            "{}/v1{}/namespaces/{}/tables/{}",
            self.catalog_uri,
            prefix_seg,
            urlencode(&ident.namespace().to_url_string()),
            urlencode(ident.name())
        );
        let body: serde_json::Value = self
            .http
            .get(&url)
            .send()
            .await
            .with_context(|| format!("failed to load table metadata from {url}"))?
            .error_for_status()
            .with_context(|| format!("catalog rejected metadata request for {ident}"))?
            .json()
            .await
            .context("table metadata response is not JSON")?;
        let refs = body
            .pointer("/metadata/refs")
            .and_then(|v| v.as_object())
            .cloned()
            .unwrap_or_default();
        let mut out: Vec<(String, i64, String)> = refs
            .into_iter()
            .filter_map(|(name, r)| {
                let id = r.get("snapshot-id").and_then(|v| v.as_i64())?;
                let kind = r
                    .get("type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("branch")
                    .to_string();
                Some((name, id, kind))
            })
            .collect();
        out.sort_by(|a, b| {
            (a.0 != MAIN_BRANCH)
                .cmp(&(b.0 != MAIN_BRANCH))
                .then_with(|| a.0.cmp(&b.0))
        });
        Ok(out)
    }

    /// POST the commit to the REST catalog. 2xx = committed, 409 = conflict
    /// (caller retries), anything else = hard error.
    ///
    /// Every local commit attempt flows through here (sync DML, PK-enforced
    /// INSERT, transaction COMMIT's per-table fallback, buffer flush,
    /// branch/maintenance commits), so this is where freshness mode's
    /// read-your-own-writes invalidation lives: after the POST completes
    /// the table's cached snapshot is invalidated (freshness.rs) so the
    /// next read on this server observes the commit synchronously.
    /// Invalidation is unconditional — a transport error is AMBIGUOUS (the
    /// commit may have landed) and even a clean 409 costs at most one extra
    /// catalog check on the next scan. No-op in default mode.
    async fn post_commit(
        &self,
        namespace: &str,
        table: &str,
        request: &CommitTableRequest,
    ) -> Result<CommitOutcome> {
        // Write-budget stage (b): the Iceberg REST commit round trip. One
        // cached-bool load when ICEGRES_QUERY_TIMING is unset.
        let started = crate::timing::enabled().then(Instant::now);
        let result = self.post_commit_inner(namespace, table, request).await;
        if let Some(t) = started {
            crate::timing::record("catalog_post", t.elapsed());
        }
        crate::freshness::invalidate_key(&crate::freshness::commit_key(namespace, table));
        result
    }

    async fn post_commit_inner(
        &self,
        namespace: &str,
        table: &str,
        request: &CommitTableRequest,
    ) -> Result<CommitOutcome> {
        let prefix_seg = if self.prefix.is_empty() {
            String::new()
        } else {
            format!("/{}", urlencode(&self.prefix))
        };
        let url = format!(
            "{}/v1{}/namespaces/{}/tables/{}",
            self.catalog_uri,
            prefix_seg,
            urlencode(namespace),
            urlencode(table)
        );
        self.send_commit(&url, serde_json::to_value(request)?, &[request])
            .await
    }

    /// Settle a buffered commit whose outcome came back unknown, from the
    /// table's history ([`commit_evidence`]). `candidates` are every request
    /// posted for ONE buffered generation: the original, then any rebase of
    /// it onto a newer schema or spec ([`Settled::Stale`]). They all assert
    /// the same table UUID and the same branch parent, so at most one of
    /// them can ever apply: the first to land moves the branch, and every
    /// other copy then fails its `assert-ref-snapshot-id` for good.
    ///
    /// - a candidate's snapshot is in the table: it LANDED;
    /// - the branch moved past the asserted parent and the chain back to
    ///   that parent contains no candidate: none can ever pass its
    ///   `assert-ref-snapshot-id` again, so all were REJECTED and the rows
    ///   may be committed afresh;
    /// - the branch still points at the parent: nothing has landed yet.
    ///   Re-post the IDENTICAL request of the newest candidate whose
    ///   requirements still hold; a still-delayed copy can no longer
    ///   double-apply. When no candidate's requirements hold (another
    ///   client changed the current schema or default spec without
    ///   committing data), none of them can apply NOW, but that is not a
    ///   rejection: Iceberg can make an older schema or spec id current
    ///   again (an equal schema or spec reuses its id, and
    ///   `set-current-schema` / `set-default-spec` accept any id still in
    ///   the table), and a delayed copy would then pass. The result is
    ///   [`Settled::Stale`]: the caller rebases the same rows onto the
    ///   current metadata as one more candidate asserting the same parent.
    ///   Only the parent assertion makes candidates exclusive; the schema
    ///   and spec ids are never trusted as a permanent fence.
    ///
    /// Anything else (catalog unreachable, table replaced, history broken
    /// by snapshot expiry) stays [`Settled::Unknown`]: the caller keeps the
    /// generation and asks again later.
    pub async fn settle_prepared(
        &self,
        ident: &TableIdent,
        candidates: &[Arc<PreparedCommit>],
    ) -> Settled {
        if candidates.is_empty()
            || candidates
                .iter()
                .any(|c| c.request.identifier.as_ref() != Some(ident))
        {
            return Settled::Unknown;
        }
        let Some(metadata) = self.load_metadata_now(ident).await else {
            return Settled::Unknown;
        };
        let repost = match settle_from(candidates, &metadata) {
            SettleRead::Done(settled) => return settled,
            SettleRead::NotYet => match candidates
                .iter()
                .rev()
                .find(|c| requirements_hold(&c.request, &metadata))
            {
                Some(candidate) => candidate,
                None => return Settled::Stale,
            },
        };
        match self.post_prepared(ident, repost).await {
            Ok(CommitOutcome::Committed) => Settled::Landed(repost.snapshot_id),
            // The table moved between the read and the re-post: ask the
            // history again (it names the winner if the branch moved).
            Ok(CommitOutcome::Conflict(_)) => match self.load_metadata_now(ident).await {
                Some(metadata) => match settle_from(candidates, &metadata) {
                    SettleRead::Done(settled) => settled,
                    SettleRead::NotYet => Settled::Unknown,
                },
                None => Settled::Unknown,
            },
            Err(error) => {
                tracing::warn!(table = %ident, "re-posting an unsettled buffered commit failed: {error:#}");
                Settled::Unknown
            }
        }
    }

    async fn load_metadata_now(&self, ident: &TableIdent) -> Option<iceberg::spec::TableMetadata> {
        match tokio::time::timeout(RECONCILE_TIMEOUT, self.catalog.load_table(ident)).await {
            Ok(Ok(table)) => Some(table.metadata().clone()),
            _ => None,
        }
    }

    /// Only retained evidence of this exact AddSnapshot proves success. A
    /// missing snapshot may have expired or been rolled back, so on its own
    /// it never proves rejection: [`settle_prepared`](Self::settle_prepared)
    /// also walks the branch's parent chain before it calls a commit
    /// rejected. Metadata-only requests remain unknown on response loss.
    async fn reconcile_commits(&self, requests: &[&CommitTableRequest]) -> bool {
        let reconciliation = async {
            for request in requests {
                let Some(ident) = &request.identifier else {
                    return false;
                };
                let Ok(table) = self.catalog.load_table(ident).await else {
                    return false;
                };
                if !request_snapshot_visible(request, &table) {
                    return false;
                }
            }
            !requests.is_empty()
        };
        tokio::time::timeout(RECONCILE_TIMEOUT, reconciliation)
            .await
            .unwrap_or(false)
    }

    async fn send_commit(
        &self,
        url: &str,
        body: serde_json::Value,
        requests: &[&CommitTableRequest],
    ) -> Result<CommitOutcome> {
        // The commit point: from here the running wire statement finishes
        // and reports this outcome even past its deadline or a cancel
        // (stmtctl.rs) — a commit is never abandoned in flight. The mark is
        // kept once the commit applied or its outcome is unknown; dropping
        // the scope on a definite refusal (409 before a retry, 4xx, no
        // connection) makes the statement interruptible again.
        let commit = crate::stmtctl::commit_scope();
        let response = self.http.post(url).json(&body).send().await;
        let reason = match response {
            Ok(response) => {
                let status = response.status();
                if status.is_success() {
                    commit.keep();
                    return Ok(CommitOutcome::Committed);
                }
                let body = response.text().await.unwrap_or_default();
                if status == reqwest::StatusCode::CONFLICT {
                    return Ok(CommitOutcome::Conflict(body));
                }
                // Definite request rejection. A timeout or server/proxy failure
                // can follow successful publication and must remain ambiguous.
                if status.is_client_error() && status != reqwest::StatusCode::REQUEST_TIMEOUT {
                    bail!("catalog rejected commit ({status}) at {url}: {body}");
                }
                format!("catalog response {status} at {url}: {body}")
            }
            Err(error) if error.is_builder() || error.is_connect() => {
                return Err(error).with_context(|| format!("commit request could not reach {url}"));
            }
            Err(error) => format!("commit response from {url} failed: {error}"),
        };
        // Applied or unknown from here on: stay marked.
        commit.keep();
        if self.reconcile_commits(requests).await {
            tracing::warn!(%url, "lost commit response reconciled through retained prepared snapshots");
            return Ok(CommitOutcome::Committed);
        }
        let tables: Vec<String> = requests
            .iter()
            .filter_map(|r| r.identifier.as_ref())
            .map(ToString::to_string)
            .collect();
        Err(anyhow!(CommitUnknown {
            message: format!(
                "commit outcome unknown for [{}]: {reason}; the catalog may have committed. Do not retry blindly; reconcile using the prepared snapshot IDs {:?}",
                tables.join(", "),
                requests
                    .iter()
                    .flat_map(|r| r.updates.iter().filter_map(|u| match u {
                        TableUpdate::AddSnapshot { snapshot } => Some(snapshot.snapshot_id()),
                        _ => None,
                    }))
                    .collect::<Vec<_>>()
            ),
        }))
    }

    /// The multi-table transaction endpoint URL for this catalog.
    fn transactions_commit_url(&self) -> String {
        let prefix_seg = if self.prefix.is_empty() {
            String::new()
        } else {
            format!("/{}", urlencode(&self.prefix))
        };
        format!("{}/v1{}/transactions/commit", self.catalog_uri, prefix_seg)
    }

    /// Resolve the multi-table transaction capability, running an explicit
    /// DATA-FREE probe when it is not already known (config advertisement or
    /// a previous probe): POST one empty, identifier-less table change to
    /// the transactions endpoint. A catalog that implements the endpoint
    /// answers that body with a request-level validation error — live-
    /// verified against Lakekeeper 0.13.1, which answers 400
    /// `TableIdentifierRequiredForCommitTransaction` (the spec-prescribed
    /// shape requires an identifier per change, so no catalog can commit
    /// anything from it) — while a catalog WITHOUT the endpoint answers
    /// 404/405/501 at routing level. Interpretation is
    /// [`txn_endpoint_capability`]; an indeterminate answer (5xx, a catalog
    /// restart) or a network error bails WITHOUT caching, so the next
    /// attempt re-probes. This is the ONLY place the capability is learned
    /// off the wire: a real commit's 404 (e.g. a missing table) can never
    /// be misread as "endpoint unsupported" and poison the cache.
    async fn probe_txn_endpoint(&self) -> Result<bool> {
        if let Some(known) = self.txn_endpoint.get() {
            return Ok(*known);
        }
        let url = self.transactions_commit_url();
        let probe_change = CommitTableRequest {
            identifier: None,
            requirements: Vec::new(),
            updates: Vec::new(),
        };
        let resp = self
            .http
            .post(&url)
            .json(&transaction_request_body(&[&probe_change]))
            .send()
            .await
            .with_context(|| {
                format!("multi-table transaction capability probe POST to {url} failed")
            })?;
        let status = resp.status();
        match txn_endpoint_capability(status) {
            Some(supported) => {
                let _ = self.txn_endpoint.set(supported);
                if supported {
                    tracing::debug!(
                        status = %status,
                        "capability probe: catalog implements {TXN_COMMIT_ENDPOINT:?}"
                    );
                } else {
                    tracing::warn!(
                        status = %status,
                        "capability probe: catalog does not implement \
                         {TXN_COMMIT_ENDPOINT:?}; falling back to per-table commits"
                    );
                }
                Ok(supported)
            }
            None => {
                let body = resp.text().await.unwrap_or_default();
                bail!(
                    "could not determine whether the catalog implements \
                     {TXN_COMMIT_ENDPOINT:?}: the data-free capability probe at {url} \
                     answered {status}: {body} — nothing was cached, the next attempt \
                     re-probes"
                )
            }
        }
    }

    /// POST one multi-table transaction (`{"table-changes": [...]}`) to
    /// `POST /v1/{prefix}/transactions/commit`. The endpoint capability is
    /// resolved FIRST ([`Self::probe_txn_endpoint`]: cached answer, or one
    /// data-free probe) — the real commit's own response NEVER teaches
    /// "unsupported", so once support is established a 404 here is what it
    /// is at commit level (e.g. a table vanished): a hard error, exactly
    /// like every other non-409 rejection. All-or-nothing on the server:
    /// 2xx = every change committed; 409 = conflict (a requirement failed
    /// or the catalog CAS lost) with NOTHING applied. Skips the wire
    /// entirely when support is already known to be absent.
    async fn post_transaction(&self, requests: &[&CommitTableRequest]) -> Result<TxnCommitOutcome> {
        let result = self.post_transaction_inner(requests).await;
        // Freshness-mode read-your-own-writes: same unconditional
        // invalidation as post_commit, for every table the transaction
        // touched (skipped for capability-probe requests, which carry no
        // identifier). No-op in default mode.
        if !matches!(result, Ok(TxnCommitOutcome::Unsupported)) {
            for request in requests {
                if let Some(ident) = &request.identifier {
                    crate::freshness::invalidate_key(&crate::freshness::table_key(ident));
                }
            }
        }
        result
    }

    async fn post_transaction_inner(
        &self,
        requests: &[&CommitTableRequest],
    ) -> Result<TxnCommitOutcome> {
        if !self.probe_txn_endpoint().await? {
            return Ok(TxnCommitOutcome::Unsupported);
        }
        let url = self.transactions_commit_url();
        match self
            .send_commit(&url, transaction_request_body(requests), requests)
            .await?
        {
            CommitOutcome::Committed => Ok(TxnCommitOutcome::Committed),
            CommitOutcome::Conflict(message) => Ok(TxnCommitOutcome::Conflict(message)),
        }
    }
}

fn request_snapshot_visible(request: &CommitTableRequest, table: &Table) -> bool {
    if !request.requirements.iter().any(|requirement| {
        matches!(requirement,
        TableRequirement::UuidMatch { uuid } if *uuid == table.metadata().uuid())
    }) {
        return false;
    }
    let mut snapshots = request
        .updates
        .iter()
        .filter_map(|update| match update {
            TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
            _ => None,
        })
        .peekable();
    if snapshots.peek().is_none() {
        return false;
    }
    snapshots.all(|expected| {
        table
            .metadata()
            .snapshot_by_id(expected.snapshot_id())
            .is_some_and(|actual| actual.as_ref() == expected)
    })
}

/// How a buffered commit with an unknown outcome was settled
/// ([`OverwriteEngine::settle_prepared`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settled {
    /// This candidate's snapshot is in the table.
    Landed(i64),
    /// No candidate can ever apply: re-commit the rows.
    Rejected,
    /// The branch still points at the asserted parent, but no candidate's
    /// requirements hold on the current metadata (a schema or default spec
    /// change without new data). None can apply now, yet an older schema or
    /// spec id can become current again, so this is NOT a rejection: rebase
    /// the rows as one more candidate asserting the same parent.
    Stale,
    /// No proof either way yet: keep the generation and ask again later.
    Unknown,
}

/// The combined verdict of one metadata read over every candidate.
enum SettleRead {
    Done(Settled),
    /// The branch still points at the shared parent: nothing landed yet.
    NotYet,
}

/// Combine [`commit_evidence`] over candidates that all assert the same
/// parent: one landed snapshot settles it; every candidate rejected (the
/// branch moved past the parent without any of them) settles it the other
/// way; anything unprovable stays unknown.
fn settle_from(
    candidates: &[Arc<PreparedCommit>],
    metadata: &iceberg::spec::TableMetadata,
) -> SettleRead {
    let mut all_rejected = true;
    let mut all_not_yet = true;
    for candidate in candidates {
        match commit_evidence(&candidate.request, metadata) {
            CommitEvidence::Landed => {
                return SettleRead::Done(Settled::Landed(candidate.snapshot_id))
            }
            CommitEvidence::Rejected => all_not_yet = false,
            CommitEvidence::NotYet => all_rejected = false,
            CommitEvidence::Unknown => {
                all_rejected = false;
                all_not_yet = false;
            }
        }
    }
    if all_rejected {
        SettleRead::Done(Settled::Rejected)
    } else if all_not_yet {
        SettleRead::NotYet
    } else {
        SettleRead::Done(Settled::Unknown)
    }
}

/// Whether the catalog would accept `request` against `metadata` now (every
/// requirement passes, checked the way the catalog checks it).
fn requirements_hold(
    request: &CommitTableRequest,
    metadata: &iceberg::spec::TableMetadata,
) -> bool {
    request
        .requirements
        .iter()
        .all(|requirement| requirement.check(Some(metadata)).is_ok())
}

/// Whether two commit requests assert the same table (UUID) and the same
/// branch parent, so the catalog can apply at most one of them: whichever
/// lands first moves the branch, and the other then fails its
/// `assert-ref-snapshot-id` for good (branches only move forward).
pub(crate) fn same_fence(a: &CommitTableRequest, b: &CommitTableRequest) -> bool {
    let uuid = |request: &CommitTableRequest| {
        request.requirements.iter().find_map(|r| match r {
            TableRequirement::UuidMatch { uuid } => Some(*uuid),
            _ => None,
        })
    };
    a.identifier == b.identifier
        && uuid(a).is_some()
        && uuid(a) == uuid(b)
        && asserted_parent(a).is_some()
        && asserted_parent(a) == asserted_parent(b)
}

/// The `assert-ref-snapshot-id` a commit request carries (branch, parent).
pub(crate) fn asserted_parent(request: &CommitTableRequest) -> Option<(&str, Option<i64>)> {
    request.requirements.iter().find_map(|r| match r {
        TableRequirement::RefSnapshotIdMatch { r#ref, snapshot_id } => {
            Some((r#ref.as_str(), *snapshot_id))
        }
        _ => None,
    })
}

/// What one metadata load says about a prepared single-snapshot commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitEvidence {
    Landed,
    Rejected,
    NotYet,
    Unknown,
}

/// Read a prepared commit's fate from table metadata. Landed: every
/// snapshot it adds is in the snapshot list or the snapshot log. Rejected:
/// the target branch no longer points at the parent the commit asserts,
/// and walking the branch's parent chain reaches that parent without
/// meeting the commit's snapshot (a landed commit would sit on that chain:
/// it was a child of the parent, and every later commit descends from
/// it). NotYet: the branch still points at the parent. Unknown: another
/// table under the same name, a request without a branch assertion, or a
/// chain broken by expired snapshots.
fn commit_evidence(
    request: &CommitTableRequest,
    metadata: &iceberg::spec::TableMetadata,
) -> CommitEvidence {
    if !request.requirements.iter().any(|requirement| {
        matches!(requirement,
        TableRequirement::UuidMatch { uuid } if *uuid == metadata.uuid())
    }) {
        return CommitEvidence::Unknown;
    }
    let added: HashSet<i64> = request
        .updates
        .iter()
        .filter_map(|update| match update {
            TableUpdate::AddSnapshot { snapshot } => Some(snapshot.snapshot_id()),
            _ => None,
        })
        .collect();
    if added.is_empty() {
        return CommitEvidence::Unknown;
    }
    let known = |id: i64| {
        metadata.snapshot_by_id(id).is_some()
            || metadata.history().iter().any(|log| log.snapshot_id == id)
    };
    if added.iter().all(|id| known(*id)) {
        return CommitEvidence::Landed;
    }
    let Some((branch, parent)) = asserted_parent(request) else {
        return CommitEvidence::Unknown;
    };
    let head = metadata.snapshot_for_ref(branch).map(|s| s.snapshot_id());
    if head == parent {
        return CommitEvidence::NotYet;
    }
    // Walk from the head towards the asserted parent. Bounded by the
    // snapshot count, so a malformed (cyclic) chain cannot spin.
    let mut current = head;
    for _ in 0..=metadata.snapshots().len() {
        if current == parent {
            return CommitEvidence::Rejected;
        }
        let Some(id) = current else {
            // Reached the root without meeting the parent: the branch was
            // reset elsewhere. No proof either way.
            return CommitEvidence::Unknown;
        };
        if added.contains(&id) {
            return CommitEvidence::Landed;
        }
        let Some(snapshot) = metadata.snapshot_by_id(id) else {
            return CommitEvidence::Unknown;
        };
        current = snapshot.parent_snapshot_id();
    }
    CommitEvidence::Unknown
}

/// The table and schema identity retained with planned or buffered writes.
/// Snapshot IDs alone cannot detect schema-only commits or table replacement.
#[derive(Debug, Clone, Copy)]
pub struct WriteIdentity {
    uuid: Uuid,
    schema_id: i32,
}

impl WriteIdentity {
    pub fn of(table: &Table) -> Self {
        Self {
            uuid: table.metadata().uuid(),
            schema_id: table.metadata().current_schema_id(),
        }
    }
}

fn validate_write_identity(table: &Table, expected: WriteIdentity) -> Result<()> {
    if table.metadata().uuid() != expected.uuid {
        return Err(anyhow!(CommitConflict {
            message: format!(
                "could not serialize access: table {} was replaced since this write was planned; retry the statement or transaction",
                table.identifier()
            ),
        }));
    }
    if table.metadata().current_schema_id() != expected.schema_id {
        return Err(anyhow!(CommitConflict {
            message: format!(
                "could not serialize access: schema of {} changed from pinned schema {} to {}; retry the statement or transaction",
                table.identifier(),
                expected.schema_id,
                table.metadata().current_schema_id()
            ),
        }));
    }
    Ok(())
}

/// Interpret the status a DATA-FREE capability probe (one empty,
/// identifier-less table change) got from `POST
/// /v1/{prefix}/transactions/commit`:
///
/// * request-level validation errors (400/422) — and, defensively, 409 or a
///   2xx — mean the endpoint EXISTS: the request was routed to a handler
///   that understood it (`Some(true)`);
/// * routing-level 404/405/501 mean the endpoint is NOT implemented
///   (`Some(false)`);
/// * anything else (5xx during a catalog restart, auth hiccups, ...) is
///   indeterminate: `None` — the caller must NOT cache a capability from
///   it.
fn txn_endpoint_capability(status: reqwest::StatusCode) -> Option<bool> {
    use reqwest::StatusCode;
    if status.is_success() || status == StatusCode::CONFLICT {
        return Some(true);
    }
    match status {
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => Some(true),
        StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED => {
            Some(false)
        }
        _ => None,
    }
}

/// The wire body of a multi-table transaction commit
/// (`CommitTransactionRequest` in the Iceberg REST spec): the prepared
/// per-table [`CommitTableRequest`]s — each REQUIRED to carry its
/// `identifier` — wrapped under `"table-changes"`.
fn transaction_request_body(requests: &[&CommitTableRequest]) -> serde_json::Value {
    serde_json::json!({ "table-changes": requests })
}

/// The zero-copy branch-create commit for one table: set ref `name` to
/// snapshot `src`, guarded by `assert-ref-snapshot-id <name>=null` (the ref
/// must not already exist) + `assert-table-uuid`. With `anchor_main` (used
/// whenever the branch source IS main's freshly-read head: single-table
/// creates without `--at-snapshot`, and every table of `create_branch_all`)
/// the request additionally asserts `assert-ref-snapshot-id main=<src>`, so
/// the commit succeeds only if the captured head is still current — for
/// create-all this is what makes the cross-table cut consistent-or-nothing.
/// Callers branching from an explicit user-chosen snapshot pass `false`
/// (main is free to move). Shared by [`OverwriteEngine::create_branch`]
/// (single-table POST) and [`OverwriteEngine::create_branch_all`] (one
/// atomic multi-table transaction).
fn set_branch_ref_request(
    ident: &TableIdent,
    uuid: Uuid,
    name: &str,
    src: i64,
    anchor_main: bool,
) -> CommitTableRequest {
    let mut requirements = vec![
        TableRequirement::UuidMatch { uuid },
        // null snapshot-id = "the ref must not already exist".
        TableRequirement::RefSnapshotIdMatch {
            r#ref: name.to_string(),
            snapshot_id: None,
        },
    ];
    if anchor_main {
        // The branch forks main's head as read: pin main to it, so a
        // concurrent commit between load and this commit is a 409, never a
        // silently stale (or, across tables, torn) fork point.
        requirements.push(TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: Some(src),
        });
    }
    CommitTableRequest {
        identifier: Some(ident.clone()),
        requirements,
        updates: vec![TableUpdate::SetSnapshotRef {
            ref_name: name.to_string(),
            reference: SnapshotReference::new(src, SnapshotRetention::branch(None, None, None)),
        }],
    }
}

/// The branch-drop commit for one table: remove ref `name`, anchored at its
/// current `head` so a concurrent commit to the branch is never silently
/// discarded. Shared by [`OverwriteEngine::drop_branch`] and
/// [`OverwriteEngine::drop_branch_all`].
fn remove_branch_ref_request(
    ident: &TableIdent,
    uuid: Uuid,
    name: &str,
    head: i64,
) -> CommitTableRequest {
    CommitTableRequest {
        identifier: Some(ident.clone()),
        requirements: vec![
            TableRequirement::UuidMatch { uuid },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: name.to_string(),
                snapshot_id: Some(head),
            },
        ],
        updates: vec![TableUpdate::RemoveSnapshotRef {
            ref_name: name.to_string(),
        }],
    }
}

/// One planned fast-forward ref move for `icegres branch merge` (branch.rs):
/// point ref `to` at `from`'s observed head on this table, anchored at both
/// observed heads so a racing foreign commit aborts the whole merge cleanly.
#[derive(Debug, Clone)]
pub struct FastForwardMove {
    pub ident: TableIdent,
    pub uuid: Uuid,
    /// Head of the merge source (`from`) at plan time — the snapshot `to`
    /// fast-forwards to.
    pub from_head: i64,
    /// Head of the merge target (`to`) at plan time. Eligibility means this
    /// IS the fork point, and the commit asserts it is still current.
    pub to_head: i64,
}

/// The fast-forward commit for one table of a merge: `set-snapshot-ref
/// <to>=<from_head>`, guarded by `assert-table-uuid` plus BOTH observed
/// heads (see [`OverwriteEngine::merge_fast_forward_all`]). Zero-copy: like
/// every branch operation this moves a ref — no data file is touched.
fn fast_forward_request(mv: &FastForwardMove, from: &str, to: &str) -> CommitTableRequest {
    CommitTableRequest {
        identifier: Some(mv.ident.clone()),
        requirements: vec![
            TableRequirement::UuidMatch { uuid: mv.uuid },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: to.to_string(),
                snapshot_id: Some(mv.to_head),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: from.to_string(),
                snapshot_id: Some(mv.from_head),
            },
        ],
        updates: vec![TableUpdate::SetSnapshotRef {
            ref_name: to.to_string(),
            reference: SnapshotReference::new(
                mv.from_head,
                SnapshotRetention::branch(None, None, None),
            ),
        }],
    }
}

/// Result of POSTing a prepared commit: accepted, or rejected with 409
/// (optimistic-concurrency conflict; the caller decides whether to retry).
pub enum CommitOutcome {
    Committed,
    Conflict(String),
}

/// Result of POSTing a multi-table transaction to the catalog. All three
/// non-committed outcomes mean NOTHING was applied (the endpoint is
/// all-or-nothing on the server).
enum TxnCommitOutcome {
    /// Every table change committed atomically.
    Committed,
    /// 409: a per-table requirement failed, or the catalog lost its own CAS
    /// even after server-side retries. The whole transaction rolled back.
    Conflict(String),
    /// The catalog does not implement the endpoint; the caller must fall
    /// back (ordered per-table commits, or a clean refusal).
    Unsupported,
}

/// Result of [`OverwriteEngine::commit_pinned_multi`].
pub enum MultiTableCommit {
    /// All tables committed in ONE atomic catalog transaction (tables whose
    /// ops net out to no change contribute nothing, per Postgres semantics).
    Committed,
    /// The catalog lacks `transactions/commit`; nothing was applied. The
    /// caller decides: ordered per-table fallback, or strict refusal.
    Unsupported,
}

/// A fully-prepared commit: all data/metadata files are already durable in
/// object storage; only the atomic catalog POST remains.
pub struct PreparedCommit {
    request: CommitTableRequest,
    /// Rows affected per op (matched rows for DML ops, appended rows for
    /// Append ops), aligned with the input op list.
    rows_by_op: Vec<u64>,
    snapshot_id: i64,
}

impl PreparedCommit {
    /// The snapshot id this commit will publish if the catalog accepts it
    /// (known BEFORE the POST — the write buffer tags in-flight rows with
    /// it so union reads can dedupe exactly; see buffer.rs).
    pub fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    /// Wrap an externally-assembled maintenance commit (every file it
    /// references already durable) so it can be POSTed through
    /// [`OverwriteEngine::post_prepared`] — compact.rs builds its
    /// `replace` snapshot this way. Maintenance commits carry no op list,
    /// so `rows_by_op` stays empty.
    pub(crate) fn for_maintenance(request: CommitTableRequest, snapshot_id: i64) -> Self {
        Self {
            request,
            rows_by_op: Vec::new(),
            snapshot_id,
        }
    }

    /// The catalog request this commit posts (the write buffer compares the
    /// fences of rebased copies; test fixtures replay it).
    pub(crate) fn request(&self) -> &CommitTableRequest {
        &self.request
    }
}

#[cfg(test)]
impl OverwriteEngine {
    /// A [`for_tests`](Self::for_tests) engine that posts commits to
    /// `catalog_uri` (a test fixture) with short timeouts and no HTTP
    /// retries, reading tables from `catalog`.
    pub(crate) fn for_tests_posting_to(catalog: Arc<dyn Catalog>, catalog_uri: String) -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_millis(500))
                .connect_timeout(Duration::from_millis(500))
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
            catalog_uri,
            ..Self::for_tests(catalog, false)
        }
    }
}

/// Parse and validate the `icegres.primary-key` table property.
pub fn pk_columns_of(table: &Table) -> Result<Option<Vec<String>>> {
    pk_columns_of_metadata(table.metadata(), &table.identifier().to_string())
}

/// [`pk_columns_of`] over bare metadata (`what` names the table in the
/// error) — for callers holding a freshness-cached [`TableMetadata`]
/// instead of a loaded [`Table`] (the keyed-DML gate, buffer.rs).
pub fn pk_columns_of_metadata(
    metadata: &iceberg::spec::TableMetadata,
    what: &str,
) -> Result<Option<Vec<String>>> {
    let Some(raw) = metadata.properties().get(PK_PROPERTY) else {
        return Ok(None);
    };
    let cols: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|c| !c.is_empty())
        .map(str::to_string)
        .collect();
    if cols.is_empty() {
        return Ok(None);
    }
    let schema = metadata.current_schema();
    for c in &cols {
        if !schema.as_struct().fields().iter().any(|f| &f.name == c) {
            bail!(
                "table property {PK_PROPERTY}={raw:?} names column {c:?} which does not \
                 exist in table {what}"
            );
        }
    }
    Ok(Some(cols))
}

/// Apply one DML statement to in-memory rows: returns `(matched, rows_out)`.
/// Row-accounting invariants abort (never mis-commit) on any mismatch.
/// Shared by the per-file commit path and the transaction hook's effective-
/// state maintenance, so statement-time answers and COMMIT-time snapshots
/// are computed by the same code.
pub async fn apply_dml_to_batches(
    stmt: &DmlStatement,
    columns: &[String],
    batches: Vec<RecordBatch>,
) -> Result<(u64, Vec<RecordBatch>)> {
    let (matched, output, _) =
        apply_dml_to_batches_inner(stmt, columns, batches, None, None).await?;
    Ok((matched, output))
}

pub(crate) async fn apply_dml_to_batches_bounded(
    stmt: &DmlStatement,
    columns: &[String],
    batches: Vec<RecordBatch>,
    budget: Arc<crate::retention::RetentionBudget>,
    runtime: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
) -> Result<(u64, Vec<RecordBatch>, Option<crate::retention::Reservation>)> {
    apply_dml_to_batches_inner(stmt, columns, batches, Some(budget), Some(runtime)).await
}

async fn apply_dml_to_batches_inner(
    stmt: &DmlStatement,
    columns: &[String],
    batches: Vec<RecordBatch>,
    budget: Option<Arc<crate::retention::RetentionBudget>>,
    runtime: Option<Arc<datafusion::execution::runtime_env::RuntimeEnv>>,
) -> Result<(u64, Vec<RecordBatch>, Option<crate::retention::Reservation>)> {
    let rows_in: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
    if rows_in == 0 {
        return Ok((0, batches, None));
    }
    let sql = DmlSql::new(stmt, columns.iter().map(String::as_str))?;
    let config =
        SessionConfig::new().with_default_catalog_and_schema(CATALOG_NAME, &stmt.namespace);
    let ctx = match runtime {
        Some(runtime) => SessionContext::new_with_config_rt(config, runtime),
        None => SessionContext::new_with_config(config),
    };
    let schema = batches[0].schema();
    let canonical_schema = budget.as_ref().map(|_| schema.clone());
    let table_ref =
        datafusion::sql::TableReference::partial(stmt.namespace.as_str(), stmt.table.as_str());
    let mem = MemTable::try_new(schema, vec![batches.clone()])
        .map_err(|e| anyhow!("failed to build in-memory eval table: {e}"))?;
    ctx.register_table(table_ref, Arc::new(mem))
        .map_err(|e| anyhow!("failed to register eval table: {e}"))?;
    let mut reservation = None;
    let fate = if budget.is_some() {
        evaluate_rows_inner(
            &ctx,
            &sql,
            rows_in,
            budget.clone(),
            canonical_schema.as_ref(),
            &mut reservation,
        )
        .await?
    } else {
        evaluate_rows(&ctx, &sql, rows_in).await?
    };
    match fate {
        FileFate::Keep => Ok((0, batches, None)),
        FileFate::Remove { matched } => Ok((matched, Vec::new(), budget.map(|b| b.reservation()))),
        FileFate::Rewrite { matched, batches } => Ok((matched, batches, reservation)),
    }
}

/// Validate a DML statement against a table schema exactly as the sync
/// path does, WITHOUT touching any rows: [`DmlSql::new`] (unknown SET
/// column → the identical `column "..." of relation "..." does not exist`
/// error) plus, for UPDATE, a zero-row planning/execution probe of the same
/// rewrite SQL the per-file evaluation runs (an unplannable SET expression
/// → the identical plan error; a merely un-castable literal passes here
/// exactly as sync passes it when no row matches). Shared with the keyed
/// fast path (buffer.rs `try_keyed_dml`) so a missing-key UPDATE still
/// errors exactly as the synchronous path would instead of answering
/// `UPDATE 0` for a statement sync rejects.
pub(crate) async fn validate_dml_against_schema(
    stmt: &DmlStatement,
    schema: &ArrowSchemaRef,
) -> Result<()> {
    let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let sql = DmlSql::new(stmt, columns.iter().map(String::as_str))?;
    let Some(rewrite_sql) = &sql.rewrite else {
        return Ok(()); // DELETE: no SET list to validate
    };
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema(CATALOG_NAME, &stmt.namespace),
    );
    let table_ref =
        datafusion::sql::TableReference::partial(stmt.namespace.as_str(), stmt.table.as_str());
    let empty = RecordBatch::new_empty(schema.clone());
    let mem = MemTable::try_new(schema.clone(), vec![vec![empty]])
        .map_err(|e| anyhow!("failed to build in-memory eval table: {e}"))?;
    ctx.register_table(table_ref, Arc::new(mem))
        .map_err(|e| anyhow!("failed to register eval table: {e}"))?;
    ctx.sql(rewrite_sql)
        .await
        .map_err(|e| anyhow!("failed to plan UPDATE rewrite ({rewrite_sql}): {e}"))?
        .collect()
        .await
        .map_err(|e| anyhow!("failed to compute UPDATE rewrite: {e}"))?;
    Ok(())
}

/// Classification of one file's (or buffered batch set's) rows against a
/// DML statement.
enum FileFate {
    /// No row matched: reuse as-is (zero-copy).
    Keep,
    /// Nothing survived (DELETE matched every row).
    Remove { matched: u64 },
    /// Some rows matched: the surviving/updated row set.
    Rewrite {
        matched: u64,
        batches: Vec<RecordBatch>,
    },
}

/// Fold every DML op in `ops` (skipping ops before `first_op`) over `rows`.
/// Returns (changed, final rows, matched counts accumulated into
/// `rows_by_op`).
async fn fold_dml_ops(
    ops: &[TableOp],
    first_op: usize,
    columns: &[String],
    mut rows: Vec<RecordBatch>,
    rows_by_op: &mut [u64],
) -> Result<(bool, Vec<RecordBatch>)> {
    let mut changed = false;
    for (i, op) in ops.iter().enumerate().skip(first_op) {
        let TableOp::Dml(stmt) = op else { continue };
        let (matched, out) = apply_dml_to_batches(stmt, columns, rows).await?;
        if matched > 0 {
            changed = true;
        }
        rows_by_op[i] += matched;
        rows = out;
    }
    Ok((changed, rows))
}

/// Resolve the head snapshot of `branch` in `metadata`. `main` falls back to
/// the current snapshot (identical by construction — the builder keeps the
/// `main` ref and `current-snapshot-id` in lockstep, and an empty table has
/// neither); any other branch must exist as a snapshot ref.
pub fn branch_head<'a>(
    metadata: &'a iceberg::spec::TableMetadata,
    branch: &str,
) -> Result<Option<&'a iceberg::spec::SnapshotRef>> {
    if branch == MAIN_BRANCH {
        return Ok(metadata.current_snapshot());
    }
    match metadata.snapshot_for_ref(branch) {
        Some(s) => Ok(Some(s)),
        None => bail!(
            "branch {branch:?} does not exist on this table — create it first with \
             `icegres branch create <table> {branch}`"
        ),
    }
}

/// Compute ONE snapshot applying `ops` (in order) against the head of
/// `branch` in the table's current metadata and stage every file it needs.
/// Returns `None` when the ops net out to no change (nothing to commit).
/// `pk` = enforced key columns; violations return [`ConstraintViolation`]
/// before anything is posted. The produced commit asserts
/// `assert-ref-snapshot-id <branch>=<head>` and publishes the new snapshot
/// on `branch` only — snapshots reachable from other refs are untouched
/// (zero-copy branch isolation, SPEC D6). `extra_properties` (if non-empty)
/// become a `set-properties` update in the SAME atomic commit — the durable
/// tail records its drained-sequence watermark this way (`buffer.rs` /
/// `tail.rs`); all other callers pass `None`.
pub async fn prepare_commit(
    table: &Table,
    ops: &[TableOp],
    pk: Option<&[String]>,
    branch: &str,
    extra_properties: Option<&HashMap<String, String>>,
) -> Result<Option<PreparedCommit>> {
    let stats = Arc::new(streaming::ScanStats::default());
    let result =
        prepare_commit_with_stats(table, ops, pk, branch, extra_properties, stats.clone()).await;
    tracing::debug!(table = %table.identifier(), counters = ?stats, "DML preparation storage and batch counters");
    result
}

async fn prepare_commit_with_stats(
    table: &Table,
    ops: &[TableOp],
    pk: Option<&[String]>,
    branch: &str,
    extra_properties: Option<&HashMap<String, String>>,
    stats: Arc<streaming::ScanStats>,
) -> Result<Option<PreparedCommit>> {
    use futures::TryStreamExt;
    use std::sync::atomic::Ordering;
    let metadata = table.metadata();

    // ICEGRES_QUERY_TIMING write budget (timing.rs module docs): per-stage
    // accumulators for the commit hot path. `timing` is one cached bool
    // load; when it is false no `Instant::now()` is ever taken and every
    // accumulator update below is skipped — zero cost when unset.
    let timing = crate::timing::enabled();
    let prepare_started = timing.then(Instant::now);
    let mut t_file_scan = Duration::ZERO; // reading existing live data files
    let mut t_dml_apply = Duration::ZERO; // folding DML ops over rows
    let mut t_parquet_encode = Duration::ZERO; // data writer .write()
    let stage = |acc: &mut Duration, started: Option<Instant>| {
        if let Some(t) = started {
            *acc += t.elapsed();
        }
    };

    // ---- Guard rails: reject unsupported table shapes loudly. ----
    if metadata.format_version() != FormatVersion::V2 {
        bail!(
            "writes through icegres require an Iceberg format v2 table (found {:?})",
            metadata.format_version()
        );
    }
    if !metadata.default_partition_spec().is_unpartitioned() {
        bail!("writes on partitioned tables are not supported yet");
    }
    let head = branch_head(metadata, branch)
        .with_context(|| format!("cannot commit to table {}", table.identifier()))?;
    let head_id = head.map(|s| s.snapshot_id());

    let file_io = table.file_io();
    let schema = metadata.current_schema();
    let arrow_target: ArrowSchemaRef = Arc::new(
        schema_to_arrow_schema(schema).map_err(|e| anyhow!("schema conversion failed: {e}"))?,
    );
    let columns: Vec<String> = schema
        .as_struct()
        .fields()
        .iter()
        .map(|f| f.name.clone())
        .collect();
    // Validate buffered row identities before DML or PK evaluation. A schema
    // refresh must not silently relabel old rows with a replacement field ID.
    for op in ops {
        if let TableOp::Append(batches) = op {
            for batch in batches {
                ensure_write_schema(&batch.schema(), &arrow_target)
                    .context("buffered INSERT schema differs from the current table schema")?;
            }
        }
    }
    // Validate every DML op eagerly (unknown assignment columns etc.).
    for op in ops {
        if let TableOp::Dml(stmt) = op {
            DmlSql::new(stmt, columns.iter().map(String::as_str))?;
        }
    }
    let has_dml = ops.iter().any(|op| matches!(op, TableOp::Dml(_)));
    // Existing files must be scanned when DML can touch them, or when the
    // final key set must be assembled for PK enforcement.
    let need_file_scan = has_dml || pk.is_some();
    let programs = streaming::compile_ops(ops, &arrow_target);
    let candidates =
        streaming::candidate_files(table, head_id, ops, programs.as_deref(), &arrow_target).await?;

    let mut rows_by_op = vec![0u64; ops.len()];
    let commit_uuid = Uuid::new_v4();
    // Lazily-built writer for replacement/appended rows.
    let mut data_writer: Option<_> = None;

    // Manifests whose files are all kept: carried forward untouched.
    let mut carried: Vec<ManifestFile> = Vec::new();
    // (data_file, snapshot_id, data_seq, file_seq) for kept files from
    // manifests that must be rewritten.
    let mut existing: Vec<(DataFile, i64, i64, Option<i64>)> = Vec::new();
    // Same, for files removed by this snapshot (recorded as DELETED).
    let mut deleted: Vec<(DataFile, i64, Option<i64>)> = Vec::new();
    // Summary bookkeeping: exact totals recomputed from the final live set
    // (previous snapshots' summaries are not trusted: iceberg-rust 0.9.1
    // fast_append itself writes non-cumulative totals).
    let (mut removed_files, mut removed_records, mut removed_bytes) = (0u64, 0u64, 0u64);
    let (mut kept_files, mut kept_records, mut kept_bytes) = (0u64, 0u64, 0u64);
    let mut any_file_changed = false;
    // PK columns of every FINAL row (kept + rewritten + appended).
    let mut pk_rows: Vec<RecordBatch> = Vec::new();

    // Append-only commits (`!need_file_scan`) skip this block and defer
    // the manifest-list read: it only supplies the carried manifests, none
    // of which an append touches, so it overlaps with staging the appended
    // rows below (the parallel-stage join). With DML/PK enforcement the
    // list drives the file scan and is loaded here, exactly as before.
    if let Some(current_snapshot) = head.filter(|_| need_file_scan) {
        let manifest_list = current_snapshot
            .load_manifest_list(file_io, &table.metadata_ref())
            .await
            .map_err(|e| anyhow!("failed to load manifest list: {e}"))?;
        for mf in manifest_list.entries() {
            if mf.content != ManifestContentType::Data {
                bail!(
                    "table has delete manifests (merge-on-read); writes via icegres \
                     support copy-on-write tables only"
                );
            }
        }

        for manifest_file in manifest_list.entries() {
            let manifest = manifest_file.load_manifest(file_io).await.map_err(|e| {
                anyhow!(
                    "failed to load manifest {}: {e}",
                    manifest_file.manifest_path
                )
            })?;
            let (entries, _meta) = manifest.into_parts();

            let mut rewrite_manifest = false;
            // Only metadata survives each file. Replacement batches are staged
            // immediately, never retained until the manifest is classified.
            let mut fates: Vec<(usize, bool)> = Vec::new();
            for (idx, entry) in entries.iter().enumerate() {
                if !entry.is_alive() {
                    rewrite_manifest = true;
                    continue;
                }
                stats.files.fetch_add(1, Ordering::Relaxed);
                let t = timing.then(Instant::now);
                let source =
                    streaming::ParquetSource::open(file_io, entry.data_file(), stats.clone())
                        .await?;
                ensure_write_schema(source.schema(), &arrow_target).with_context(|| {
                    format!(
                        "refusing unsafe rewrite or key validation of {} in {}",
                        entry.data_file().file_path(),
                        table.identifier()
                    )
                })?;
                stage(&mut t_file_scan, t);
                let candidate = candidates
                    .as_ref()
                    .is_none_or(|paths| paths.contains(entry.data_file().file_path()));
                let changed = if !has_dml || !candidate {
                    if !candidate {
                        stats.pruned_files.fetch_add(1, Ordering::Relaxed);
                    }
                    if let Some(keys) = pk {
                        stats.pk_only_files.fetch_add(1, Ordering::Relaxed);
                        let t = timing.then(Instant::now);
                        streaming::read_keys(&source, keys, &arrow_target, &mut pk_rows, &stats)
                            .await?;
                        stage(&mut t_file_scan, t);
                    }
                    false
                } else if let Some(programs) = &programs {
                    stats.streamed_files.fetch_add(1, Ordering::Relaxed);
                    if data_writer.is_none() {
                        data_writer = Some(new_data_writer(table, &commit_uuid).await?);
                    }
                    // Streaming interleaves reading, evaluation and writing.
                    // Record it as one stage rather than misleading split timings.
                    let started = timing.then(Instant::now);
                    let changed = streaming::rewrite_file(
                        &source,
                        programs,
                        &arrow_target,
                        data_writer.as_mut().expect("created"),
                        pk,
                        &mut pk_rows,
                        &mut rows_by_op,
                        &stats,
                    )
                    .await?;
                    if let Some(started) = started {
                        crate::timing::record("streamed_file_rewrite", started.elapsed());
                    }
                    changed
                } else {
                    stats.fallback_files.fetch_add(1, Ordering::Relaxed);
                    let t = timing.then(Instant::now);
                    let batches: Vec<RecordBatch> =
                        source.stream(None, None, false)?.try_collect().await?;
                    stage(&mut t_file_scan, t);
                    let input_bytes: usize =
                        batches.iter().map(RecordBatch::get_array_memory_size).sum();
                    let t = timing.then(Instant::now);
                    let (changed, out) =
                        fold_dml_ops(ops, 0, &columns, batches, &mut rows_by_op).await?;
                    stage(&mut t_dml_apply, t);
                    let output_bytes: usize =
                        out.iter().map(RecordBatch::get_array_memory_size).sum();
                    stats
                        .peak_batch_bytes
                        .fetch_max((input_bytes + output_bytes) as u64, Ordering::Relaxed);
                    if let Some(keys) = pk {
                        if !out.is_empty() {
                            pk_rows.push(project_columns(&out, keys)?);
                        }
                    }
                    if changed {
                        if data_writer.is_none() {
                            data_writer = Some(new_data_writer(table, &commit_uuid).await?);
                        }
                        let t = timing.then(Instant::now);
                        for batch in out {
                            stats
                                .output_rows
                                .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                            data_writer
                                .as_mut()
                                .expect("created")
                                .write(align_batch(&batch, &arrow_target)?)
                                .await?;
                        }
                        stage(&mut t_parquet_encode, t);
                    }
                    changed
                };
                if changed {
                    any_file_changed = true;
                    rewrite_manifest = true;
                } else {
                    kept_files += 1;
                    kept_records += entry.data_file().record_count();
                    kept_bytes += entry.data_file().file_size_in_bytes();
                }
                fates.push((idx, changed));
            }

            if !rewrite_manifest {
                carried.push(manifest_file.clone());
                continue;
            }
            for (idx, changed) in fates {
                let entry = &entries[idx];
                let data_seq = entry
                    .sequence_number()
                    .unwrap_or(manifest_file.sequence_number);
                let file_seq = entry.file_sequence_number;
                if changed {
                    removed_files += 1;
                    removed_records += entry.data_file().record_count();
                    removed_bytes += entry.data_file().file_size_in_bytes();
                    deleted.push((entry.data_file().clone(), data_seq, file_seq));
                } else {
                    existing.push((
                        entry.data_file().clone(),
                        entry
                            .snapshot_id()
                            .unwrap_or(manifest_file.added_snapshot_id),
                        data_seq,
                        file_seq,
                    ));
                }
            }
        }
    }

    // ---- Buffered appends, folded through every LATER DML op. ----
    let mut appended_rows: u64 = 0;
    for (i, op) in ops.iter().enumerate() {
        let TableOp::Append(batches) = op else {
            continue;
        };
        rows_by_op[i] = batches.iter().map(|b| b.num_rows() as u64).sum();
        let t = timing.then(Instant::now);
        let (_, out) = fold_dml_ops(ops, i + 1, &columns, batches.clone(), &mut rows_by_op).await?;
        stage(&mut t_dml_apply, t);
        let rows_out: u64 = out.iter().map(|b| b.num_rows() as u64).sum();
        if rows_out == 0 {
            continue;
        }
        appended_rows += rows_out;
        let aligned: Vec<RecordBatch> = out
            .iter()
            .map(|b| align_batch(b, &arrow_target))
            .collect::<Result<_>>()?;
        if let Some(pk_cols) = pk {
            pk_rows.push(project_columns(&aligned, pk_cols)?);
        }
        let writer = match data_writer.as_mut() {
            Some(w) => w,
            None => {
                data_writer = Some(new_data_writer(table, &commit_uuid).await?);
                data_writer.as_mut().expect("just set")
            }
        };
        let t = timing.then(Instant::now);
        for batch in aligned {
            writer
                .write(batch)
                .await
                .map_err(|e| anyhow!("failed to write appended rows: {e}"))?;
        }
        stage(&mut t_parquet_encode, t);
    }

    // ---- Pre-written data files (streaming ingest). Their rows were written
    // to object storage straight off the upload stream, so they are added to
    // the ADDED set here without being buffered or re-encoded. ----
    let mut prewritten: Vec<DataFile> = Vec::new();
    for (i, op) in ops.iter().enumerate() {
        if let TableOp::AppendFiles(files) = op {
            if pk.is_some() || has_dml {
                bail!("prewritten append files cannot bypass primary-key or DML validation");
            }
            for file in files {
                let physical = read_parquet_arrow_schema(file_io, file.file_path()).await?;
                ensure_write_schema(&physical, &arrow_target).with_context(|| {
                    format!(
                        "refusing an append file with a different schema: {}",
                        file.file_path()
                    )
                })?;
            }
            let r: u64 = files.iter().map(|f| f.record_count()).sum();
            rows_by_op[i] = r;
            appended_rows += r;
            prewritten.extend(files.iter().cloned());
        }
    }

    if !any_file_changed && appended_rows == 0 {
        // Net no-op: nothing to commit.
        return Ok(None);
    }

    // ---- PK enforcement over the FINAL row set. ----
    if let Some(pk_cols) = pk {
        check_pk(pk_cols, &pk_rows, table.identifier().name()).await?;
    }

    // ---- Snapshot production (mirrors iceberg-0.9.1 SnapshotProducer). ----
    let snapshot_id = generate_unique_snapshot_id(table);
    let next_seq = metadata.next_sequence_number();
    let meta_dir = format!("{}/metadata", metadata.location());
    let mut t_manifest_put = Duration::ZERO; // manifest Avro build + PUT(s)

    // ---- Parallel stage: three INDEPENDENT pieces of work overlap here.
    // Spec-safety of the concurrency (the review point): a snapshot may
    // never become catalog-visible before every artifact it references is
    // durable. Nothing here is referenced by anything else in this join —
    // (a) closing the data writer PUTs the NEW data files, which only the
    // m1 manifest (written strictly AFTER this join) references; (b) the
    // m0 manifest references only files of PREVIOUS snapshots, durable
    // long ago; (c) the append-only path's manifest-list read is a pure
    // GET of committed metadata. The manifest LIST that references m0/m1
    // is written strictly after them, and the catalog POST strictly after
    // the list — the reference chain stays sequential, only unrelated
    // uploads overlap.
    let close_fut = async {
        // Closing the rolling Parquet writer flushes the encoder and
        // performs the data-file PUT(s) to object storage.
        let t = timing.then(Instant::now);
        let mut added: Vec<DataFile> = match data_writer.as_mut() {
            Some(w) => w
                .close()
                .await
                .map_err(|e| anyhow!("failed to close data file writer: {e}"))?,
            None => Vec::new(),
        };
        // Files written directly from a streaming ingest are already durable;
        // fold them into the ADDED set alongside any newly-encoded rows.
        added.extend(prewritten);
        Ok::<_, anyhow::Error>((added, t.map(|t| t.elapsed()).unwrap_or_default()))
    };
    // One rewritten manifest holding EXISTING (kept) + DELETED (removed)
    // entries from every touched source manifest (DML/PK commits only).
    let m0_fut = async {
        if existing.is_empty() && deleted.is_empty() {
            return Ok::<_, anyhow::Error>((None, Duration::ZERO));
        }
        let mut writer = new_manifest_writer(
            table,
            snapshot_id,
            &format!("{meta_dir}/{commit_uuid}-m0.avro"),
        )?;
        for (df, snap, seq, fseq) in existing {
            writer
                .add_existing_file(df, snap, seq, fseq.or(Some(seq)))
                .map_err(|e| anyhow!("failed to add existing file entry: {e}"))?;
        }
        for (df, seq, fseq) in deleted {
            writer
                .add_delete_file(df, seq, fseq.or(Some(seq)))
                .map_err(|e| anyhow!("failed to add deleted file entry: {e}"))?;
        }
        let t = timing.then(Instant::now);
        let mf = writer
            .write_manifest_file()
            .await
            .map_err(|e| anyhow!("failed to write rewritten manifest: {e}"))?;
        Ok((Some(mf), t.map(|t| t.elapsed()).unwrap_or_default()))
    };
    // The deferred append-only manifest-list read: every existing manifest
    // is carried untouched (see the deferral comment at the scan block).
    let carried_fut = async {
        let Some(current_snapshot) = head.filter(|_| !need_file_scan) else {
            return Ok::<Vec<ManifestFile>, anyhow::Error>(Vec::new());
        };
        let manifest_list = current_snapshot
            .load_manifest_list(file_io, &table.metadata_ref())
            .await
            .map_err(|e| anyhow!("failed to load manifest list: {e}"))?;
        for mf in manifest_list.entries() {
            if mf.content != ManifestContentType::Data {
                bail!(
                    "table has delete manifests (merge-on-read); writes via icegres \
                     support copy-on-write tables only"
                );
            }
        }
        Ok(manifest_list.entries().to_vec())
    };
    let (close_res, m0_res, carried_res) = futures::join!(close_fut, m0_fut, carried_fut);
    let (added_files, t_data_file_put) = close_res?;
    let (m0_manifest, t_m0) = m0_res?;
    t_manifest_put += t_m0;
    carried.extend(carried_res?);

    let mut new_manifests: Vec<ManifestFile> = carried;
    new_manifests.extend(m0_manifest);
    // ... plus one manifest of ADDED files (rewritten survivors + appends).
    let (mut added_records, mut added_bytes) = (0u64, 0u64);
    if !added_files.is_empty() {
        let mut writer = new_manifest_writer(
            table,
            snapshot_id,
            &format!("{meta_dir}/{commit_uuid}-m1.avro"),
        )?;
        for df in &added_files {
            added_records += df.record_count();
            added_bytes += df.file_size_in_bytes();
            writer
                .add_file(df.clone(), UNASSIGNED_SEQUENCE_NUMBER)
                .map_err(|e| anyhow!("failed to add new file entry: {e}"))?;
        }
        let t = timing.then(Instant::now);
        new_manifests.push(
            writer
                .write_manifest_file()
                .await
                .map_err(|e| anyhow!("failed to write added manifest: {e}"))?,
        );
        stage(&mut t_manifest_put, t);
    }

    let manifest_list_path = format!("{meta_dir}/snap-{snapshot_id}-0-{commit_uuid}.avro");
    let t_list = timing.then(Instant::now);
    let mut list_writer = ManifestListWriter::v2(
        file_io
            .new_output(&manifest_list_path)
            .map_err(|e| anyhow!("failed to open manifest list output: {e}"))?,
        snapshot_id,
        head_id,
        next_seq,
    );
    list_writer
        .add_manifests(new_manifests.into_iter())
        .map_err(|e| anyhow!("failed to append manifests to manifest list: {e}"))?;
    list_writer
        .close()
        .await
        .map_err(|e| anyhow!("failed to write manifest list: {e}"))?;
    if timing {
        // Emit the whole prepare-side budget in one place (stages that did
        // not run — e.g. no file scan on a pure append — report 0).
        crate::timing::record("file_scan", t_file_scan);
        crate::timing::record("dml_apply", t_dml_apply);
        crate::timing::record("parquet_encode", t_parquet_encode);
        crate::timing::record("data_file_put", t_data_file_put);
        crate::timing::record("manifest_put", t_manifest_put);
        crate::timing::record(
            "manifest_list_put",
            t_list.map(|t| t.elapsed()).unwrap_or_default(),
        );
        if let Some(t) = prepare_started {
            crate::timing::record("prepare_total", t.elapsed());
        }
    }

    // Snapshot summary. added/deleted counts are file-level (Iceberg spec
    // semantics — a rewritten file counts all its records on both sides);
    // totals are EXACT, recomputed from the final live set, every member of
    // which was visited above (kept files carried in untouched manifests
    // when !need_file_scan are counted from their manifest stats: for the
    // append fast path kept_* stay 0 and totals fall back to file-level
    // accounting below).
    let operation = if !any_file_changed {
        Operation::Append
    } else if added_files.is_empty() {
        Operation::Delete
    } else {
        Operation::Overwrite
    };
    let mut props: HashMap<String, String> = HashMap::new();
    props.insert("added-data-files".into(), added_files.len().to_string());
    props.insert("added-records".into(), added_records.to_string());
    props.insert("added-files-size".into(), added_bytes.to_string());
    props.insert("deleted-data-files".into(), removed_files.to_string());
    props.insert("deleted-records".into(), removed_records.to_string());
    props.insert("removed-files-size".into(), removed_bytes.to_string());
    if need_file_scan {
        // Every live file was visited: exact totals.
        props.insert(
            "total-data-files".into(),
            (kept_files + added_files.len() as u64).to_string(),
        );
        props.insert(
            "total-records".into(),
            (kept_records + added_records).to_string(),
        );
        props.insert(
            "total-files-size".into(),
            (kept_bytes + added_bytes).to_string(),
        );
    }
    props.insert("total-delete-files".into(), "0".into());
    props.insert("total-position-deletes".into(), "0".into());
    props.insert("total-equality-deletes".into(), "0".into());
    props.insert("changed-partition-count".into(), "1".into());

    let snapshot = Snapshot::builder()
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(head_id)
        .with_sequence_number(next_seq)
        .with_timestamp_ms(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0),
        )
        .with_manifest_list(manifest_list_path)
        .with_summary(Summary {
            operation,
            additional_properties: props,
        })
        .with_schema_id(metadata.current_schema_id())
        .build();

    let mut updates = vec![
        TableUpdate::AddSnapshot { snapshot },
        TableUpdate::SetSnapshotRef {
            ref_name: branch.to_string(),
            reference: SnapshotReference::new(
                snapshot_id,
                SnapshotRetention::branch(None, None, None),
            ),
        },
    ];
    if let Some(props) = extra_properties {
        if !props.is_empty() {
            updates.push(TableUpdate::SetProperties {
                updates: props.clone(),
            });
        }
    }
    let request = CommitTableRequest {
        identifier: Some(table.identifier().clone()),
        requirements: vec![
            TableRequirement::UuidMatch {
                uuid: metadata.uuid(),
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: metadata.current_schema_id(),
            },
            TableRequirement::DefaultSpecIdMatch {
                default_spec_id: metadata.default_partition_spec_id(),
            },
            // Optimistic concurrency: the target BRANCH ref must still
            // point where we started, otherwise the catalog answers 409.
            // Commits to other branches of the same table do not conflict.
            TableRequirement::RefSnapshotIdMatch {
                r#ref: branch.to_string(),
                snapshot_id: head_id,
            },
        ],
        updates,
    };

    Ok(Some(PreparedCommit {
        request,
        rows_by_op,
        snapshot_id,
    }))
}

/// Verify the physical schema before expressions or key validation touch old
/// rows. Until projection by Iceberg field identity is implemented, reject
/// evolved, missing, renamed, reordered or type-changed fields recursively.
pub(crate) fn ensure_write_schema(physical: &ArrowSchema, current: &ArrowSchema) -> Result<()> {
    fn fields(
        source: &arrow::datatypes::Fields,
        target: &arrow::datatypes::Fields,
        path: &str,
    ) -> Result<()> {
        if source.len() != target.len() {
            bail!(
                "unsafe physical schema at {path}: column count differs; field-ID projection is required"
            );
        }
        for (source, target) in source.iter().zip(target.iter()) {
            field(source, target, &format!("{path}.{}", target.name()))?;
        }
        Ok(())
    }
    fn field(source: &Field, target: &Field, path: &str) -> Result<()> {
        let id = |f: &Field| {
            f.metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .and_then(|v| v.parse::<i32>().ok())
        };
        match (id(source), id(target)) {
            (Some(found), Some(expected)) if found == expected => {}
            (found, expected) => bail!(
                "unsafe physical schema at {path}: Parquet field id {found:?} differs from current field id {expected:?}; field-ID projection is required"
            ),
        }
        if !source.name().eq_ignore_ascii_case(target.name())
            || (source.is_nullable() && !target.is_nullable())
        {
            bail!(
                "unsafe physical schema at {path}: name or requiredness changed; field-ID projection is required"
            );
        }
        match (source.data_type(), target.data_type()) {
            (DataType::Struct(a), DataType::Struct(b)) => fields(a, b, path),
            (DataType::List(a), DataType::List(b))
            | (DataType::LargeList(a), DataType::LargeList(b)) => field(a, b, path),
            (DataType::FixedSizeList(a, n), DataType::FixedSizeList(b, m)) if n == m => {
                field(a, b, path)
            }
            // The synthetic map-entry struct has no Iceberg field ID. Its key
            // and value do; recursively verify them without inventing an ID.
            (DataType::Map(a, a_sorted), DataType::Map(b, b_sorted)) if a_sorted == b_sorted => {
                match (a.data_type(), b.data_type()) {
                    (DataType::Struct(a), DataType::Struct(b)) => fields(a, b, path),
                    _ => bail!("unsafe map schema at {path}"),
                }
            }
            (a, b) if a == b => Ok(()),
            _ => bail!(
                "unsafe physical schema at {path}: type changed; field-ID projection is required"
            ),
        }
    }
    fields(physical.fields(), current.fields(), "row")
}

/// Read one Parquet data file fully into record batches.
pub(crate) async fn read_parquet_file(
    file_io: &iceberg::io::FileIO,
    data_file: &DataFile,
) -> Result<Vec<RecordBatch>> {
    if data_file.file_format() != DataFileFormat::Parquet {
        bail!(
            "data file {} is not Parquet ({:?}); unsupported",
            data_file.file_path(),
            data_file.file_format()
        );
    }
    let bytes = file_io
        .new_input(data_file.file_path())
        .map_err(|e| anyhow!("bad data file path {}: {e}", data_file.file_path()))?
        .read()
        .await
        .map_err(|e| anyhow!("failed to read data file {}: {e}", data_file.file_path()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .with_context(|| format!("failed to open Parquet file {}", data_file.file_path()))?
        .build()
        .context("failed to build Parquet reader")?;
    reader
        .collect::<std::result::Result<_, _>>()
        .with_context(|| format!("failed to decode Parquet file {}", data_file.file_path()))
}

/// Read ONLY the Parquet footer of `path` and return the file's Arrow
/// schema, `PARQUET:field_id` metadata included — the physical record of
/// which Iceberg schema version the file was written under. Two ranged
/// reads (the 8-byte footer tail, then the metadata block); no row group
/// is ever fetched or decoded, so this stays cheap on object storage
/// regardless of file size. Used by compact's per-file schema guard
/// (compact.rs) strictly before any output is staged.
pub(crate) async fn read_parquet_arrow_schema(
    file_io: &iceberg::io::FileIO,
    path: &str,
) -> Result<ArrowSchema> {
    let input = file_io
        .new_input(path)
        .map_err(|e| anyhow!("bad data file path {path}: {e}"))?;
    let size = input
        .metadata()
        .await
        .map_err(|e| anyhow!("failed to stat data file {path}: {e}"))?
        .size;
    let footer_len = FOOTER_SIZE as u64;
    if size < footer_len {
        bail!("data file {path} is too small ({size} bytes) to be a Parquet file");
    }
    let reader = input
        .reader()
        .await
        .map_err(|e| anyhow!("failed to open data file {path}: {e}"))?;
    let tail = reader
        .read(size - footer_len..size)
        .await
        .map_err(|e| anyhow!("failed to read the Parquet footer of {path}: {e}"))?;
    let tail: [u8; FOOTER_SIZE] = tail
        .as_ref()
        .try_into()
        .map_err(|_| anyhow!("short Parquet footer read on {path}"))?;
    let meta_len = FooterTail::try_new(&tail)
        .with_context(|| format!("invalid Parquet footer in {path}"))?
        .metadata_length() as u64;
    if size < footer_len + meta_len {
        bail!(
            "data file {path} declares a {meta_len}-byte Parquet metadata block but is \
             only {size} bytes long"
        );
    }
    let meta_bytes = reader
        .read(size - footer_len - meta_len..size - footer_len)
        .await
        .map_err(|e| anyhow!("failed to read the Parquet metadata of {path}: {e}"))?;
    let parquet_meta = ParquetMetaDataReader::decode_metadata(&meta_bytes)
        .with_context(|| format!("failed to decode the Parquet metadata of {path}"))?;
    let file_meta = parquet_meta.file_metadata();
    parquet_to_arrow_schema(file_meta.schema_descr(), file_meta.key_value_metadata())
        .with_context(|| format!("failed to derive the Arrow schema of {path}"))
}

/// Concatenate `batches` projected onto `cols` (by name) into one batch.
/// Callers must not pass an empty batch list (no schema to project from).
fn project_columns(batches: &[RecordBatch], cols: &[String]) -> Result<RecordBatch> {
    let Some(first) = batches.first() else {
        bail!("cannot project PK columns out of an empty batch set");
    };
    let indices: Vec<usize> = cols
        .iter()
        .map(|c| {
            first
                .schema()
                .fields()
                .iter()
                .position(|f| f.name().eq_ignore_ascii_case(c))
                .ok_or_else(|| anyhow!("PK column {c:?} missing from row batch"))
        })
        .collect::<Result<_>>()?;
    let projected: Vec<RecordBatch> = batches
        .iter()
        .map(|b| {
            b.project(&indices)
                .map_err(|e| anyhow!("projection failed: {e}"))
        })
        .collect::<Result<_>>()?;
    arrow::compute::concat_batches(&projected[0].schema(), &projected)
        .map_err(|e| anyhow!("failed to concatenate PK batches: {e}"))
}

/// Enforce NOT NULL + uniqueness over the assembled final key rows.
/// Violations return [`ConstraintViolation`] with the standard sqlstate.
pub async fn check_pk(pk_cols: &[String], pk_rows: &[RecordBatch], table: &str) -> Result<()> {
    check_pk_with_ctx(pk_cols, pk_rows, table, SessionContext::new()).await
}

pub(crate) async fn check_pk_in_runtime(
    pk_cols: &[String],
    pk_rows: &[RecordBatch],
    table: &str,
    runtime: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
) -> Result<()> {
    check_pk_with_ctx(
        pk_cols,
        pk_rows,
        table,
        SessionContext::new_with_config_rt(Default::default(), runtime),
    )
    .await
}

async fn check_pk_with_ctx(
    pk_cols: &[String],
    pk_rows: &[RecordBatch],
    table: &str,
    ctx: SessionContext,
) -> Result<()> {
    let nonempty: Vec<RecordBatch> = pk_rows
        .iter()
        .filter(|b| b.num_rows() > 0)
        .cloned()
        .collect();
    if nonempty.is_empty() {
        return Ok(());
    }
    let mem = MemTable::try_new(nonempty[0].schema(), vec![nonempty])
        .map_err(|e| anyhow!("failed to build PK check table: {e}"))?;
    ctx.register_table("__icegres_pk", Arc::new(mem))
        .map_err(|e| anyhow!("failed to register PK check table: {e}"))?;
    let cols_sql = pk_cols
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let null_pred = pk_cols
        .iter()
        .map(|c| format!("{} IS NULL", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(" OR ");

    let nulls = count_query(
        &ctx,
        &format!("SELECT count(*) FROM __icegres_pk WHERE {null_pred}"),
    )
    .await?;
    if nulls > 0 {
        return Err(anyhow!(ConstraintViolation {
            sqlstate: "23502",
            message: format!(
                "null value in column(s) ({}) of relation \"{table}\" violates not-null \
                 constraint (primary key, {nulls} row(s))",
                pk_cols.join(", ")
            ),
        }));
    }
    let dup_sql = format!(
        "SELECT {cols_sql}, count(*) AS n FROM __icegres_pk \
         GROUP BY {cols_sql} HAVING count(*) > 1 LIMIT 1"
    );
    let dups = ctx
        .sql(&dup_sql)
        .await
        .map_err(|e| anyhow!("failed to plan PK duplicate check: {e}"))?
        .collect()
        .await
        .map_err(|e| anyhow!("failed to run PK duplicate check: {e}"))?;
    let dup_rows: usize = dups.iter().map(|b| b.num_rows()).sum();
    if dup_rows > 0 {
        let sample = format_first_row(&dups, pk_cols.len());
        return Err(anyhow!(ConstraintViolation {
            sqlstate: "23505",
            message: format!(
                "duplicate key value violates unique constraint \"{table}_pkey\": \
                 key ({}) = ({sample}) is not unique",
                pk_cols.join(", ")
            ),
        }));
    }
    Ok(())
}

async fn count_query(ctx: &SessionContext, sql: &str) -> Result<u64> {
    let batches = ctx
        .sql(sql)
        .await
        .map_err(|e| anyhow!("failed to plan ({sql}): {e}"))?
        .collect()
        .await
        .map_err(|e| anyhow!("failed to evaluate ({sql}): {e}"))?;
    Ok(batches
        .first()
        .map(|b| b.column(0).as_primitive::<Int64Type>().value(0) as u64)
        .unwrap_or(0))
}

/// Render the first `ncols` columns of the first row for error messages.
fn format_first_row(batches: &[RecordBatch], ncols: usize) -> String {
    for b in batches {
        if b.num_rows() == 0 {
            continue;
        }
        let mut parts = Vec::with_capacity(ncols);
        for c in 0..ncols.min(b.num_columns()) {
            let col = b.column(c);
            let display = arrow::util::display::array_value_to_string(col, 0)
                .unwrap_or_else(|_| "?".to_string());
            parts.push(display);
        }
        return parts.join(", ");
    }
    "?".to_string()
}

async fn evaluate_rows(ctx: &SessionContext, sql: &DmlSql, rows_in: u64) -> Result<FileFate> {
    evaluate_rows_inner(ctx, sql, rows_in, None, None, &mut None).await
}

async fn evaluate_rows_inner(
    ctx: &SessionContext,
    sql: &DmlSql,
    rows_in: u64,
    budget: Option<Arc<crate::retention::RetentionBudget>>,
    canonical_schema: Option<&ArrowSchemaRef>,
    reservation: &mut Option<crate::retention::Reservation>,
) -> Result<FileFate> {
    let matched = match &sql.count_matched {
        None => rows_in, // no WHERE clause: everything matches
        Some(count_sql) => count_query(ctx, count_sql)
            .await
            .context("failed to evaluate DML predicate")?,
    };
    if matched == 0 {
        return Ok(FileFate::Keep);
    }
    match &sql.rewrite {
        // DELETE matching every row: drop it, no replacement rows.
        None if matched == rows_in => Ok(FileFate::Remove { matched }),
        None => {
            // DELETE: survivors are rows where the predicate is not TRUE.
            let survivors_sql = sql
                .survivors
                .as_ref()
                .expect("survivors SQL exists for predicated DELETE");
            let df = ctx
                .sql(survivors_sql)
                .await
                .map_err(|e| anyhow!("failed to plan DELETE survivors: {e}"))?;
            let (batches, retained) =
                crate::retention::collect(df, budget.clone(), canonical_schema).await?;
            *reservation = retained;
            let survivor_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
            if survivor_rows + matched != rows_in {
                bail!(
                    "DELETE row accounting mismatch: {rows_in} rows, {matched} matched, \
                     {survivor_rows} survivors — refusing to commit"
                );
            }
            if survivor_rows == 0 {
                return Ok(FileFate::Remove { matched });
            }
            Ok(FileFate::Rewrite { matched, batches })
        }
        Some(rewrite_sql) => {
            // UPDATE: all rows survive; matched ones get new values.
            let df = ctx
                .sql(rewrite_sql)
                .await
                .map_err(|e| anyhow!("failed to plan UPDATE rewrite: {e}"))?;
            let (batches, retained) =
                crate::retention::collect(df, budget.clone(), canonical_schema).await?;
            *reservation = retained;
            let rewritten_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
            if rewritten_rows != rows_in {
                bail!(
                    "UPDATE row accounting mismatch: {rows_in} rows in, {rewritten_rows} out \
                     — refusing to commit"
                );
            }
            Ok(FileFate::Rewrite { matched, batches })
        }
    }
}

/// Pre-rendered SQL for per-batch-set evaluation.
#[derive(Debug)]
struct DmlSql {
    /// `SELECT count(*) ... WHERE (pred)`; `None` when there is no WHERE.
    count_matched: Option<String>,
    /// DELETE survivors query (`None` for UPDATE or unpredicated DELETE).
    survivors: Option<String>,
    /// UPDATE projection query (`None` for DELETE).
    rewrite: Option<String>,
}

impl DmlSql {
    fn new<'a>(stmt: &DmlStatement, columns: impl Iterator<Item = &'a str>) -> Result<Self> {
        let columns: Vec<&str> = columns.collect();
        let from = match &stmt.alias {
            Some(alias) => format!(
                "{}.{} AS {}",
                quote_ident(&stmt.namespace),
                quote_ident(&stmt.table),
                quote_ident(alias)
            ),
            None => format!(
                "{}.{}",
                quote_ident(&stmt.namespace),
                quote_ident(&stmt.table)
            ),
        };
        let count_matched = stmt
            .predicate
            .as_ref()
            .map(|p| format!("SELECT count(*) FROM {from} WHERE ({p})"));
        let (survivors, rewrite) = match &stmt.kind {
            DmlKind::Delete => {
                let cols = columns
                    .iter()
                    .map(|c| quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                // `IS DISTINCT FROM TRUE`: rows where the predicate is FALSE
                // *or NULL* survive a DELETE (Postgres semantics).
                let survivors = stmt.predicate.as_ref().map(|p| {
                    format!("SELECT {cols} FROM {from} WHERE ({p}) IS DISTINCT FROM TRUE")
                });
                (survivors, None)
            }
            DmlKind::Update { assignments } => {
                let assigned: HashMap<&str, &str> = assignments
                    .iter()
                    .map(|(c, v)| (c.as_str(), v.as_str()))
                    .collect();
                for (col, _) in assignments {
                    if !columns.iter().any(|c| c == col) {
                        bail!(
                            "column \"{col}\" of relation \"{}\" does not exist",
                            stmt.table
                        );
                    }
                }
                let projection = columns
                    .iter()
                    .map(|c| {
                        let q = quote_ident(c);
                        match (assigned.get(*c), &stmt.predicate) {
                            (Some(expr), Some(p)) => {
                                // Predicate NULL/FALSE keeps the old value —
                                // exactly Postgres UPDATE semantics.
                                format!("CASE WHEN ({p}) THEN ({expr}) ELSE {q} END AS {q}")
                            }
                            (Some(expr), None) => format!("({expr}) AS {q}"),
                            (None, _) => q,
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                (None, Some(format!("SELECT {projection} FROM {from}")))
            }
        };
        Ok(Self {
            count_matched,
            survivors,
            rewrite,
        })
    }
}

/// Cast a DataFusion output batch onto the table's canonical Arrow schema
/// (field-id annotated, exact Iceberg types) so the Parquet writer receives
/// exactly what an INSERT would produce. Fails loudly on any incompatible
/// column (no silent coercion to a wrong shape).
pub fn align_batch(batch: &RecordBatch, target: &ArrowSchemaRef) -> Result<RecordBatch> {
    if batch.num_columns() != target.fields().len() {
        bail!(
            "row batch has {} columns, table has {}",
            batch.num_columns(),
            target.fields().len()
        );
    }
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (i, field) in target.fields().iter().enumerate() {
        let src = batch.column(i);
        let src_name = batch.schema().field(i).name().clone();
        if !src_name.eq_ignore_ascii_case(field.name()) {
            bail!(
                "row batch column {i} is named {src_name:?}, expected {:?}",
                field.name()
            );
        }
        let col: Arc<dyn Array> = if src.data_type() == field.data_type() {
            src.clone()
        } else {
            cast_with_options(
                src,
                field.data_type(),
                &CastOptions {
                    safe: false,
                    format_options: Default::default(),
                },
            )
            .with_context(|| {
                format!(
                    "cannot cast column {:?} from {} to {}",
                    field.name(),
                    src.data_type(),
                    field.data_type()
                )
            })?
        };
        columns.push(col);
    }
    RecordBatch::try_new(target.clone(), columns)
        .map_err(|e| anyhow!("rows do not fit the table schema (nullability/type): {e}"))
}

/// Build the Parquet [`WriterProperties`] for data files.
///
/// The parquet crate defaults to `Compression::UNCOMPRESSED`; the icegres scan
/// path is bytes/IO-bound (one ~1 ms object GET per file), so writing
/// uncompressed data inflates the dominant read cost and storage. This honors
/// the Iceberg table's `write.parquet.compression-codec` /
/// `write.parquet.compression-level` properties and otherwise defaults to
/// **zstd** — the modern Iceberg default — instead of leaving files raw.
fn data_file_write_properties(
    table: &Table,
) -> datafusion::parquet::file::properties::WriterProperties {
    datafusion::parquet::file::properties::WriterProperties::builder()
        .set_compression(write_compression(table.metadata().properties()))
        .build()
}

/// Map the Iceberg `write.parquet.compression-codec` / `-level` table properties
/// to a parquet codec, defaulting to **zstd** (Iceberg's default) when unset. A
/// codec that is set but not one this build supports is logged and falls back to
/// zstd rather than being silently discarded; a malformed level falls back to
/// the codec default rather than failing the write. Pure, so it is unit-tested
/// without a live table.
fn write_compression(
    props: &std::collections::HashMap<String, String>,
) -> datafusion::parquet::basic::Compression {
    use datafusion::parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
    let level = props.get("write.parquet.compression-level");
    let zstd = || {
        Compression::ZSTD(
            level
                .and_then(|l| l.parse().ok())
                .and_then(|l| ZstdLevel::try_new(l).ok())
                .or_else(|| ZstdLevel::try_new(3).ok())
                .unwrap_or_default(),
        )
    };
    let Some(codec) = props
        .get("write.parquet.compression-codec")
        .map(|s| s.to_ascii_lowercase())
    else {
        return zstd(); // unset → zstd default
    };
    match codec.as_str() {
        "uncompressed" | "none" => Compression::UNCOMPRESSED,
        "snappy" => Compression::SNAPPY,
        "lz4" | "lz4_raw" => Compression::LZ4_RAW,
        "zstd" => zstd(),
        "gzip" => Compression::GZIP(
            level
                .and_then(|l| l.parse().ok())
                .and_then(|l| GzipLevel::try_new(l).ok())
                .unwrap_or_default(),
        ),
        "brotli" => Compression::BROTLI(
            level
                .and_then(|l| l.parse().ok())
                .and_then(|l| BrotliLevel::try_new(l).ok())
                .unwrap_or_default(),
        ),
        other => {
            // Set but unsupported here (e.g. lzo): don't silently discard the
            // operator's intent — surface it, then use the zstd default.
            tracing::warn!(
                codec = other,
                "unsupported write.parquet.compression-codec; writing zstd"
            );
            zstd()
        }
    }
}

/// The standard iceberg-rust data-file writer stack (identical to the one
/// iceberg-datafusion's INSERT path builds): rolling Parquet writer with
/// default target file size, writing under the table's data location.
async fn new_data_writer(
    table: &Table,
    commit_uuid: &Uuid,
) -> Result<impl IcebergWriter<arrow::array::RecordBatch, Vec<DataFile>>> {
    let parquet_builder = ParquetWriterBuilder::new_with_match_mode(
        data_file_write_properties(table),
        table.metadata().current_schema().clone(),
        FieldMatchMode::Name,
    );
    let location_generator = DefaultLocationGenerator::new(table.metadata().clone())
        .map_err(|e| anyhow!("failed to build location generator: {e}"))?;
    let file_name_generator =
        DefaultFileNameGenerator::new(format!("dml-{commit_uuid}"), None, DataFileFormat::Parquet);
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_builder,
        table.file_io().clone(),
        location_generator,
        file_name_generator,
    );
    DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .map_err(|e| anyhow!("failed to build data file writer: {e}"))
}

/// The same writer stack as [`new_data_writer`] with an EXPLICIT rolling
/// target file size and a `compact-` file-name prefix: `maintain compact`
/// sizes its outputs by `--target-file-mb` instead of the library default.
pub(crate) async fn new_compact_data_writer(
    table: &Table,
    commit_uuid: &Uuid,
    target_file_size: usize,
) -> Result<impl IcebergWriter<arrow::array::RecordBatch, Vec<DataFile>>> {
    let parquet_builder = ParquetWriterBuilder::new_with_match_mode(
        data_file_write_properties(table),
        table.metadata().current_schema().clone(),
        FieldMatchMode::Name,
    );
    let location_generator = DefaultLocationGenerator::new(table.metadata().clone())
        .map_err(|e| anyhow!("failed to build location generator: {e}"))?;
    let file_name_generator = DefaultFileNameGenerator::new(
        format!("compact-{commit_uuid}"),
        None,
        DataFileFormat::Parquet,
    );
    let rolling = RollingFileWriterBuilder::new(
        parquet_builder,
        target_file_size,
        table.file_io().clone(),
        location_generator,
        file_name_generator,
    );
    DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .map_err(|e| anyhow!("failed to build compaction data file writer: {e}"))
}

pub(crate) fn new_manifest_writer(
    table: &Table,
    snapshot_id: i64,
    path: &str,
) -> Result<ManifestWriter> {
    let output = table
        .file_io()
        .new_output(path)
        .map_err(|e| anyhow!("failed to open manifest output {path}: {e}"))?;
    Ok(ManifestWriterBuilder::new(
        output,
        Some(snapshot_id),
        None,
        table.metadata().current_schema().clone(),
        table.metadata().default_partition_spec().as_ref().clone(),
    )
    .build_v2_data())
}

/// Random snapshot id not colliding with any existing one (same scheme as
/// iceberg-rust's `SnapshotProducer`).
pub(crate) fn generate_unique_snapshot_id(table: &Table) -> i64 {
    loop {
        let (lhs, rhs) = Uuid::new_v4().as_u64_pair();
        let id = ((lhs ^ rhs) as i64).abs();
        if !table.metadata().snapshots().any(|s| s.snapshot_id() == id) {
            return id;
        }
    }
}

/// Sabotage the `assert-ref-snapshot-id` requirement so the catalog is
/// guaranteed to reject the commit with 409 (test-only; see module docs
/// and compact.rs's ICEGRES_COMPACT_INJECT_CONFLICT knob).
pub(crate) fn corrupt_ref_requirement(request: &mut CommitTableRequest) {
    for req in &mut request.requirements {
        if let TableRequirement::RefSnapshotIdMatch { snapshot_id, .. } = req {
            *snapshot_id = Some(snapshot_id.map(|id| id.wrapping_add(1)).unwrap_or(1));
        }
    }
}

/// Double-quote (and escape) a SQL identifier.
pub fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Minimal percent-encoding for URL path segments / query values.
fn urlencode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};

    fn regression_schema(schema_id: i32, value_id: i32) -> iceberg::spec::Schema {
        use iceberg::spec::{NestedField, PrimitiveType, Type};
        iceberg::spec::Schema::builder()
            .with_schema_id(schema_id)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    value_id,
                    "v",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .unwrap()
    }

    fn regression_apply(table: &Table, updates: &[TableUpdate]) -> Table {
        let mut builder = table.metadata().clone().into_builder(None);
        for update in updates {
            builder = update.clone().apply(builder).unwrap();
        }
        Table::builder()
            .identifier(table.identifier().clone())
            .file_io(table.file_io().clone())
            .metadata(builder.build().unwrap().metadata)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn evolved_parquet_is_rejected_before_dml_and_pk_validation() {
        use arrow::array::StringArray;
        use iceberg::spec::{SortOrder, TableMetadataBuilder, UnboundPartitionSpec};
        let dir =
            std::env::temp_dir().join(format!("icegres-schema-regression-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let metadata = TableMetadataBuilder::new(
            regression_schema(0, 2),
            UnboundPartitionSpec::default(),
            SortOrder::unsorted_order(),
            dir.to_string_lossy().into_owned(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = Table::builder()
            .identifier(TableIdent::from_strs(["demo", "t"]).unwrap())
            .file_io(iceberg::io::FileIO::new_with_fs())
            .metadata(metadata)
            .build()
            .unwrap();
        let schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["dropped secret"])),
            ],
        )
        .unwrap();
        // The production writer creates a real Parquet file, manifest and
        // snapshot. Metadata evolution keeps the same snapshot and physical file.
        let initial = prepare_commit(
            &table,
            &[TableOp::Append(vec![batch.clone()])],
            None,
            "main",
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let table = regression_apply(&table, &initial.request.updates);
        let evolved = regression_apply(
            &table,
            &[
                TableUpdate::AddSchema {
                    schema: regression_schema(1, 3),
                },
                TableUpdate::SetCurrentSchema { schema_id: 1 },
            ],
        );
        assert_eq!(
            table.metadata().current_snapshot_id(),
            evolved.metadata().current_snapshot_id()
        );
        let stale_append = prepare_commit(
            &evolved,
            &[TableOp::Append(vec![batch])],
            None,
            "main",
            None,
        )
        .await
        .err()
        .expect("old buffered row identities must be rejected");
        assert!(format!("{stale_append:#}").contains("buffered INSERT schema"));
        let (dml, _) = crate::dml::parse_single_dml("UPDATE demo.t SET id = id + 10 WHERE id = 1")
            .unwrap()
            .unwrap();
        let error = prepare_commit(&evolved, &[TableOp::Dml(dml.clone())], None, "main", None)
            .await
            .err()
            .expect("must reject before evaluation/rewrite");
        assert!(format!("{error:#}")
            .contains("Parquet field id Some(2) differs from current field id Some(3)"));
        let error = prepare_commit(&evolved, &[], Some(&["id".to_string()]), "main", None)
            .await
            .err()
            .expect("PK scan must use the same schema guard");
        assert!(format!("{error:#}").contains("unsafe rewrite or key validation"));
        // Unchanged physical schemas remain writable, and their CAS guards
        // reject a concurrent metadata-only schema evolution.
        let safe = prepare_commit(&table, &[TableOp::Dml(dml)], None, "main", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(safe.rows_by_op, vec![1]);
        let schema_guard = safe
            .request
            .requirements
            .iter()
            .find(|r| matches!(r, TableRequirement::CurrentSchemaIdMatch { .. }))
            .unwrap();
        assert!(schema_guard.check(Some(table.metadata())).is_ok());
        assert!(schema_guard.check(Some(evolved.metadata())).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    struct StreamingFixture {
        table: Table,
        files: Vec<DataFile>,
        directory: std::path::PathBuf,
    }

    impl Drop for StreamingFixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }

    async fn streaming_fixture(file_count: usize, rows_per_file: usize) -> StreamingFixture {
        use arrow::array::StringArray;
        use datafusion::parquet::file::properties::WriterProperties;
        use iceberg::spec::{SortOrder, TableMetadataBuilder, UnboundPartitionSpec};
        let directory = std::env::temp_dir().join(format!("icegres-streaming-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let metadata = TableMetadataBuilder::new(
            regression_schema(0, 2),
            UnboundPartitionSpec::default(),
            SortOrder::unsorted_order(),
            directory.to_string_lossy().into_owned(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = Table::builder()
            .identifier(TableIdent::from_strs(["demo", "t"]).unwrap())
            .file_io(iceberg::io::FileIO::new_with_fs())
            .metadata(metadata)
            .build()
            .unwrap();
        let schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        let mut files = Vec::new();
        for file_index in 0..file_count {
            let parquet = ParquetWriterBuilder::new_with_match_mode(
                WriterProperties::builder()
                    .set_max_row_group_size(4096)
                    .build(),
                table.metadata().current_schema().clone(),
                FieldMatchMode::Name,
            );
            let rolling = RollingFileWriterBuilder::new_with_default_file_size(
                parquet,
                table.file_io().clone(),
                DefaultLocationGenerator::new(table.metadata().clone()).unwrap(),
                DefaultFileNameGenerator::new(
                    format!("fixture-{file_index}"),
                    None,
                    DataFileFormat::Parquet,
                ),
            );
            let mut writer = DataFileWriterBuilder::new(rolling)
                .build(None)
                .await
                .unwrap();
            let start = file_index * rows_per_file;
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        (start..start + rows_per_file).map(|id| id as i64),
                    )),
                    Arc::new(StringArray::from_iter_values(
                        (start..start + rows_per_file)
                            .map(|id| format!("original-{id:08}-payload")),
                    )),
                ],
            )
            .unwrap();
            writer.write(batch).await.unwrap();
            files.extend(writer.close().await.unwrap());
        }
        assert_eq!(files.len(), file_count);
        let commit = prepare_commit(
            &table,
            &[TableOp::AppendFiles(files.clone())],
            None,
            "main",
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let table = regression_apply(&table, &commit.request.updates);
        StreamingFixture {
            table,
            files,
            directory,
        }
    }

    async fn streaming_read(table: &Table) -> Vec<(i64, String)> {
        use arrow::array::StringArray;
        use futures::TryStreamExt;
        let batches: Vec<RecordBatch> = table
            .scan()
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            rows.extend((0..batch.num_rows()).map(|i| (ids.value(i), values.value(i).to_string())));
        }
        rows.sort();
        rows
    }

    fn streaming_op(sql: &str) -> TableOp {
        TableOp::Dml(crate::dml::parse_single_dml(sql).unwrap().unwrap().0)
    }

    async fn streaming_prepare(
        table: &Table,
        ops: &[TableOp],
        pk: Option<&[String]>,
    ) -> (Option<PreparedCommit>, Arc<streaming::ScanStats>) {
        let stats = Arc::new(streaming::ScanStats::default());
        let prepared = prepare_commit_with_stats(table, ops, pk, "main", None, stats.clone())
            .await
            .unwrap();
        (prepared, stats)
    }

    #[tokio::test]
    async fn streaming_rewrites_many_files_without_manifest_batch_retention() {
        use std::sync::atomic::Ordering::Relaxed;
        let fixture = streaming_fixture(5, streaming::BATCH_ROWS * 3).await;
        let ops = [streaming_op(
            "UPDATE demo.t SET id=id+1000000, v=concat(v, '-updated')",
        )];
        let (prepared, stats) = streaming_prepare(&fixture.table, &ops, None).await;
        let prepared = prepared.unwrap();
        assert_eq!(
            prepared.rows_by_op,
            vec![(5 * streaming::BATCH_ROWS * 3) as u64]
        );
        assert_eq!(stats.streamed_files.load(Relaxed), 5);
        assert_eq!(stats.fallback_files.load(Relaxed), 0);
        assert_eq!(stats.prefix_read_bytes.load(Relaxed), 0);
        // This limit covers several simultaneous batches but is independent of
        // the five-file manifest's 120k replacement rows.
        assert!(
            stats.peak_batch_bytes.load(Relaxed) < 2_000_000,
            "{stats:?}"
        );
        let updated = regression_apply(&fixture.table, &prepared.request.updates);
        let rows = streaming_read(&updated).await;
        assert_eq!(rows.len(), 5 * streaming::BATCH_ROWS * 3);
        for (offset, (id, value)) in rows.iter().enumerate() {
            assert_eq!(*id, 1_000_000 + offset as i64);
            assert_eq!(value, &format!("original-{offset:08}-payload-updated"));
        }
    }

    #[tokio::test]
    async fn streaming_late_match_copies_prefix_once_and_no_match_writes_nothing() {
        use std::sync::atomic::Ordering::Relaxed;
        let count = streaming::BATCH_ROWS * 4;
        let fixture = streaming_fixture(1, count).await;
        let (prepared, stats) = streaming_prepare(
            &fixture.table,
            &[streaming_op(&format!(
                "UPDATE demo.t SET v='changed' WHERE id={}",
                count - 1
            ))],
            None,
        )
        .await;
        let prepared = prepared.unwrap();
        assert_eq!(prepared.rows_by_op, vec![1]);
        assert!(stats.prefix_read_bytes.load(Relaxed) > 0);
        assert!(stats.read_bytes.load(Relaxed) <= 2 * fixture.files[0].file_size_in_bytes());
        assert_eq!(stats.output_rows.load(Relaxed), count as u64);
        let updated = regression_apply(&fixture.table, &prepared.request.updates);
        let rows = streaming_read(&updated).await;
        assert_eq!(rows.len(), count);
        assert_eq!(rows[count - 1], ((count - 1) as i64, "changed".into()));
        for (offset, (id, value)) in rows[..count - 1].iter().enumerate() {
            assert_eq!(*id, offset as i64);
            assert_eq!(value, &format!("original-{offset:08}-payload"));
        }
        // Arithmetic makes pruning unsupported: this is a real decoded no-op.
        let (none, stats) = streaming_prepare(
            &fixture.table,
            &[streaming_op(
                "UPDATE demo.t SET v='forbidden' WHERE id+1=-1",
            )],
            None,
        )
        .await;
        assert!(none.is_none());
        assert_eq!(stats.streamed_files.load(Relaxed), 1);
        assert_eq!(stats.output_rows.load(Relaxed), 0);
        assert_eq!(stats.prefix_read_bytes.load(Relaxed), 0);
    }

    #[tokio::test]
    async fn streaming_prunes_only_proven_nonmatching_files_and_keeps_pk_checks() {
        use std::sync::atomic::Ordering::Relaxed;
        let fixture = streaming_fixture(4, 1000).await;
        let (prepared, stats) = streaming_prepare(
            &fixture.table,
            &[streaming_op(
                "UPDATE demo.t SET v='matched' WHERE 1000 <= id AND id < 2000",
            )],
            None,
        )
        .await;
        assert_eq!(stats.pruned_files.load(Relaxed), 3);
        assert_eq!(stats.streamed_files.load(Relaxed), 1);
        assert!(
            stats.read_bytes.load(Relaxed)
                < fixture
                    .files
                    .iter()
                    .map(|f| f.file_size_in_bytes())
                    .sum::<u64>()
                    / 2
        );
        let prepared = prepared.unwrap();
        assert_eq!(prepared.rows_by_op, vec![1000]);
        let rows =
            streaming_read(&regression_apply(&fixture.table, &prepared.request.updates)).await;
        assert_eq!(
            rows.iter().filter(|(_, value)| value == "matched").count(),
            1000
        );
        let keys = ["id".to_string()];
        let stats = Arc::new(streaming::ScanStats::default());
        let error = prepare_commit_with_stats(
            &fixture.table,
            &[streaming_op("UPDATE demo.t SET id=2001 WHERE id=1")],
            Some(&keys),
            "main",
            None,
            stats.clone(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(
            error
                .downcast_ref::<ConstraintViolation>()
                .unwrap()
                .sqlstate,
            "23505"
        );
        assert_eq!(stats.pk_only_files.load(Relaxed), 3);
        // Unsupported OR branch must keep every file eligible.
        let (prepared, stats) = streaming_prepare(
            &fixture.table,
            &[streaming_op("DELETE FROM demo.t WHERE id=1 OR id+1=3001")],
            None,
        )
        .await;
        assert_eq!(stats.pruned_files.load(Relaxed), 0);
        assert_eq!(prepared.unwrap().rows_by_op, vec![2]);
    }

    #[tokio::test]
    async fn streaming_composed_predicates_use_updated_rows_and_fallback_is_explicit() {
        use std::sync::atomic::Ordering::Relaxed;
        let fixture = streaming_fixture(2, 100).await;
        let (prepared, stats) = streaming_prepare(
            &fixture.table,
            &[
                streaming_op("UPDATE demo.t SET id=id+1000 WHERE id < 100"),
                streaming_op("DELETE FROM demo.t WHERE id >= 1000"),
            ],
            None,
        )
        .await;
        let prepared = prepared.unwrap();
        assert_eq!(prepared.rows_by_op, vec![100, 100]);
        assert_eq!(stats.pruned_files.load(Relaxed), 0);
        let rows =
            streaming_read(&regression_apply(&fixture.table, &prepared.request.updates)).await;
        assert_eq!(rows.len(), 100);
        assert!(rows.iter().all(|(id, _)| (100..200).contains(id)));
        let (prepared, stats) = streaming_prepare(
            &fixture.table,
            &[streaming_op(
                "UPDATE demo.t SET v=CAST(random() AS VARCHAR) WHERE id=0",
            )],
            None,
        )
        .await;
        assert_eq!(stats.streamed_files.load(Relaxed), 0);
        assert_eq!(stats.fallback_files.load(Relaxed), 2);
        assert_eq!(prepared.unwrap().rows_by_op, vec![1]);
    }

    #[tokio::test]
    async fn streaming_preserves_simultaneous_assignments_nulls_and_full_delete_counts() {
        use arrow::array::StringArray;
        use futures::TryStreamExt;
        use std::sync::atomic::Ordering::Relaxed;
        let fixture = streaming_fixture(2, 4).await;
        let schema =
            Arc::new(schema_to_arrow_schema(fixture.table.metadata().current_schema()).unwrap());
        let null_row = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![None])),
                Arc::new(StringArray::from(vec![Some("null-key")])),
            ],
        )
        .unwrap();
        let appended = prepare_commit(
            &fixture.table,
            &[TableOp::Append(vec![null_row])],
            None,
            "main",
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let table = regression_apply(&fixture.table, &appended.request.updates);
        let (prepared, _) = streaming_prepare(
            &table,
            &[streaming_op(
                "UPDATE demo.t SET id=id+10, v=CAST(id AS VARCHAR) WHERE id >= 0",
            )],
            None,
        )
        .await;
        let prepared = prepared.unwrap();
        assert_eq!(prepared.rows_by_op, vec![8]);
        let updated = regression_apply(&table, &prepared.request.updates);
        let batches: Vec<RecordBatch> = updated
            .scan()
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut saw_null = false;
        let mut values = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let strings = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                if ids.is_null(row) {
                    saw_null = true;
                    assert_eq!(strings.value(row), "null-key");
                } else {
                    values.push(ids.value(row));
                    assert_eq!(strings.value(row), (ids.value(row) - 10).to_string());
                }
            }
        }
        assert!(saw_null);
        values.sort();
        assert_eq!(values, (10..18).collect::<Vec<i64>>());
        let (prepared, stats) =
            streaming_prepare(&updated, &[streaming_op("DELETE FROM demo.t")], None).await;
        let prepared = prepared.unwrap();
        assert_eq!(prepared.rows_by_op, vec![9]);
        assert_eq!(stats.output_rows.load(Relaxed), 0);
        let deleted = regression_apply(&updated, &prepared.request.updates);
        let batches: Vec<RecordBatch> = deleted
            .scan()
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    }

    #[tokio::test]
    async fn streaming_composite_pk_keeps_declared_column_order() {
        let fixture = streaming_fixture(2, 4).await;
        let keys = ["v".to_string(), "id".to_string()];
        let error = prepare_commit(
            &fixture.table,
            &[streaming_op(
                "UPDATE demo.t SET id=5, v='original-00000005-payload' WHERE id=1",
            )],
            Some(&keys),
            "main",
            None,
        )
        .await
        .err()
        .unwrap();
        assert_eq!(
            error
                .downcast_ref::<ConstraintViolation>()
                .unwrap()
                .sqlstate,
            "23505"
        );
    }

    #[tokio::test]
    async fn streaming_missing_file_metrics_keep_all_candidates() {
        use iceberg::spec::{
            DataContentType, DataFileBuilder, SortOrder, TableMetadataBuilder, UnboundPartitionSpec,
        };
        use std::sync::atomic::Ordering::Relaxed;
        let fixture = streaming_fixture(2, 1000).await;
        let metadata = TableMetadataBuilder::new(
            regression_schema(0, 2),
            UnboundPartitionSpec::default(),
            SortOrder::unsorted_order(),
            fixture
                .directory
                .join("without-metrics")
                .to_string_lossy()
                .into_owned(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = Table::builder()
            .identifier(fixture.table.identifier().clone())
            .file_io(fixture.table.file_io().clone())
            .metadata(metadata)
            .build()
            .unwrap();
        let files = fixture
            .files
            .iter()
            .map(|file| {
                DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path(file.file_path().to_string())
                    .file_format(DataFileFormat::Parquet)
                    .record_count(file.record_count())
                    .file_size_in_bytes(file.file_size_in_bytes())
                    .build()
                    .unwrap()
            })
            .collect();
        let prepared = prepare_commit(&table, &[TableOp::AppendFiles(files)], None, "main", None)
            .await
            .unwrap()
            .unwrap();
        let table = regression_apply(&table, &prepared.request.updates);
        let (prepared, stats) = streaming_prepare(
            &table,
            &[streaming_op("DELETE FROM demo.t WHERE id=1")],
            None,
        )
        .await;
        assert_eq!(stats.pruned_files.load(Relaxed), 0);
        assert_eq!(stats.streamed_files.load(Relaxed), 2);
        assert_eq!(prepared.unwrap().rows_by_op, vec![1]);
    }

    #[tokio::test]
    async fn streaming_nested_field_identity_is_checked_from_real_parquet_footer() {
        use arrow::array::StructArray;
        use datafusion::parquet::arrow::ArrowWriter;
        use iceberg::spec::{DataContentType, DataFileBuilder};
        use std::sync::atomic::Ordering::Relaxed;
        let fixture = streaming_fixture(1, 1).await;
        let field = |name: &str, id: i32, dtype| {
            Field::new(name, dtype, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        let children = arrow::datatypes::Fields::from(vec![field("child", 2, DataType::Int64)]);
        let schema = Arc::new(Schema::new(vec![field(
            "nested",
            1,
            DataType::Struct(children.clone()),
        )]));
        let nested = StructArray::new(
            children,
            vec![Arc::new(Int64Array::from_iter_values(0..50000))],
            None,
        );
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(nested)]).unwrap();
        let path = fixture.directory.join("nested.parquet");
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        let file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string_lossy().into_owned())
            .file_format(DataFileFormat::Parquet)
            .record_count(50000)
            .file_size_in_bytes(size)
            .build()
            .unwrap();
        let stats = Arc::new(streaming::ScanStats::default());
        let source = streaming::ParquetSource::open(fixture.table.file_io(), &file, stats.clone())
            .await
            .unwrap();
        let current = Schema::new(vec![field(
            "nested",
            1,
            DataType::Struct(vec![field("child", 3, DataType::Int64)].into()),
        )]);
        let error = ensure_write_schema(source.schema(), &current).unwrap_err();
        assert!(error.to_string().contains("row.nested.child"));
        assert_eq!(stats.read_requests.load(Relaxed), 2);
        assert!(stats.read_bytes.load(Relaxed) < size / 10);
        assert_eq!(stats.output_rows.load(Relaxed), 0);
    }

    #[test]
    fn physical_schema_guard_checks_struct_list_and_map_identities() {
        fn f(name: &str, id: i32, dtype: DataType) -> Arc<Field> {
            Arc::new(Field::new(name, dtype, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )])))
        }
        let inner = |id| f("child", id, DataType::Int64);
        for (old, new) in [
            (
                DataType::Struct(vec![inner(2)].into()),
                DataType::Struct(vec![inner(3)].into()),
            ),
            (DataType::List(inner(2)), DataType::List(inner(3))),
            (
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![f("key", 2, DataType::Utf8), f("value", 3, DataType::Int64)]
                                .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![f("key", 2, DataType::Utf8), f("value", 4, DataType::Int64)]
                                .into(),
                        ),
                        false,
                    )),
                    false,
                ),
            ),
        ] {
            let source = Schema::new(vec![f("parent", 1, old)]);
            let current = Schema::new(vec![f("parent", 1, new)]);
            assert!(ensure_write_schema(&source, &source).is_ok());
            assert!(ensure_write_schema(&source, &current).is_err());
        }
        let source = Schema::new(vec![f("v", 1, DataType::Int32)]);
        let current = Schema::new(vec![f("v", 1, DataType::Int64)]);
        assert!(
            ensure_write_schema(&source, &current).is_err(),
            "type promotions require deliberate projection"
        );
    }

    async fn regression_catalog() -> Arc<dyn Catalog> {
        use iceberg::memory::MemoryCatalogBuilder;
        use iceberg::CatalogBuilder;
        let catalog = MemoryCatalogBuilder::default()
            .load(
                "test",
                HashMap::from([("warehouse".to_string(), "memory://warehouse".to_string())]),
            )
            .await
            .unwrap();
        catalog
            .create_namespace(
                &iceberg::NamespaceIdent::new("demo".to_string()),
                HashMap::new(),
            )
            .await
            .unwrap();
        Arc::new(catalog)
    }

    async fn regression_table(catalog: &Arc<dyn Catalog>, name: &str) -> Table {
        catalog
            .create_table(
                &iceberg::NamespaceIdent::new("demo".to_string()),
                iceberg::TableCreation::builder()
                    .name(name.to_string())
                    .schema(regression_schema(0, 2))
                    .build(),
            )
            .await
            .unwrap()
    }

    fn regression_request(table: &Table, snapshot_id: i64) -> CommitTableRequest {
        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_sequence_number(table.metadata().next_sequence_number())
            .with_timestamp_ms(table.metadata().last_updated_ms() + 1)
            .with_manifest_list(format!("memory://warehouse/manifest-{snapshot_id}.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(table.metadata().current_schema_id())
            .build();
        CommitTableRequest {
            identifier: Some(table.identifier().clone()),
            requirements: vec![
                TableRequirement::UuidMatch {
                    uuid: table.metadata().uuid(),
                },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: table.metadata().current_schema_id(),
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: "main".to_string(),
                    snapshot_id: None,
                },
            ],
            updates: vec![
                TableUpdate::AddSnapshot { snapshot },
                TableUpdate::SetSnapshotRef {
                    ref_name: "main".to_string(),
                    reference: SnapshotReference::new(
                        snapshot_id,
                        SnapshotRetention::branch(None, None, None),
                    ),
                },
            ],
        }
    }

    // Accept the actual HTTP body sent by the production commit client. The
    // fixture can publish its catalog metadata then drop the response, or
    // leave the result unknown. No live service or environment variable needed.
    async fn regression_http(
        catalog: Arc<dyn Catalog>,
        publish: bool,
        response_status: Option<u16>,
        delay: Duration,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let (offset, length) = loop {
                let mut buf = [0u8; 1024];
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buf[..n]);
                assert!(bytes.len() < 1024 * 1024);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = std::str::from_utf8(&bytes[..end])
                        .unwrap()
                        .to_ascii_lowercase();
                    let length: usize = headers
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .unwrap()
                        .trim()
                        .parse()
                        .unwrap();
                    break (end + 4, length);
                }
            };
            while bytes.len() < offset + length {
                let mut buf = [0u8; 1024];
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buf[..n]);
            }
            let body: serde_json::Value =
                serde_json::from_slice(&bytes[offset..offset + length]).unwrap();
            if publish {
                let changes = body
                    .get("table-changes")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_else(|| vec![body]);
                for change in changes {
                    let request: CommitTableRequest = serde_json::from_value(change).unwrap();
                    let table = catalog
                        .load_table(request.identifier.as_ref().unwrap())
                        .await
                        .unwrap();
                    for requirement in &request.requirements {
                        requirement.check(Some(table.metadata())).unwrap();
                    }
                    let updated = regression_apply(&table, &request.updates);
                    updated
                        .metadata()
                        .write_to(table.file_io(), table.metadata_location().unwrap())
                        .await
                        .unwrap();
                }
            }
            tokio::time::sleep(delay).await;
            if let Some(status) = response_status {
                let response = format!(
                    "HTTP/1.1 {status} Fixture\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = socket.write_all(response.as_bytes()).await;
            }
            // Closing after publication deliberately loses the commit response.
        });
        (url, server)
    }

    fn regression_engine(catalog: Arc<dyn Catalog>, url: String) -> OverwriteEngine {
        OverwriteEngine {
            catalog,
            http: reqwest::Client::builder()
                .timeout(Duration::from_millis(100))
                .connect_timeout(Duration::from_millis(100))
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
            catalog_uri: url,
            prefix: String::new(),
            enforce_pk: false,
            branch: "main".to_string(),
            txn_endpoint: OnceLock::from(true),
        }
    }

    #[tokio::test]
    async fn committed_snapshot_reconciles_a_lost_http_response() {
        let catalog = regression_catalog().await;
        let table = regression_table(&catalog, "t").await;
        let request = regression_request(&table, 101);
        let (url, server) = regression_http(catalog.clone(), true, None, Duration::ZERO).await;
        let engine = regression_engine(catalog.clone(), url);
        assert!(matches!(
            engine.post_commit("demo", "t", &request).await.unwrap(),
            CommitOutcome::Committed
        ));
        server.await.unwrap();
        assert!(request_snapshot_visible(
            &request,
            &catalog.load_table(table.identifier()).await.unwrap()
        ));
    }

    /// A request adding `snapshot_id` on top of `parent` (the branch head
    /// it asserts), like a flush prepared against that head.
    fn evidence_request(
        table: &Table,
        snapshot_id: i64,
        parent: Option<i64>,
    ) -> CommitTableRequest {
        let mut request = regression_request(table, snapshot_id);
        for requirement in &mut request.requirements {
            if let TableRequirement::RefSnapshotIdMatch { snapshot_id, .. } = requirement {
                *snapshot_id = parent;
            }
        }
        for update in &mut request.updates {
            if let TableUpdate::AddSnapshot { snapshot } = update {
                *snapshot = Snapshot::builder()
                    .with_snapshot_id(snapshot.snapshot_id())
                    .with_parent_snapshot_id(parent)
                    .with_sequence_number(snapshot.sequence_number())
                    .with_timestamp_ms(snapshot.timestamp_ms())
                    .with_manifest_list(snapshot.manifest_list().to_string())
                    .with_summary(snapshot.summary().clone())
                    .with_schema_id(table.metadata().current_schema_id())
                    .build();
            }
        }
        request
    }

    // C5: the history of the table, not the mere absence of a snapshot,
    // decides an unknown buffered commit.
    #[tokio::test]
    async fn commit_evidence_reads_landed_rejected_and_not_yet_from_history() {
        let catalog = regression_catalog().await;
        let table = regression_table(&catalog, "t").await;
        let ours = evidence_request(&table, 401, None);
        // Nothing moved: the commit has not landed and can still land.
        assert_eq!(
            commit_evidence(&ours, table.metadata()),
            CommitEvidence::NotYet
        );
        // It landed: its snapshot is in the table.
        let landed = regression_apply(&table, &ours.updates);
        assert_eq!(
            commit_evidence(&ours, landed.metadata()),
            CommitEvidence::Landed
        );
        // A later commit on top keeps it landed (it is on the chain).
        let later = evidence_request(&landed, 402, Some(401));
        let after = regression_apply(&landed, &later.updates);
        assert_eq!(
            commit_evidence(&ours, after.metadata()),
            CommitEvidence::Landed
        );
        // Another writer moved the branch past our parent without it: the
        // assert-ref-snapshot-id can never pass again.
        let foreign = evidence_request(&table, 403, None);
        let moved = regression_apply(&table, &foreign.updates);
        assert_eq!(
            commit_evidence(&ours, moved.metadata()),
            CommitEvidence::Rejected
        );
        let foreign_next = evidence_request(&moved, 404, Some(403));
        let moved_twice = regression_apply(&moved, &foreign_next.updates);
        assert_eq!(
            commit_evidence(&ours, moved_twice.metadata()),
            CommitEvidence::Rejected
        );
        // Ours asserted head 403; the branch moved on to 404 without it.
        let ours_on_403 = evidence_request(&moved, 405, Some(403));
        assert_eq!(
            commit_evidence(&ours_on_403, moved_twice.metadata()),
            CommitEvidence::Rejected
        );
    }

    // C5: no proof either way stays unknown — another table under the same
    // name, or a chain that does not lead back to the asserted parent.
    #[tokio::test]
    async fn commit_evidence_without_proof_stays_unknown() {
        let catalog = regression_catalog().await;
        let table = regression_table(&catalog, "t").await;
        let other = regression_table(&catalog, "other").await;
        let ours = evidence_request(&other, 501, None);
        assert_eq!(
            commit_evidence(&ours, table.metadata()),
            CommitEvidence::Unknown
        );
        // The branch was reset to a chain that never passes our parent.
        let base = regression_apply(&table, &evidence_request(&table, 502, None).updates);
        let ours = evidence_request(&base, 503, Some(502));
        let reset = regression_apply(&table, &evidence_request(&table, 504, None).updates);
        assert_eq!(
            commit_evidence(&ours, reset.metadata()),
            CommitEvidence::Unknown
        );
    }

    #[tokio::test]
    async fn missing_snapshot_and_server_errors_remain_unknown() {
        for (status, delay) in [
            (None, Duration::ZERO),
            (Some(503), Duration::ZERO),
            (Some(200), Duration::from_millis(250)),
        ] {
            let catalog = regression_catalog().await;
            let table = regression_table(&catalog, "t").await;
            let request = regression_request(&table, 102);
            let (url, server) = regression_http(catalog.clone(), false, status, delay).await;
            let engine = regression_engine(catalog.clone(), url);
            let error = engine
                .post_commit("demo", "t", &request)
                .await
                .err()
                .unwrap();
            assert!(error.downcast_ref::<CommitUnknown>().is_some(), "{error:#}");
            assert!(!error.to_string().contains("rolled back"));
            assert!(catalog
                .load_table(table.identifier())
                .await
                .unwrap()
                .metadata()
                .current_snapshot()
                .is_none());
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn atomic_multi_table_lost_response_requires_all_snapshot_evidence() {
        let catalog = regression_catalog().await;
        let a = regression_request(&regression_table(&catalog, "a").await, 201);
        let b = regression_request(&regression_table(&catalog, "b").await, 202);
        let (url, server) = regression_http(catalog.clone(), true, None, Duration::ZERO).await;
        let engine = regression_engine(catalog.clone(), url);
        assert!(matches!(
            engine.post_transaction(&[&a, &b]).await.unwrap(),
            TxnCommitOutcome::Committed
        ));
        server.await.unwrap();
        let missing = regression_request(&regression_table(&catalog, "c").await, 203);
        assert!(
            !engine.reconcile_commits(&[&a, &missing]).await,
            "one visible table is not enough"
        );
    }

    #[tokio::test]
    async fn requirement_conflicts_remain_definite_and_do_not_reconcile() {
        let catalog = regression_catalog().await;
        let table = regression_table(&catalog, "t").await;
        let request = regression_request(&table, 301);
        let (url, server) =
            regression_http(catalog.clone(), false, Some(409), Duration::ZERO).await;
        let engine = regression_engine(catalog, url);
        assert!(matches!(
            engine.post_commit("demo", "t", &request).await.unwrap(),
            CommitOutcome::Conflict(_)
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn pinned_schema_change_aborts_even_when_snapshot_does_not_move() {
        let catalog = regression_catalog().await;
        let table = regression_table(&catalog, "t").await;
        let evolved = regression_apply(
            &table,
            &[
                TableUpdate::AddSchema {
                    schema: regression_schema(1, 3),
                },
                TableUpdate::SetCurrentSchema { schema_id: 1 },
            ],
        );
        evolved
            .metadata()
            .write_to(table.file_io(), table.metadata_location().unwrap())
            .await
            .unwrap();
        let engine = regression_engine(catalog, "http://127.0.0.1:1".into());
        let error = engine
            .commit_pinned(table.identifier(), None, WriteIdentity::of(&table), &[])
            .await
            .err()
            .unwrap();
        assert!(error.downcast_ref::<CommitConflict>().is_some());
        assert!(error.to_string().contains("schema"));
    }

    #[tokio::test]
    async fn replaced_empty_table_aborts_original_transaction_pin() {
        let catalog = regression_catalog().await;
        let original = regression_table(&catalog, "replaced").await;
        catalog.drop_table(original.identifier()).await.unwrap();
        let replacement = regression_table(&catalog, "replaced").await;
        assert_eq!(
            original.metadata().current_snapshot_id(),
            replacement.metadata().current_snapshot_id()
        );
        assert_eq!(
            original.metadata().current_schema_id(),
            replacement.metadata().current_schema_id()
        );
        assert_ne!(original.metadata().uuid(), replacement.metadata().uuid());
        let engine = regression_engine(catalog, "http://127.0.0.1:1".into());
        let error = engine
            .commit_pinned(
                original.identifier(),
                None,
                WriteIdentity::of(&original),
                &[],
            )
            .await
            .err()
            .unwrap();
        assert!(error.downcast_ref::<CommitConflict>().is_some());
        assert!(error.to_string().contains("replaced"));
    }

    #[test]
    fn write_compression_defaults_to_zstd_and_honors_table_properties() {
        use datafusion::parquet::basic::Compression;
        let map = |kv: &[(&str, &str)]| {
            kv.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<std::collections::HashMap<_, _>>()
        };
        // Unset → zstd (NOT the parquet-crate UNCOMPRESSED default).
        assert!(matches!(write_compression(&map(&[])), Compression::ZSTD(_)));
        // Codec names are honored, case-insensitively.
        assert!(matches!(
            write_compression(&map(&[("write.parquet.compression-codec", "SNAPPY")])),
            Compression::SNAPPY
        ));
        assert_eq!(
            write_compression(&map(&[("write.parquet.compression-codec", "uncompressed")])),
            Compression::UNCOMPRESSED
        );
        assert!(matches!(
            write_compression(&map(&[("write.parquet.compression-codec", "gzip")])),
            Compression::GZIP(_)
        ));
        // brotli and lz4_raw are honored, not silently downgraded to zstd.
        assert!(matches!(
            write_compression(&map(&[("write.parquet.compression-codec", "brotli")])),
            Compression::BROTLI(_)
        ));
        assert_eq!(
            write_compression(&map(&[("write.parquet.compression-codec", "lz4_raw")])),
            Compression::LZ4_RAW
        );
        // A set-but-unsupported codec falls back to a valid zstd (with a warn).
        assert!(matches!(
            write_compression(&map(&[("write.parquet.compression-codec", "lzo")])),
            Compression::ZSTD(_)
        ));
        // A malformed level does not fail — it falls back to a valid zstd codec.
        assert!(matches!(
            write_compression(&map(&[
                ("write.parquet.compression-codec", "zstd"),
                ("write.parquet.compression-level", "not-a-number"),
            ])),
            Compression::ZSTD(_)
        ));
    }

    #[test]
    fn multi_table_transaction_body_wraps_per_table_requirements() {
        // N per-table CommitTableRequests (with their assert-ref-snapshot-id
        // pins) become ONE {"table-changes": [...]} wire body, identifiers
        // included — the exact CommitTransactionRequest shape Lakekeeper's
        // POST /v1/{prefix}/transactions/commit expects.
        let r1 = CommitTableRequest {
            identifier: Some(TableIdent::from_strs(["ns", "t1"]).unwrap()),
            requirements: vec![TableRequirement::RefSnapshotIdMatch {
                r#ref: "main".to_string(),
                snapshot_id: Some(123),
            }],
            updates: vec![],
        };
        let r2 = CommitTableRequest {
            identifier: Some(TableIdent::from_strs(["ns", "t2"]).unwrap()),
            requirements: vec![TableRequirement::RefSnapshotIdMatch {
                r#ref: "main".to_string(),
                snapshot_id: None,
            }],
            updates: vec![],
        };
        let body = transaction_request_body(&[&r1, &r2]);
        let changes = body
            .get("table-changes")
            .and_then(|v| v.as_array())
            .expect("body must carry a table-changes array");
        assert_eq!(changes.len(), 2);
        let str_at = |i: usize, ptr: &str| {
            changes[i]
                .pointer(ptr)
                .and_then(|v| v.as_str())
                .map(str::to_string)
        };
        assert_eq!(str_at(0, "/identifier/name").as_deref(), Some("t1"));
        assert_eq!(str_at(0, "/identifier/namespace/0").as_deref(), Some("ns"));
        assert_eq!(str_at(1, "/identifier/name").as_deref(), Some("t2"));
        assert_eq!(
            str_at(0, "/requirements/0/type").as_deref(),
            Some("assert-ref-snapshot-id")
        );
        assert_eq!(str_at(0, "/requirements/0/ref").as_deref(), Some("main"));
        assert_eq!(
            changes[0]
                .pointer("/requirements/0/snapshot-id")
                .and_then(|v| v.as_i64()),
            Some(123)
        );
        // A None pin ("ref must not exist") serializes as an EXPLICIT null,
        // never omitted — omitting it would change the assertion's meaning.
        assert!(changes[1]
            .pointer("/requirements/0/snapshot-id")
            .is_some_and(|v| v.is_null()));
    }

    #[test]
    fn txn_endpoint_capability_interpretation() {
        use reqwest::StatusCode;
        // The endpoint answered the data-free probe: it exists. 400/422 are
        // the expected request-level validation answers (Lakekeeper 0.13.1:
        // 400 TableIdentifierRequiredForCommitTransaction); 2xx/409 also
        // prove a handler is behind the route.
        for s in [
            StatusCode::OK,
            StatusCode::NO_CONTENT,
            StatusCode::BAD_REQUEST,
            StatusCode::CONFLICT,
            StatusCode::UNPROCESSABLE_ENTITY,
        ] {
            assert_eq!(txn_endpoint_capability(s), Some(true), "{s}");
        }
        // Routing-level "no such endpoint" answers.
        for s in [
            StatusCode::NOT_FOUND,
            StatusCode::METHOD_NOT_ALLOWED,
            StatusCode::NOT_IMPLEMENTED,
        ] {
            assert_eq!(txn_endpoint_capability(s), Some(false), "{s}");
        }
        // Indeterminate (catalog restart, gateway, auth): must NOT be
        // cached either way — the caller re-probes next time.
        for s in [
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::GATEWAY_TIMEOUT,
            StatusCode::UNAUTHORIZED,
            StatusCode::TOO_MANY_REQUESTS,
        ] {
            assert_eq!(txn_endpoint_capability(s), None, "{s}");
        }
    }

    #[test]
    fn branch_ref_request_builders_guard_and_anchor() {
        let ident = TableIdent::from_strs(["demo", "trips"]).unwrap();
        let uuid = Uuid::new_v4();

        // create (forking main's head): uuid match + "ref must not exist"
        // guard + main pinned to the captured head + set-snapshot-ref.
        let create = serde_json::to_value(set_branch_ref_request(&ident, uuid, "dev", 42, true))
            .expect("create request serializes");
        assert_eq!(
            create
                .pointer("/requirements/0/type")
                .and_then(|v| v.as_str()),
            Some("assert-table-uuid")
        );
        assert_eq!(
            create
                .pointer("/requirements/1/type")
                .and_then(|v| v.as_str()),
            Some("assert-ref-snapshot-id")
        );
        assert_eq!(
            create
                .pointer("/requirements/1/ref")
                .and_then(|v| v.as_str()),
            Some("dev")
        );
        assert!(create
            .pointer("/requirements/1/snapshot-id")
            .is_some_and(|v| v.is_null()));
        // The main anchor: assert-ref-snapshot-id main=<src>, making the
        // fork point (and, across tables in create-all, the whole cut)
        // consistent-or-nothing.
        assert_eq!(
            create
                .pointer("/requirements/2/type")
                .and_then(|v| v.as_str()),
            Some("assert-ref-snapshot-id")
        );
        assert_eq!(
            create
                .pointer("/requirements/2/ref")
                .and_then(|v| v.as_str()),
            Some("main")
        );
        assert_eq!(
            create
                .pointer("/requirements/2/snapshot-id")
                .and_then(|v| v.as_i64()),
            Some(42)
        );
        assert_eq!(
            create.pointer("/updates/0/action").and_then(|v| v.as_str()),
            Some("set-snapshot-ref")
        );
        assert_eq!(
            create
                .pointer("/updates/0/ref-name")
                .and_then(|v| v.as_str()),
            Some("dev")
        );
        assert_eq!(
            create
                .pointer("/updates/0/snapshot-id")
                .and_then(|v| v.as_i64()),
            Some(42)
        );

        // create from an explicit --at-snapshot: the user chose the fork
        // point, so NO main anchor is carried (main is free to move).
        let create_at =
            serde_json::to_value(set_branch_ref_request(&ident, uuid, "dev", 42, false))
                .expect("at-snapshot create request serializes");
        assert_eq!(
            create_at
                .pointer("/requirements")
                .and_then(|v| v.as_array())
                .map(Vec::len),
            Some(2)
        );
        assert!(create_at.pointer("/requirements/2").is_none());

        // drop: anchored at the current head + remove-snapshot-ref.
        let drop = serde_json::to_value(remove_branch_ref_request(&ident, uuid, "dev", 42))
            .expect("drop request serializes");
        assert_eq!(
            drop.pointer("/requirements/1/snapshot-id")
                .and_then(|v| v.as_i64()),
            Some(42)
        );
        assert_eq!(
            drop.pointer("/updates/0/action").and_then(|v| v.as_str()),
            Some("remove-snapshot-ref")
        );
        assert_eq!(
            drop.pointer("/updates/0/ref-name").and_then(|v| v.as_str()),
            Some("dev")
        );
    }

    fn stmt(kind: DmlKind, predicate: Option<&str>) -> DmlStatement {
        DmlStatement {
            kind,
            namespace: "demo".into(),
            table: "trips".into(),
            alias: None,
            predicate: predicate.map(str::to_string),
        }
    }

    #[test]
    fn delete_sql_uses_is_distinct_from_true_for_survivors() {
        let s = stmt(DmlKind::Delete, Some("trip_id = 7"));
        let sql = DmlSql::new(&s, ["trip_id", "city"].into_iter()).unwrap();
        assert_eq!(
            sql.count_matched.as_deref(),
            Some("SELECT count(*) FROM \"demo\".\"trips\" WHERE (trip_id = 7)")
        );
        assert_eq!(
            sql.survivors.as_deref(),
            Some(
                "SELECT \"trip_id\", \"city\" FROM \"demo\".\"trips\" \
                 WHERE (trip_id = 7) IS DISTINCT FROM TRUE"
            )
        );
        assert!(sql.rewrite.is_none());
    }

    #[test]
    fn update_sql_wraps_assignments_in_case_when() {
        let s = stmt(
            DmlKind::Update {
                assignments: vec![("fare".into(), "99.9".into())],
            },
            Some("trip_id = 7"),
        );
        let sql = DmlSql::new(&s, ["trip_id", "fare"].into_iter()).unwrap();
        assert_eq!(
            sql.rewrite.as_deref(),
            Some(
                "SELECT \"trip_id\", \
                 CASE WHEN (trip_id = 7) THEN (99.9) ELSE \"fare\" END AS \"fare\" \
                 FROM \"demo\".\"trips\""
            )
        );
        assert!(sql.survivors.is_none());
    }

    #[test]
    fn update_rejects_unknown_column() {
        let s = stmt(
            DmlKind::Update {
                assignments: vec![("nope".into(), "1".into())],
            },
            None,
        );
        let err = DmlSql::new(&s, ["trip_id"].into_iter()).unwrap_err();
        assert!(err.to_string().contains("does not exist"));
    }

    // FIX (S2): the shared schema-only validation raises the EXACT error
    // the sync path raises for an unknown SET column (it IS DmlSql::new's
    // error) regardless of whether any row matches — which is what lets the
    // keyed fast path (buffer.rs) validate a missing-key UPDATE identically
    // to the synchronous path before answering.
    #[tokio::test]
    async fn validate_dml_matches_sync_validation_without_rows() {
        let schema: ArrowSchemaRef = Arc::new(Schema::new(vec![
            Field::new("trip_id", DataType::Int64, true),
            Field::new("fare", DataType::Float64, true),
        ]));
        // Unknown SET column: identical text to the sync path's eager
        // DmlSql::new validation inside prepare_commit.
        let s = stmt(
            DmlKind::Update {
                assignments: vec![("nope".into(), "'x'".into())],
            },
            Some("trip_id = 7"),
        );
        let err = validate_dml_against_schema(&s, &schema)
            .await
            .unwrap_err()
            .to_string();
        let sync_err = DmlSql::new(&s, ["trip_id", "fare"].into_iter())
            .unwrap_err()
            .to_string();
        assert_eq!(err, sync_err);
        assert_eq!(err, "column \"nope\" of relation \"trips\" does not exist");
        // Un-castable SET literal on a NON-matching key: the sync path does
        // NOT error here either (matched == 0 short-circuits before the
        // rewrite runs; even when it runs, CASE type unification widens to
        // Utf8 and the failure only materializes when a MATCHED row's value
        // must cast back) — the probe evaluates the same rewrite SQL over
        // zero rows and therefore accepts exactly what sync accepts.
        let s = stmt(
            DmlKind::Update {
                assignments: vec![("fare".into(), "'not-a-number'".into())],
            },
            Some("trip_id = 7"),
        );
        validate_dml_against_schema(&s, &schema).await.unwrap();
        // A structurally invalid SET expression, though, errors before any
        // key lookup — same as sync's plan-time failure.
        let s = stmt(
            DmlKind::Update {
                assignments: vec![("fare".into(), "no_such_col + 1".into())],
            },
            Some("trip_id = 7"),
        );
        assert!(validate_dml_against_schema(&s, &schema).await.is_err());
        // A valid UPDATE and any DELETE pass.
        let s = stmt(
            DmlKind::Update {
                assignments: vec![("fare".into(), "99.9".into())],
            },
            Some("trip_id = 7"),
        );
        validate_dml_against_schema(&s, &schema).await.unwrap();
        let s = stmt(DmlKind::Delete, Some("trip_id = 7"));
        validate_dml_against_schema(&s, &schema).await.unwrap();
    }

    #[test]
    fn unpredicated_update_has_no_count_query() {
        let s = stmt(
            DmlKind::Update {
                assignments: vec![("fare".into(), "0".into())],
            },
            None,
        );
        let sql = DmlSql::new(&s, ["fare"].into_iter()).unwrap();
        assert!(sql.count_matched.is_none());
        assert_eq!(
            sql.rewrite.as_deref(),
            Some("SELECT (0) AS \"fare\" FROM \"demo\".\"trips\"")
        );
    }

    #[test]
    fn alias_is_preserved_in_from_clause() {
        let s = DmlStatement {
            kind: DmlKind::Delete,
            namespace: "demo".into(),
            table: "trips".into(),
            alias: Some("t".into()),
            predicate: Some("t.trip_id = 7".into()),
        };
        let sql = DmlSql::new(&s, ["trip_id"].into_iter()).unwrap();
        assert!(sql
            .count_matched
            .as_deref()
            .unwrap()
            .contains("FROM \"demo\".\"trips\" AS \"t\""));
    }

    #[test]
    fn urlencode_escapes_non_unreserved() {
        assert_eq!(urlencode("demo"), "demo");
        assert_eq!(urlencode("a b/c"), "a%20b%2Fc");
    }

    fn rows(ids: &[i64], fares: &[f64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("trip_id", DataType::Int64, true),
            Field::new("fare", DataType::Float64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Float64Array::from(fares.to_vec())),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn bounded_dml_accounts_canonical_cast_output_and_releases_deleted_state() {
        use crate::retention::{MemoryLimit, RetainedPool, RetentionBudget};
        let schema = Arc::new(Schema::new(vec![Field::new(
            "trip_id",
            DataType::Int64,
            true,
        )]));
        let input = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(0..4096))],
        )
        .unwrap();
        let columns = vec!["trip_id".to_string()];
        let update = stmt(
            DmlKind::Update {
                assignments: vec![("trip_id".into(), "trip_id > 0".into())],
            },
            None,
        );
        let runtime = SessionContext::new().runtime_env();
        let total = RetainedPool::new(1_000_000, "all transactions");
        let budget = RetentionBudget::new(1_000_000, total.clone());
        let (_, output, reservation) = apply_dml_to_batches_bounded(
            &update,
            &columns,
            vec![input.clone()],
            budget,
            runtime.clone(),
        )
        .await
        .unwrap();
        assert_eq!(output[0].schema(), schema);
        assert_eq!(output[0].column(0).as_primitive::<Int64Type>().value(1), 1);
        let canonical_bytes: usize = output
            .iter()
            .map(|b| b.get_array_memory_size() + std::mem::size_of::<RecordBatch>())
            .sum();
        assert_eq!(
            total.used(),
            canonical_bytes,
            "charge the cast Int64 arrays, not the Boolean projection"
        );
        drop(reservation);
        assert_eq!(total.used(), 0);
        let budget = RetentionBudget::new(4096, total.clone());
        let error = apply_dml_to_batches_bounded(
            &update,
            &columns,
            vec![input.clone()],
            budget,
            runtime.clone(),
        )
        .await
        .unwrap_err();
        assert!(error.downcast_ref::<MemoryLimit>().is_some());
        assert_eq!(total.used(), 0);

        let budget = RetentionBudget::new(1_000_000, total.clone());
        let mut previous = Some(budget.reservation());
        previous
            .as_mut()
            .unwrap()
            .grow(input.get_array_memory_size())
            .unwrap();
        let (matched, output, replacement) = apply_dml_to_batches_bounded(
            &stmt(DmlKind::Delete, None),
            &columns,
            vec![input],
            budget,
            runtime,
        )
        .await
        .unwrap();
        assert_eq!(matched, 4096);
        assert!(output.is_empty());
        assert!(
            replacement.is_some(),
            "empty changed state replaces the old reservation"
        );
        previous = replacement;
        assert_eq!(total.used(), 0);
        drop(previous);
    }

    #[tokio::test]
    async fn apply_dml_delete_removes_matched_rows() {
        let cols = vec!["trip_id".to_string(), "fare".to_string()];
        let s = stmt(DmlKind::Delete, Some("trip_id = 2"));
        let (matched, out) =
            apply_dml_to_batches(&s, &cols, vec![rows(&[1, 2, 3], &[1.0, 2.0, 3.0])])
                .await
                .unwrap();
        assert_eq!(matched, 1);
        let n: usize = out.iter().map(|b| b.num_rows()).sum();
        assert_eq!(n, 2);
    }

    #[tokio::test]
    async fn apply_dml_update_keeps_row_count_and_changes_values() {
        let cols = vec!["trip_id".to_string(), "fare".to_string()];
        let s = stmt(
            DmlKind::Update {
                assignments: vec![("fare".into(), "99.0".into())],
            },
            Some("trip_id = 1"),
        );
        let (matched, out) = apply_dml_to_batches(&s, &cols, vec![rows(&[1, 2], &[1.0, 2.0])])
            .await
            .unwrap();
        assert_eq!(matched, 1);
        let n: usize = out.iter().map(|b| b.num_rows()).sum();
        assert_eq!(n, 2);
    }

    #[tokio::test]
    async fn apply_dml_no_match_keeps_batches_untouched() {
        let cols = vec!["trip_id".to_string(), "fare".to_string()];
        let s = stmt(DmlKind::Delete, Some("trip_id = 999"));
        let input = vec![rows(&[1, 2], &[1.0, 2.0])];
        let (matched, out) = apply_dml_to_batches(&s, &cols, input.clone())
            .await
            .unwrap();
        assert_eq!(matched, 0);
        assert_eq!(out.len(), input.len());
    }

    #[tokio::test]
    async fn check_pk_rejects_duplicates_with_23505() {
        let batch = rows(&[1, 2, 2], &[1.0, 2.0, 3.0]).project(&[0]).unwrap();
        let err = check_pk(&["trip_id".to_string()], &[batch], "trips")
            .await
            .unwrap_err();
        let v = err
            .downcast_ref::<ConstraintViolation>()
            .expect("typed violation");
        assert_eq!(v.sqlstate, "23505");
        assert!(v.message.contains("trips_pkey"));
        assert!(v.message.contains("(2)"));
    }

    #[tokio::test]
    async fn check_pk_rejects_nulls_with_23502() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "trip_id",
            DataType::Int64,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![Some(1), None]))],
        )
        .unwrap();
        let err = check_pk(&["trip_id".to_string()], &[batch], "trips")
            .await
            .unwrap_err();
        let v = err
            .downcast_ref::<ConstraintViolation>()
            .expect("typed violation");
        assert_eq!(v.sqlstate, "23502");
    }

    #[tokio::test]
    async fn check_pk_accepts_unique_keys() {
        let batch = rows(&[1, 2, 3], &[1.0, 2.0, 3.0]).project(&[0]).unwrap();
        check_pk(&["trip_id".to_string()], &[batch], "trips")
            .await
            .unwrap();
    }
}
