//! Statement deadline (`statement_timeout`) and query cancellation
//! (`CancelRequest`) for the pgwire listener.
//!
//! # What bounds a statement
//!
//! [`run`] races the whole statement future — planning, execution AND the
//! streaming of every result batch to the socket, which is where most of a
//! large scan's time goes — against the statement's deadline and its cancel
//! signal. The handler wrappers in `traced.rs` call it around pgwire's own
//! `_on_query` / `_on_execute` (and Parse, which plans). When the
//! deadline or a cancel wins, the statement future is DROPPED: that drops
//! the DataFusion stream and the physical plan, so every memory reservation
//! it held returns to the pool, and the client gets SQLSTATE 57014.
//!
//! The deadline is, in order: the transaction's `SET LOCAL
//! statement_timeout`, else the session's `SET statement_timeout` (0 = no
//! limit, PostgreSQL units), else `ICEGRES_STATEMENT_TIMEOUT_MS` (default 0
//! = no limit). It covers ONE statement: one extended-protocol Execute (a
//! suspended portal keeps its stream, and gets a fresh deadline, on the next
//! Execute), or one statement of a simple-query string. In a string, the
//! [`StatementBoundaryHook`] restarts the deadline before each statement and
//! re-reads the setting, so `SET statement_timeout = 100; SELECT …` bounds
//! the SELECT (the PostgreSQL 13+ behavior). The rows of a string's
//! statements are only streamed once the whole string has run, so that
//! streaming counts against the LAST statement's deadline.
//!
//! # Cancellation
//!
//! Each connection is given a random `(pid, secret)` backend key at startup
//! (BackendKeyData), drawn from the OS CSPRNG. A `CancelRequest` carrying a
//! matching pair cancels the statement that connection is running; anything
//! else — unknown pid, wrong secret, idle connection — is ignored silently,
//! as PostgreSQL does. The secret is compared without an early exit.
//!
//! # Writes: the commit point
//!
//! A statement may be interrupted only BEFORE it starts to publish. Code
//! that is about to send a catalog commit (or flush the shared write buffer)
//! holds a [`commit_scope`] around it; while it does, an expired deadline or
//! a cancel no longer drops the statement — the commit runs to its end. So an
//! interrupted write either never committed (its data files, if any, are
//! unreferenced orphans for `maintain remove-orphans`) or committed and says
//! so; it is never half-applied and never strands rows in the write buffer.
//!
//! The mark is scoped, not sticky. Once the commit is DEFINITELY not applied
//! (a 409 conflict before a retry, a definite 4xx refusal) the scope ends and
//! the statement is interruptible again, so a retry loop stays bounded. Once
//! it applied, or its outcome is unknown, the mark stays until the statement
//! ends. A buffer flush (a fence before another statement) releases the mark
//! once its rows are durable, so the statement that triggered it keeps its
//! deadline. The next statement of a string always starts unmarked.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{ParamValues, ToDFSchema};
use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{ContextModifier, DiscardObject, Expr, Set, Statement};
use datafusion_postgres::pgwire::api::results::{
    DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response, Tag,
};
use datafusion_postgres::pgwire::api::{ClientInfo, Type};
use datafusion_postgres::pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use datafusion_postgres::pgwire::messages::startup::SecretKey;
use datafusion_postgres::QueryHook;
use iceberg::table::Table;
use iceberg::{Catalog, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent};
use tokio::sync::Notify;

/// Environment variable carrying the server-wide default statement timeout
/// in milliseconds (0 or unset = no limit).
pub const STATEMENT_TIMEOUT_ENV: &str = "ICEGRES_STATEMENT_TIMEOUT_MS";

/// Session metadata key holding an explicit `SET statement_timeout`, in ms.
/// Present = the session chose (0 included); absent = the server default.
pub const SESSION_TIMEOUT_KEY: &str = "icegres_statement_timeout_ms";

/// Session metadata key holding a `SET LOCAL statement_timeout`, in ms. It
/// overrides [`SESSION_TIMEOUT_KEY`] until the transaction ends (the wire
/// handlers drop it once the connection is idle again).
pub const LOCAL_TIMEOUT_KEY: &str = "icegres_statement_timeout_local_ms";

/// Why a statement was interrupted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interrupt {
    Timeout,
    UserRequest,
}

impl Interrupt {
    /// The PostgreSQL error for this interruption (SQLSTATE 57014).
    pub fn error(self) -> PgWireError {
        let message = match self {
            Interrupt::Timeout => "canceling statement due to statement timeout",
            Interrupt::UserRequest => "canceling statement due to user request",
        };
        PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_owned(),
            "57014".to_owned(),
            message.to_owned(),
        )))
    }
}

/// Control block of one running statement (one wire message: a Query
/// string, a Parse or an Execute).
#[derive(Default)]
struct StatementCtl {
    cancelled: AtomicBool,
    wake: Notify,
    /// Set while the statement is past its commit point (see
    /// [`commit_scope`]).
    committing: AtomicBool,
    /// Bumped by [`begin_statement`] at each statement of a simple-query
    /// string: [`run`] then restarts the deadline from `timeout_ms`.
    generation: AtomicU64,
    /// The current statement's deadline in ms (0 = none).
    timeout_ms: AtomicU64,
}

impl StatementCtl {
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        // notify_one stores a permit, so a cancel that lands before the
        // waiter first polls is not lost.
        self.wake.notify_one();
    }

    async fn cancelled(&self) {
        while !self.cancelled.load(Ordering::SeqCst) {
            self.wake.notified().await;
        }
    }
}

tokio::task_local! {
    static CURRENT: Arc<StatementCtl>;
}

/// Mark the running statement as past its commit point: from here on it is
/// no longer interrupted by its deadline or a cancel, so the commit that
/// follows is reported, never abandoned mid-flight. A no-op outside a
/// pgwire statement (background flusher, Flight, maintenance).
pub fn enter_commit() {
    let _ = CURRENT.try_with(|ctl| ctl.committing.store(true, Ordering::SeqCst));
}

/// Mark the running statement as past its commit point until the returned
/// scope is dropped, which restores the previous mark: the commit it guards
/// was definitely not applied (or, for a flush, is durable and the statement
/// that fenced may be interrupted again). [`CommitScope::keep`] keeps the
/// mark for the rest of the statement instead (applied, or outcome unknown).
/// A no-op outside a pgwire statement.
pub fn commit_scope() -> CommitScope {
    let ctl = CURRENT.try_with(|ctl| ctl.clone()).ok();
    let prev = ctl
        .as_ref()
        .is_some_and(|ctl| ctl.committing.swap(true, Ordering::SeqCst));
    CommitScope {
        ctl,
        prev,
        keep: false,
    }
}

/// See [`commit_scope`].
#[must_use = "the commit mark ends when the scope is dropped"]
pub struct CommitScope {
    ctl: Option<Arc<StatementCtl>>,
    prev: bool,
    keep: bool,
}

impl CommitScope {
    /// The commit applied or its outcome is unknown: keep the statement
    /// marked until it ends.
    pub fn keep(mut self) {
        self.keep = true;
    }
}

impl Drop for CommitScope {
    fn drop(&mut self) {
        if self.keep {
            return;
        }
        if let Some(ctl) = &self.ctl {
            ctl.committing.store(self.prev, Ordering::SeqCst);
        }
    }
}

/// Start the next statement of a simple-query string: clear the commit mark
/// the previous statement may have left and restart the deadline with
/// `timeout` (re-read from the session, so a `SET` earlier in the string
/// applies). A no-op outside a pgwire statement.
pub fn begin_statement(timeout: Option<Duration>) {
    let _ = CURRENT.try_with(|ctl| {
        ctl.committing.store(false, Ordering::SeqCst);
        ctl.timeout_ms.store(timeout_ms(timeout), Ordering::SeqCst);
        ctl.generation.fetch_add(1, Ordering::SeqCst);
    });
}

fn timeout_ms(timeout: Option<Duration>) -> u64 {
    timeout.map_or(0, |d| {
        u64::try_from(d.as_millis()).unwrap_or(u64::MAX).max(1)
    })
}

/// The Iceberg catalog as the server uses it, with every catalog WRITE
/// (namespace/table create, update, drop, rename, register — `update_table`
/// is the stock INSERT's commit) marked as the running statement's commit
/// point. Reads pass straight through and stay interruptible.
#[derive(Debug)]
pub struct CommitMarkingCatalog(pub Arc<dyn Catalog>);

#[async_trait]
impl Catalog for CommitMarkingCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.0.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        enter_commit();
        self.0.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.0.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.0.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        enter_commit();
        self.0.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        enter_commit();
        self.0.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.0.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        enter_commit();
        self.0.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.0.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        enter_commit();
        self.0.drop_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.0.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        enter_commit();
        self.0.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        enter_commit();
        self.0.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        // A conflict is definitely not applied and iceberg's transaction
        // retries it (reloading the table): stay interruptible for that.
        let scope = commit_scope();
        let res = self.0.update_table(commit).await;
        if !matches!(&res, Err(e) if e.kind() == iceberg::ErrorKind::CatalogCommitConflicts) {
            scope.keep();
        }
        res
    }
}

/// One live connection's backend key and the statement it is running.
struct ConnEntry {
    secret: i32,
    running: Mutex<Option<Arc<StatementCtl>>>,
}

fn registry() -> &'static Mutex<HashMap<i32, Arc<ConnEntry>>> {
    static R: OnceLock<Mutex<HashMap<i32, Arc<ConnEntry>>>> = OnceLock::new();
    R.get_or_init(Default::default)
}

/// Sixteen bytes from the OS CSPRNG (uuid's v4 generator reads getrandom).
fn random_bytes() -> [u8; 16] {
    *uuid::Uuid::new_v4().as_bytes()
}

/// A connection's registered backend key. Dropping it (the connection
/// ended) deregisters the key, so a stale CancelRequest finds nothing.
pub struct ConnKey {
    pid: i32,
    secret: i32,
}

impl ConnKey {
    /// Register a fresh random `(pid, secret)`: pid > 0 and unique among
    /// live connections, secret independent of it.
    pub fn register() -> Self {
        loop {
            let b = random_bytes();
            // v4 fixes bits in bytes 6 and 8 only: bytes 0..4 and 10..14
            // are fully random.
            let pid = i32::from_be_bytes([b[0], b[1], b[2], b[3]]) & i32::MAX;
            let secret = i32::from_be_bytes([b[10], b[11], b[12], b[13]]);
            if pid == 0 {
                continue;
            }
            let mut reg = registry().lock().expect("backend key registry poisoned");
            if let std::collections::hash_map::Entry::Vacant(slot) = reg.entry(pid) {
                slot.insert(Arc::new(ConnEntry {
                    secret,
                    running: Mutex::new(None),
                }));
                return Self { pid, secret };
            }
        }
    }

    pub fn pid(&self) -> i32 {
        self.pid
    }

    pub fn secret_key(&self) -> SecretKey {
        SecretKey::I32(self.secret)
    }
}

impl Drop for ConnKey {
    fn drop(&mut self) {
        registry()
            .lock()
            .expect("backend key registry poisoned")
            .remove(&self.pid);
    }
}

/// Equality without a data-dependent early exit.
fn secret_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn secret_bytes(key: &SecretKey) -> Vec<u8> {
    match key {
        SecretKey::I32(v) => v.to_be_bytes().to_vec(),
        SecretKey::Bytes(b) => b.to_vec(),
    }
}

/// Handle a CancelRequest: cancel the statement running on the connection
/// that owns `(pid, secret)`. Returns whether a statement was signalled;
/// callers ignore the answer (the protocol sends no reply either way).
pub fn cancel(pid: i32, secret: &SecretKey) -> bool {
    let entry = registry()
        .lock()
        .expect("backend key registry poisoned")
        .get(&pid)
        .cloned();
    let Some(entry) = entry else {
        return false;
    };
    if !secret_eq(&entry.secret.to_be_bytes(), &secret_bytes(secret)) {
        return false;
    }
    let running = entry
        .running
        .lock()
        .expect("running statement lock poisoned")
        .clone();
    match running {
        Some(ctl) => {
            ctl.cancel();
            true
        }
        None => false,
    }
}

/// Parse a PostgreSQL `statement_timeout` value into milliseconds: a bare
/// number is ms; units `us`, `ms`, `s`, `min`, `h`, `d` are accepted with
/// optional whitespace; fractional values round down to whole ms (PostgreSQL
/// rounds, the difference is below a millisecond). Quotes around the value
/// are stripped. `None` = not a valid duration.
pub fn parse_timeout_ms(raw: &str) -> Option<u64> {
    let v = raw.trim().trim_matches('\'').trim_matches('"').trim();
    if v.is_empty() {
        return None;
    }
    let split = v
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(v.len());
    let (num, unit) = v.split_at(split);
    let num: f64 = num.parse().ok()?;
    if !num.is_finite() || num < 0.0 {
        return None;
    }
    let factor = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "ms" => 1.0,
        "us" => 0.001,
        "s" => 1_000.0,
        "min" => 60_000.0,
        "h" => 3_600_000.0,
        "d" => 86_400_000.0,
        _ => return None,
    };
    let ms = num * factor;
    // PostgreSQL caps the setting at INT_MAX milliseconds.
    if ms > f64::from(i32::MAX) {
        return None;
    }
    Some(ms as u64)
}

/// The server-wide default from `ICEGRES_STATEMENT_TIMEOUT_MS`, in ms
/// (0 = no limit). An unparsable value is refused at boot by the caller.
pub fn env_default_ms() -> Result<u64, String> {
    match std::env::var(STATEMENT_TIMEOUT_ENV) {
        Ok(v) if !v.trim().is_empty() => parse_timeout_ms(&v)
            .ok_or_else(|| format!("{STATEMENT_TIMEOUT_ENV}={v:?} is not a valid duration")),
        _ => Ok(0),
    }
}

/// The session's explicit setting, if it made one.
pub fn session_ms(metadata: &HashMap<String, String>) -> Option<u64> {
    metadata
        .get(SESSION_TIMEOUT_KEY)
        .and_then(|v| v.parse().ok())
}

/// The transaction's `SET LOCAL` setting, if one is in effect.
pub fn local_ms(metadata: &HashMap<String, String>) -> Option<u64> {
    metadata.get(LOCAL_TIMEOUT_KEY).and_then(|v| v.parse().ok())
}

/// The setting in effect, in ms: the transaction's `SET LOCAL`, else the
/// session's `SET`, else the server default; 0 = none.
pub fn current_ms(metadata: &HashMap<String, String>, default_ms: u64) -> u64 {
    local_ms(metadata)
        .or_else(|| session_ms(metadata))
        .unwrap_or(default_ms)
}

/// The deadline for the next statement (see [`current_ms`]); 0 = none.
pub fn effective(metadata: &HashMap<String, String>, default_ms: u64) -> Option<Duration> {
    match current_ms(metadata, default_ms) {
        0 => None,
        ms => Some(Duration::from_millis(ms)),
    }
}

/// The transaction ended: a `SET LOCAL statement_timeout` no longer applies.
/// The wire handlers call it whenever the connection is idle again.
pub fn clear_local(metadata: &mut HashMap<String, String>) {
    metadata.remove(LOCAL_TIMEOUT_KEY);
}

/// `RESET statement_timeout` and `RESET ALL`, which the SQL parser does not
/// know, as statements it does: `SET statement_timeout TO DEFAULT` (so the
/// reply's tag is `SET`) and `DISCARD ALL`. Only a query that is exactly one
/// such statement is rewritten; inside a multi-statement string `RESET` stays
/// a syntax error.
pub fn rewrite_reset(sql: &str) -> Option<&'static str> {
    let body = sql.trim().trim_end_matches(';').trim_end();
    if body.contains(';') {
        return None;
    }
    let mut words = body.split_whitespace();
    let (Some(verb), Some(what), None) = (words.next(), words.next(), words.next()) else {
        return None;
    };
    if !verb.eq_ignore_ascii_case("reset") {
        return None;
    }
    if what.eq_ignore_ascii_case("statement_timeout") {
        Some("SET statement_timeout TO DEFAULT")
    } else if what.eq_ignore_ascii_case("all") {
        Some("DISCARD ALL")
    } else {
        None
    }
}

/// Registers a statement as the connection's running one; clears it on
/// drop so a late CancelRequest never hits the NEXT statement.
struct Running {
    entry: Option<Arc<ConnEntry>>,
}

impl Running {
    /// pid 0 = a connection without a backend key: nothing to register.
    fn attach(pid: i32, ctl: &Arc<StatementCtl>) -> Self {
        if pid == 0 {
            return Self { entry: None };
        }
        let entry = registry()
            .lock()
            .expect("backend key registry poisoned")
            .get(&pid)
            .cloned();
        if let Some(e) = &entry {
            *e.running.lock().expect("running statement lock poisoned") = Some(ctl.clone());
        }
        Self { entry }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(e) = &self.entry {
            *e.running.lock().expect("running statement lock poisoned") = None;
        }
    }
}

/// Run one wire message's statement future under its deadline and the
/// connection's cancel signal. `pid` is the connection's backend pid (0 = no
/// key: deadline only). `Err` = interrupted outside a commit; the future has
/// been dropped. While a commit is in flight the future keeps running; the
/// interruption lands as soon as the commit scope ends, or not at all if the
/// commit applied. [`begin_statement`] (called inside the future) restarts
/// the deadline; a cancel stays pending until the message ends, as in
/// PostgreSQL.
pub async fn run<F, T>(pid: i32, timeout: Option<Duration>, fut: F) -> Result<T, Interrupt>
where
    F: Future<Output = T>,
{
    let ctl = Arc::new(StatementCtl::default());
    ctl.timeout_ms.store(timeout_ms(timeout), Ordering::SeqCst);
    let _running = Running::attach(pid, &ctl);
    let fut = CURRENT.scope(ctl.clone(), fut);
    tokio::pin!(fut);
    let cancelled = ctl.cancelled();
    tokio::pin!(cancelled);
    let deadline = tokio::time::sleep(Duration::ZERO);
    tokio::pin!(deadline);
    // Generation the deadline was armed for; MAX forces the first arming.
    let mut armed_for = u64::MAX;
    let mut armed = false;
    let mut cancel_seen = false;
    let mut interrupt: Option<Interrupt> = None;
    std::future::poll_fn(|cx| {
        if let Poll::Ready(out) = fut.as_mut().poll(cx) {
            return Poll::Ready(Ok(out));
        }
        // The statement future only advances inside the poll above, so the
        // state read below cannot change before this poll returns.
        let generation = ctl.generation.load(Ordering::SeqCst);
        if generation != armed_for {
            armed_for = generation;
            // A new statement: an earlier one's expired deadline (it
            // overran inside a commit) does not carry over.
            if interrupt == Some(Interrupt::Timeout) {
                interrupt = None;
            }
            match ctl.timeout_ms.load(Ordering::SeqCst) {
                0 => armed = false,
                ms => {
                    deadline
                        .as_mut()
                        .reset(tokio::time::Instant::now() + Duration::from_millis(ms));
                    armed = true;
                }
            }
        }
        if !cancel_seen && cancelled.as_mut().poll(cx).is_ready() {
            cancel_seen = true;
            interrupt = Some(Interrupt::UserRequest);
        }
        if armed && interrupt.is_none() && deadline.as_mut().poll(cx).is_ready() {
            armed = false;
            interrupt = Some(Interrupt::Timeout);
        }
        match interrupt {
            Some(why) if !ctl.committing.load(Ordering::SeqCst) => Poll::Ready(Err(why)),
            _ => Poll::Pending,
        }
    })
    .await
}

/// PostgreSQL's display form of a millisecond setting: the largest unit that
/// divides it exactly (`200ms`, `5s`, `2min`), `0` for no limit.
pub fn format_ms(ms: u64) -> String {
    if ms == 0 {
        return "0".to_owned();
    }
    for (unit, size) in [
        ("d", 86_400_000),
        ("h", 3_600_000),
        ("min", 60_000),
        ("s", 1_000),
    ] {
        if ms.is_multiple_of(size) {
            return format!("{}{unit}", ms / size);
        }
    }
    format!("{ms}ms")
}

/// `SET [SESSION | LOCAL] statement_timeout`, `SHOW statement_timeout`, and
/// the statement_timeout part of `DISCARD ALL` / `RESET ALL`.
///
/// Registered ahead of upstream's `SetShowHook`, whose own handling only
/// bounded planning and knew no `us`/`h`/`d` units. A session `SET` lands in
/// [`SESSION_TIMEOUT_KEY`] (and ends any `SET LOCAL`); `SET … TO DEFAULT`
/// returns to the server default. Like the other session settings here it is
/// not transactional: a rolled-back `SET` stays. `SET LOCAL` lands in
/// [`LOCAL_TIMEOUT_KEY`] until the transaction ends, as in PostgreSQL;
/// outside a transaction block it only lasts for the rest of its
/// simple-query string. `DISCARD ALL` (and `RESET ALL`, rewritten to it)
/// clears both, then fails with 0A000: icegres cannot reset the other
/// settings, prepared statements and portals, and does not pretend to.
#[derive(Debug)]
pub struct StatementTimeoutHook {
    default_ms: u64,
}

impl StatementTimeoutHook {
    pub fn new(default_ms: u64) -> Self {
        Self { default_ms }
    }

    fn respond(
        &self,
        statement: &Statement,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        match timeout_statement(statement)? {
            TimeoutStmt::Set { local, raw } => {
                Some(apply_set(client, local, &raw, self.default_ms))
            }
            TimeoutStmt::Show => {
                let ms = current_ms(client.metadata(), self.default_ms);
                Some(show_response(&format_ms(ms)).map(Response::Query))
            }
            TimeoutStmt::Discard => {
                let md = client.metadata_mut();
                md.remove(SESSION_TIMEOUT_KEY);
                md.remove(LOCAL_TIMEOUT_KEY);
                Some(Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".to_owned(),
                    "0A000".to_owned(),
                    "DISCARD ALL / RESET ALL is not supported: statement_timeout was reset, \
                     other settings, prepared statements and portals are kept"
                        .to_owned(),
                )))))
            }
        }
    }
}

enum TimeoutStmt {
    /// The raw SET value, `DEFAULT` included; `local` = `SET LOCAL`.
    Set {
        local: bool,
        raw: String,
    },
    Show,
    /// `DISCARD ALL` (and `RESET ALL`).
    Discard,
}

fn timeout_statement(statement: &Statement) -> Option<TimeoutStmt> {
    match statement {
        Statement::Set(Set::SingleAssignment {
            scope: scope @ (None | Some(ContextModifier::Session | ContextModifier::Local)),
            hivevar: false,
            variable,
            values,
        }) if variable
            .to_string()
            .eq_ignore_ascii_case("statement_timeout") =>
        {
            let raw = match values.as_slice() {
                [Expr::Value(v)] => match v.clone().into_string() {
                    Some(s) => s,
                    None => v.to_string(),
                },
                [other] => other.to_string(),
                _ => String::new(),
            };
            Some(TimeoutStmt::Set {
                local: matches!(scope, Some(ContextModifier::Local)),
                raw,
            })
        }
        Statement::ShowVariable { variable }
            if variable.len() == 1
                && variable[0].value.eq_ignore_ascii_case("statement_timeout") =>
        {
            Some(TimeoutStmt::Show)
        }
        Statement::Discard {
            object_type: DiscardObject::ALL,
        } => Some(TimeoutStmt::Discard),
        _ => None,
    }
}

fn apply_set(
    client: &mut (dyn ClientInfo + Send + Sync),
    local: bool,
    raw: &str,
    default_ms: u64,
) -> PgWireResult<Response> {
    let ms = if raw.trim().eq_ignore_ascii_case("default") {
        None
    } else {
        let Some(ms) = parse_timeout_ms(raw) else {
            return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_owned(),
                "22023".to_owned(),
                format!("invalid value for parameter \"statement_timeout\": \"{raw}\""),
            ))));
        };
        Some(ms)
    };
    let md = client.metadata_mut();
    if local {
        // `SET LOCAL … TO DEFAULT` = the value the session would have had
        // without any SET: the server default.
        md.insert(
            LOCAL_TIMEOUT_KEY.to_owned(),
            ms.unwrap_or(default_ms).to_string(),
        );
    } else {
        // A session SET also replaces a SET LOCAL of the open transaction.
        md.remove(LOCAL_TIMEOUT_KEY);
        match ms {
            Some(ms) => {
                md.insert(SESSION_TIMEOUT_KEY.to_owned(), ms.to_string());
            }
            None => {
                md.remove(SESSION_TIMEOUT_KEY);
            }
        }
    }
    Ok(Response::Execution(Tag::new("SET")))
}

fn show_response(value: &str) -> PgWireResult<QueryResponse> {
    let fields = Arc::new(vec![FieldInfo::new(
        "statement_timeout".to_owned(),
        None,
        None,
        Type::VARCHAR,
        FieldFormat::Text,
    )]);
    let mut encoder = DataRowEncoder::new(fields.clone());
    encoder.encode_field(&Some(value))?;
    let row = encoder.take_row();
    Ok(QueryResponse::new(
        fields,
        futures::stream::once(async move { Ok(row) }),
    ))
}

/// The plan the extended protocol's Parse step needs: SET has no result
/// columns, SHOW one text column (the shapes upstream uses).
fn parse_plan(stmt: &TimeoutStmt) -> PgWireResult<LogicalPlan> {
    let fields = match stmt {
        TimeoutStmt::Set { .. } | TimeoutStmt::Discard => Vec::<Field>::new(),
        TimeoutStmt::Show => vec![Field::new("statement_timeout", DataType::Utf8, false)],
    };
    let schema = Schema::new(fields)
        .to_dfschema()
        .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
    Ok(LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: true,
        schema: Arc::new(schema),
    }))
}

#[async_trait]
impl QueryHook for StatementTimeoutHook {
    async fn handle_simple_query(
        &self,
        statement: &Statement,
        _session_context: &SessionContext,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        self.respond(statement, client)
    }

    async fn handle_extended_parse_query(
        &self,
        statement: &Statement,
        _session_context: &SessionContext,
        _client: &(dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<LogicalPlan>> {
        Some(parse_plan(&timeout_statement(statement)?))
    }

    async fn handle_extended_query(
        &self,
        statement: &Statement,
        _logical_plan: &LogicalPlan,
        _params: &ParamValues,
        _session_context: &SessionContext,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        self.respond(statement, client)
    }
}

/// Restarts the deadline at each statement of a simple-query string (see
/// [`begin_statement`]). Registered FIRST in the hook chain, and never
/// answers, so it sees every statement. A `COMMIT` / `ROLLBACK` still runs
/// under the transaction's `SET LOCAL` deadline, which ends with it.
/// The extended protocol needs nothing here: each Execute is its own
/// [`run`].
#[derive(Debug)]
pub struct StatementBoundaryHook {
    default_ms: u64,
}

impl StatementBoundaryHook {
    pub fn new(default_ms: u64) -> Self {
        Self { default_ms }
    }
}

#[async_trait]
impl QueryHook for StatementBoundaryHook {
    async fn handle_simple_query(
        &self,
        statement: &Statement,
        _session_context: &SessionContext,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        begin_statement(effective(client.metadata(), self.default_ms));
        if matches!(
            statement,
            Statement::Commit { .. }
                | Statement::Rollback {
                    savepoint: None,
                    ..
                }
        ) {
            clear_local(client.metadata_mut());
        }
        None
    }

    async fn handle_extended_parse_query(
        &self,
        _statement: &Statement,
        _session_context: &SessionContext,
        _client: &(dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<LogicalPlan>> {
        None
    }

    async fn handle_extended_query(
        &self,
        _statement: &Statement,
        _logical_plan: &LogicalPlan,
        _params: &ParamValues,
        _session_context: &SessionContext,
        _client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        None
    }
}

/// Introspection for the wire tests (stmtctl_wire_tests.rs).
#[cfg(test)]
pub mod tests_support {
    use super::*;

    /// Held by every test that sets [`STATEMENT_TIMEOUT_ENV`]: tests share
    /// the process environment.
    pub static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// `(pid, secret)` of every connection currently running a statement.
    pub fn running_keys() -> Vec<(i32, i32)> {
        registry()
            .lock()
            .expect("backend key registry poisoned")
            .iter()
            .filter(|(_, e)| {
                e.running
                    .lock()
                    .expect("running statement lock poisoned")
                    .is_some()
            })
            .map(|(pid, e)| (*pid, e.secret))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_postgres_units() {
        assert_eq!(parse_timeout_ms("200"), Some(200));
        assert_eq!(parse_timeout_ms("'200'"), Some(200));
        assert_eq!(parse_timeout_ms("0"), Some(0));
        assert_eq!(parse_timeout_ms("5s"), Some(5_000));
        assert_eq!(parse_timeout_ms("'5 s'"), Some(5_000));
        assert_eq!(parse_timeout_ms("250ms"), Some(250));
        assert_eq!(parse_timeout_ms("1.5s"), Some(1_500));
        assert_eq!(parse_timeout_ms("2min"), Some(120_000));
        assert_eq!(parse_timeout_ms("1h"), Some(3_600_000));
        assert_eq!(parse_timeout_ms("1d"), Some(86_400_000));
        assert_eq!(parse_timeout_ms("1500us"), Some(1));
        assert_eq!(parse_timeout_ms("5 MS"), Some(5));
        assert_eq!(parse_timeout_ms("abc"), None);
        assert_eq!(parse_timeout_ms("5 parsecs"), None);
        assert_eq!(parse_timeout_ms("-1"), None);
        assert_eq!(parse_timeout_ms("30d"), None, "above INT_MAX ms");
        assert_eq!(parse_timeout_ms(""), None);
    }

    #[test]
    fn session_setting_overrides_the_default_including_zero() {
        let mut md = HashMap::new();
        assert_eq!(effective(&md, 0), None);
        assert_eq!(effective(&md, 300), Some(Duration::from_millis(300)));
        md.insert(SESSION_TIMEOUT_KEY.to_owned(), "0".to_owned());
        assert_eq!(effective(&md, 300), None, "explicit 0 disables the default");
        md.insert(SESSION_TIMEOUT_KEY.to_owned(), "50".to_owned());
        assert_eq!(effective(&md, 300), Some(Duration::from_millis(50)));
    }

    #[test]
    fn set_local_overrides_the_session_until_cleared() {
        let mut md = HashMap::new();
        md.insert(SESSION_TIMEOUT_KEY.to_owned(), "50".to_owned());
        md.insert(LOCAL_TIMEOUT_KEY.to_owned(), "0".to_owned());
        assert_eq!(effective(&md, 300), None, "SET LOCAL 0 wins");
        md.insert(LOCAL_TIMEOUT_KEY.to_owned(), "70".to_owned());
        assert_eq!(current_ms(&md, 300), 70);
        clear_local(&mut md);
        assert_eq!(current_ms(&md, 300), 50);
    }

    #[test]
    fn rewrites_only_a_lone_reset() {
        assert_eq!(
            rewrite_reset("RESET statement_timeout"),
            Some("SET statement_timeout TO DEFAULT")
        );
        assert_eq!(
            rewrite_reset("  reset STATEMENT_TIMEOUT ;"),
            Some("SET statement_timeout TO DEFAULT")
        );
        assert_eq!(rewrite_reset("RESET ALL;"), Some("DISCARD ALL"));
        assert_eq!(rewrite_reset("RESET search_path"), None);
        assert_eq!(rewrite_reset("RESET statement_timeout; SELECT 1"), None);
        assert_eq!(rewrite_reset("SELECT 'RESET ALL'"), None);
        assert_eq!(rewrite_reset("RESET"), None);
    }

    #[test]
    fn keys_are_unique_positive_and_deregistered_on_drop() {
        let a = ConnKey::register();
        let b = ConnKey::register();
        assert!(a.pid() > 0 && b.pid() > 0);
        assert_ne!(a.pid(), b.pid());
        let pid = a.pid();
        drop(a);
        assert!(!registry().lock().expect("registry").contains_key(&pid));
    }

    #[test]
    fn secret_comparison() {
        assert!(secret_eq(&[1, 2, 3, 4], &[1, 2, 3, 4]));
        assert!(!secret_eq(&[1, 2, 3, 4], &[1, 2, 3, 5]));
        assert!(!secret_eq(&[1, 2, 3, 4], &[1, 2, 3, 4, 0]));
    }

    #[tokio::test]
    async fn deadline_drops_the_statement_and_reports_timeout() {
        let dropped = Arc::new(AtomicBool::new(false));
        struct OnDrop(Arc<AtomicBool>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let guard = OnDrop(dropped.clone());
        let started = std::time::Instant::now();
        let res = run(0, Some(Duration::from_millis(50)), async move {
            let _g = guard;
            std::future::pending::<()>().await
        })
        .await;
        assert_eq!(res, Err(Interrupt::Timeout));
        assert!(dropped.load(Ordering::SeqCst), "statement future dropped");
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn cancel_needs_the_matching_secret_and_a_running_statement() {
        let key = ConnKey::register();
        let pid = key.pid();
        let SecretKey::I32(secret) = key.secret_key() else {
            panic!("i32 secret expected");
        };
        // Idle connection: nothing to cancel.
        assert!(!cancel(pid, &SecretKey::I32(secret)));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            run(pid, None, async move {
                let _ = started_tx.send(());
                std::future::pending::<()>().await
            })
            .await
        });
        started_rx.await.expect("statement started");
        assert!(
            !cancel(pid, &SecretKey::I32(secret.wrapping_add(1))),
            "wrong secret"
        );
        assert!(!cancel(
            pid.wrapping_add(1) & i32::MAX,
            &SecretKey::I32(secret)
        ));
        assert!(!task.is_finished());
        assert!(cancel(
            pid,
            &SecretKey::Bytes(secret.to_be_bytes().to_vec().into())
        ));
        let res = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("cancel takes effect")
            .expect("task");
        assert_eq!(res, Err(Interrupt::UserRequest));
        // The statement is detached again: a late cancel finds nothing.
        assert!(!cancel(pid, &SecretKey::I32(secret)));
    }

    #[test]
    fn shows_the_setting_in_postgres_units() {
        assert_eq!(format_ms(0), "0");
        assert_eq!(format_ms(200), "200ms");
        assert_eq!(format_ms(1_500), "1500ms");
        assert_eq!(format_ms(5_000), "5s");
        assert_eq!(format_ms(120_000), "2min");
        assert_eq!(format_ms(3_600_000), "1h");
        assert_eq!(format_ms(86_400_000), "1d");
    }

    fn parse(sql: &str) -> Statement {
        use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};
        Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .unwrap()
            .remove(0)
    }

    #[test]
    fn recognizes_only_statement_timeout() {
        let set = |sql: &str| match timeout_statement(&parse(sql)) {
            Some(TimeoutStmt::Set { local: false, raw }) => Some(raw),
            _ => None,
        };
        let set_local = |sql: &str| match timeout_statement(&parse(sql)) {
            Some(TimeoutStmt::Set { local: true, raw }) => Some(raw),
            _ => None,
        };
        assert_eq!(set("SET statement_timeout = 200").as_deref(), Some("200"));
        assert_eq!(set("SET statement_timeout TO '5s'").as_deref(), Some("5s"));
        assert_eq!(
            set("SET SESSION statement_timeout = 1000").as_deref(),
            Some("1000")
        );
        assert_eq!(
            set("SET statement_timeout TO DEFAULT")
                .map(|v| v.to_ascii_lowercase())
                .as_deref(),
            Some("default")
        );
        assert_eq!(set("SET STATEMENT_TIMEOUT = 1").as_deref(), Some("1"));
        assert!(set("SET search_path = public").is_none());
        assert!(set("SET LOCAL statement_timeout = 1").is_none());
        assert_eq!(
            set_local("SET LOCAL statement_timeout = 1").as_deref(),
            Some("1")
        );
        assert!(set_local("SET statement_timeout = 1").is_none());
        assert!(matches!(
            timeout_statement(&parse("DISCARD ALL")),
            Some(TimeoutStmt::Discard)
        ));
        assert!(timeout_statement(&parse("DISCARD PLANS")).is_none());
        assert!(matches!(
            timeout_statement(&parse("SHOW statement_timeout")),
            Some(TimeoutStmt::Show)
        ));
        assert!(timeout_statement(&parse("SHOW search_path")).is_none());
        assert!(timeout_statement(&parse("SELECT 1")).is_none());
    }

    #[test]
    fn env_default_is_validated() {
        let _env = tests_support::ENV_LOCK.blocking_lock();
        std::env::set_var(STATEMENT_TIMEOUT_ENV, "1.5s");
        assert_eq!(env_default_ms(), Ok(1_500));
        std::env::set_var(STATEMENT_TIMEOUT_ENV, "fast");
        assert!(env_default_ms().is_err());
        std::env::remove_var(STATEMENT_TIMEOUT_ENV);
        assert_eq!(env_default_ms(), Ok(0));
    }

    #[tokio::test]
    async fn past_the_commit_point_the_statement_finishes() {
        let res = run(0, Some(Duration::from_millis(20)), async {
            enter_commit();
            tokio::time::sleep(Duration::from_millis(150)).await;
            "committed"
        })
        .await;
        assert_eq!(res, Ok("committed"));
        // Outside a statement the mark is a harmless no-op.
        enter_commit();
        drop(commit_scope());
        begin_statement(Some(Duration::from_millis(1)));
    }

    /// `run`, failing the test instead of hanging when the statement is
    /// never interrupted.
    async fn bounded<F: Future>(fut: F) -> Result<F::Output, Interrupt> {
        tokio::time::timeout(
            Duration::from_secs(5),
            run(0, Some(Duration::from_millis(20)), fut),
        )
        .await
        .expect("the statement was never interrupted")
    }

    #[tokio::test]
    async fn a_commit_scope_that_ends_unapplied_is_interruptible_again() {
        let started = std::time::Instant::now();
        let res = bounded(async {
            {
                let _commit = commit_scope();
                // The deadline expires inside the commit: no interruption.
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            // e.g. a retry after a 409: interrupted right away.
            std::future::pending::<()>().await
        })
        .await;
        assert_eq!(res, Err(Interrupt::Timeout));
        assert!(started.elapsed() < Duration::from_secs(2));
        // `keep` keeps the mark to the end of the statement.
        let res = run(0, Some(Duration::from_millis(20)), async {
            commit_scope().keep();
            tokio::time::sleep(Duration::from_millis(60)).await;
            "applied"
        })
        .await;
        assert_eq!(res, Ok("applied"));
        // An inner scope (a commit inside a buffer flush) restores the outer
        // mark; the outer one, once dropped, ends it.
        let (inner_done_tx, inner_done_rx) = tokio::sync::oneshot::channel::<()>();
        let res = bounded(async move {
            let outer = commit_scope();
            commit_scope().keep();
            drop(commit_scope());
            tokio::time::sleep(Duration::from_millis(60)).await;
            let _ = inner_done_tx.send(());
            drop(outer);
            std::future::pending::<()>().await
        })
        .await;
        assert_eq!(res, Err(Interrupt::Timeout));
        assert!(
            inner_done_rx.await.is_ok(),
            "not interrupted inside the outer scope"
        );
    }

    #[tokio::test]
    async fn begin_statement_restarts_the_deadline_and_clears_the_mark() {
        // Two statements of 60ms each under a 100ms deadline: each fits.
        let res = run(0, Some(Duration::from_millis(100)), async {
            tokio::time::sleep(Duration::from_millis(60)).await;
            begin_statement(Some(Duration::from_millis(100)));
            tokio::time::sleep(Duration::from_millis(60)).await;
            "both"
        })
        .await;
        assert_eq!(res, Ok("both"));
        // A statement left marked by a committed write: the next one is
        // bounded again, with the deadline it read.
        let started = std::time::Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(5),
            run(0, None, async {
                enter_commit();
                begin_statement(Some(Duration::from_millis(30)));
                std::future::pending::<()>().await
            }),
        )
        .await
        .expect("the statement was never interrupted");
        assert_eq!(res, Err(Interrupt::Timeout));
        assert!(started.elapsed() < Duration::from_secs(2));
        // ... and a deadline that expired inside the earlier commit does not
        // fail the next statement on the spot.
        let res = run(0, Some(Duration::from_millis(20)), async {
            enter_commit();
            tokio::time::sleep(Duration::from_millis(60)).await;
            begin_statement(Some(Duration::from_millis(500)));
            tokio::time::sleep(Duration::from_millis(30)).await;
            "next"
        })
        .await;
        assert_eq!(res, Ok("next"));
    }
}
