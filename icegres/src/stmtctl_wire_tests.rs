//! Statement deadline and CancelRequest, end to end over the pgwire
//! listener (real sockets, a tokio-postgres client, the handler factory the
//! server uses) against Iceberg tables in an in-memory catalog.
//!
//! Every slow statement below is slow in EXECUTION (a large aggregation),
//! not in planning, so a planning-only timeout cannot pass these tests.
//!
//! [`Server::start`] serves the timeout hooks alone; [`Server::start_full`]
//! the server's whole hook chain, with a write buffer or without, and an
//! engine that commits through a scripted REST endpoint
//! (`overwrite::test_commit_server`).

use super::*;

use std::collections::HashMap;

use datafusion_postgres::hooks::set_show::SetShowHook;
use iceberg::memory::MemoryCatalogBuilder;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
};
use tokio_postgres::error::SqlState;

use crate::overwrite::test_commit_server::{self, Script};
use tokio_postgres::{Client, NoTls};

/// Runs for minutes without a deadline: ~1M groups over 2e9 generated rows.
const SLOW_SELECT: &str = "SELECT value % 1000003 AS k, count(*) AS c \
                           FROM generate_series(1, 2000000000) GROUP BY value % 1000003";

/// A catalog whose table commits (`update_table`) wait `commit_delay_ms`
/// before reaching the real catalog: the window in which a statement is
/// past its commit point. Table loads wait `load_delay_ms` (a slow retry).
/// While `conflicts` > 0, a commit answers a retryable conflict after its
/// delay instead (one per unit) and makes later loads take 5 s.
#[derive(Debug)]
struct SlowCommits {
    inner: Arc<dyn Catalog>,
    commit_delay_ms: AtomicU64,
    load_delay_ms: AtomicU64,
    conflicts: AtomicU64,
    /// Every `update_table` call, conflicted or not.
    commits: AtomicU64,
}

#[async_trait]
impl Catalog for SlowCommits {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }
    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }
    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }
    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        let delay = self.load_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        self.inner.load_table(table).await
    }
    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }
    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }
    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }
    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.commits.fetch_add(1, Ordering::SeqCst);
        let delay = self.commit_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        let conflict = self
            .conflicts
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        if conflict {
            self.load_delay_ms.store(5_000, Ordering::SeqCst);
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::CatalogCommitConflicts,
                "injected commit conflict",
            )
            .with_retryable(true));
        }
        self.inner.update_table(commit).await
    }
}

/// A running pgwire listener over one in-memory catalog.
struct Server {
    port: u16,
    ctx: Arc<SessionContext>,
    slow: Arc<SlowCommits>,
    /// The catalog under every wrapper (what the REST endpoint publishes to).
    memory: Arc<dyn Catalog>,
    /// [`Server::start_full`] only.
    script: Arc<Script>,
    buffer: Option<Arc<crate::buffer::WriteBuffer>>,
}

/// Which hooks the server runs.
enum Chain {
    /// The timeout hooks alone.
    Timeout,
    /// The server's whole chain, write buffer or not.
    Full { buffered: bool },
}

impl Server {
    /// `namespace` gets one table `t (k bigint, c bigint)`. `default_ms` is
    /// the server-wide statement deadline (`None` = read it from the
    /// environment, as the server does at boot).
    async fn start(namespace: &str, default_ms: Option<u64>) -> Self {
        Self::start_chain(namespace, default_ms, Chain::Timeout).await
    }

    /// The server's whole hook chain over the same catalog stack; writes
    /// commit through a scripted REST endpoint. A 409 from it also makes
    /// every later table load take 5 s (a slow retry).
    async fn start_full(namespace: &str, default_ms: Option<u64>, buffered: bool) -> Self {
        Self::start_chain(namespace, default_ms, Chain::Full { buffered }).await
    }

    async fn start_chain(namespace: &str, default_ms: Option<u64>, chain: Chain) -> Self {
        let memory: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "test",
                    HashMap::from([("warehouse".to_string(), "memory://warehouse".to_string())]),
                )
                .await
                .unwrap(),
        );
        let slow = Arc::new(SlowCommits {
            inner: memory.clone(),
            commit_delay_ms: AtomicU64::new(0),
            load_delay_ms: AtomicU64::new(0),
            conflicts: AtomicU64::new(0),
            commits: AtomicU64::new(0),
        });
        // The server's catalog stack: every write is a commit point.
        let catalog: Arc<dyn Catalog> =
            Arc::new(crate::stmtctl::CommitMarkingCatalog(slow.clone()));
        let ns = NamespaceIdent::new(namespace.to_string());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let fields = ["k", "c"]
            .iter()
            .enumerate()
            .map(|(i, name)| {
                Arc::new(NestedField::optional(
                    i as i32 + 1,
                    *name,
                    Type::Primitive(PrimitiveType::Long),
                ))
            })
            .collect::<Vec<_>>();
        catalog
            .create_table(
                &ns,
                TableCreation::builder()
                    .name("t".to_string())
                    .schema(Schema::builder().with_fields(fields).build().unwrap())
                    .build(),
            )
            .await
            .unwrap();
        let hook_default = match default_ms {
            Some(ms) => ms,
            None => crate::stmtctl::env_default_ms().unwrap(),
        };
        let script = Arc::new(Script {
            on_conflict: Some(Box::new({
                let slow = slow.clone();
                move || slow.load_delay_ms.store(5_000, Ordering::SeqCst)
            })),
            ..Script::default()
        });
        let url = test_commit_server::start(memory.clone(), script.clone()).await;
        let engine = Arc::new(crate::overwrite::OverwriteEngine::for_tests_at(
            catalog.clone(),
            url,
        ));
        let buffer = match chain {
            Chain::Full { buffered: true } => Some(Arc::new(
                // No background flusher: only fences flush.
                crate::buffer::WriteBuffer::new(catalog.clone(), engine.clone(), 3_600_000, None)
                    .unwrap(),
            )),
            _ => None,
        };
        let ctx = Arc::new(
            crate::context::build_session_context_with(
                catalog.clone(),
                Some(4),
                buffer.clone(),
                None,
                0,
            )
            .await
            .unwrap(),
        );
        let txns = Arc::new(TxnRegistry::new());
        let hooks: Vec<Arc<dyn QueryHook>> = match chain {
            Chain::Timeout => vec![
                Arc::new(crate::stmtctl::StatementTimeoutHook::new(hook_default)),
                Arc::new(SetShowHook),
                Arc::new(crate::compat::InsertTagHook),
            ],
            Chain::Full { .. } => crate::query_hooks(
                engine,
                txns.clone(),
                catalog.clone(),
                buffer.clone(),
                false,
                false,
                None,
                false,
                hook_default,
            ),
        };
        let mut service = crate::traced::TracedService::new(
            Arc::new(DfSessionService::new_with_hooks(ctx.clone(), hooks)),
            catalog,
        );
        if let Some(ms) = default_ms {
            service = service.with_statement_timeout_ms(ms);
        }
        if matches!(chain, Chain::Full { .. }) {
            // As the server does (ops.rs): TxnHook's registry.
            service = service.with_txn_registry(txns);
        }
        let factory = Arc::new(IcegresHandlerFactory {
            service: Arc::new(service),
            auth: None,
            throttle: Arc::new(AuthThrottle::default()),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let factory = factory.clone();
                tokio::spawn(async move {
                    let _ = process_socket(socket, None, factory).await;
                });
            }
        });
        Self {
            port,
            ctx,
            slow,
            memory,
            script,
            buffer,
        }
    }

    /// The table's current snapshot, read past every wrapper.
    async fn snapshot_id(&self, namespace: &str) -> Option<i64> {
        self.memory
            .load_table(&TableIdent::from_strs([namespace, "t"]).unwrap())
            .await
            .unwrap()
            .metadata()
            .current_snapshot_id()
    }

    async fn connect(&self) -> Client {
        let (client, conn) = tokio_postgres::connect(
            &format!("host=127.0.0.1 port={} user=test dbname=test", self.port),
            NoTls,
        )
        .await
        .unwrap();
        tokio::spawn(conn);
        client
    }

    fn reserved(&self) -> usize {
        self.ctx.runtime_env().memory_pool.reserved()
    }

    /// The pool drains as the dropped plan's tasks unwind; give it a moment.
    async fn assert_pool_drains(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.reserved() > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            self.reserved(),
            0,
            "the interrupted plan released its memory"
        );
    }

    async fn wait_until_reserving(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.reserved() == 0 {
            assert!(Instant::now() < deadline, "the slow query never started");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

fn assert_canceled(err: &tokio_postgres::Error, message: &str) {
    let db = err
        .as_db_error()
        .unwrap_or_else(|| panic!("expected a server error, got {err:?}"));
    assert_eq!(db.code(), &SqlState::QUERY_CANCELED, "{db:?}");
    assert_eq!(db.message(), message);
}

/// `SHOW statement_timeout` over the simple protocol.
async fn shown_timeout(client: &Client) -> String {
    client
        .simple_query("SHOW statement_timeout")
        .await
        .unwrap()
        .into_iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_owned),
            _ => None,
        })
        .expect("one row")
}

/// Run a `COPY … TO STDOUT` to its end.
async fn copy_out_all(client: &Client, sql: &str) -> Result<(), tokio_postgres::Error> {
    let stream = client.copy_out(sql).await?;
    futures::pin_mut!(stream);
    while let Some(chunk) = stream.next().await {
        chunk?;
    }
    Ok(())
}

fn assert_sqlstate(err: &tokio_postgres::Error, code: &SqlState) {
    let db = err
        .as_db_error()
        .unwrap_or_else(|| panic!("expected a server error, got {err:?}"));
    assert_eq!(db.code(), code, "{db:?}");
}

const BY_TIMEOUT: &str = "canceling statement due to statement timeout";
const BY_USER: &str = "canceling statement due to user request";

async fn count(client: &Client, ns: &str) -> i64 {
    client
        .query_one(&format!("SELECT count(*) FROM {ns}.t"), &[])
        .await
        .unwrap()
        .get(0)
}

/// `SET statement_timeout` bounds execution on both protocols, the error is
/// 57014, the memory comes back, and the session stays usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_timeout_interrupts_a_slow_execution() {
    let server = Server::start("stmt_timeout_session", Some(0)).await;
    let client = server.connect().await;
    client
        .simple_query("SET statement_timeout = 200")
        .await
        .unwrap();
    assert_eq!(shown_timeout(&client).await, "200ms");

    // Simple protocol.
    let started = Instant::now();
    let err = tokio::time::timeout(Duration::from_secs(10), client.simple_query(SLOW_SELECT))
        .await
        .expect("the deadline must end the statement")
        .unwrap_err();
    let took = started.elapsed();
    assert_canceled(&err, BY_TIMEOUT);
    assert!(took < Duration::from_millis(1_000), "took {took:?}");
    server.assert_pool_drains().await;

    // Extended protocol (Parse/Bind/Execute), PostgreSQL units.
    client
        .simple_query("SET statement_timeout = '0.2s'")
        .await
        .unwrap();
    let started = Instant::now();
    let err = tokio::time::timeout(Duration::from_secs(10), client.query(SLOW_SELECT, &[]))
        .await
        .expect("the deadline must end the statement")
        .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    assert!(started.elapsed() < Duration::from_millis(1_000));
    server.assert_pool_drains().await;

    // Still usable; a fast statement is not affected.
    let one: i64 = client
        .query_one("SELECT 1::bigint", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(one, 1);
    // 0 = no limit again; DEFAULT = the server default (also 0 here).
    client
        .simple_query("SET statement_timeout = 0")
        .await
        .unwrap();
    client
        .simple_query("SET statement_timeout TO DEFAULT")
        .await
        .unwrap();
    let err = client
        .simple_query("SET statement_timeout = 'soon'")
        .await
        .unwrap_err();
    assert_eq!(
        err.as_db_error().unwrap().code(),
        &SqlState::INVALID_PARAMETER_VALUE
    );
}

/// The environment variable sets the default every session starts with;
/// a session can still lift it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn env_var_sets_the_default_deadline() {
    let env = crate::stmtctl::tests_support::ENV_LOCK.lock().await;
    std::env::set_var(crate::stmtctl::STATEMENT_TIMEOUT_ENV, "250ms");
    // Read at construction, as the server reads it at boot.
    let server = Server::start("stmt_timeout_env", None).await;
    std::env::remove_var(crate::stmtctl::STATEMENT_TIMEOUT_ENV);
    drop(env);
    let client = server.connect().await;
    assert_eq!(shown_timeout(&client).await, "250ms");
    let started = Instant::now();
    let err = tokio::time::timeout(Duration::from_secs(10), client.query(SLOW_SELECT, &[]))
        .await
        .expect("the default deadline must end the statement")
        .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    assert!(started.elapsed() < Duration::from_millis(1_000));
    server.assert_pool_drains().await;
    // An explicit session setting overrides the default.
    client
        .simple_query("SET statement_timeout = 0")
        .await
        .unwrap();
    assert_eq!(shown_timeout(&client).await, "0");
}

/// A CancelRequest with the session's key cancels its running statement;
/// one with a wrong secret changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_request_cancels_only_with_the_right_secret() {
    let server = Server::start("stmt_cancel", Some(0)).await;
    let client = Arc::new(server.connect().await);
    let token = client.cancel_token();
    let running = {
        let client = client.clone();
        tokio::spawn(async move { client.query(SLOW_SELECT, &[]).await })
    };
    server.wait_until_reserving().await;

    // Right pid, wrong secret, as raw CancelRequests (tokio-postgres cannot
    // forge one). The driver hides its key, and other tests run statements
    // in this process too, so every connection running a statement gets
    // one — ours among them. Nothing may be cancelled.
    let running_keys = crate::stmtctl::tests_support::running_keys();
    assert!(
        !running_keys.is_empty(),
        "our statement is registered as running"
    );
    for (pid, secret) in running_keys {
        let mut wrong = 16u32.to_be_bytes().to_vec();
        wrong.extend_from_slice(&80_877_102u32.to_be_bytes());
        wrong.extend_from_slice(&pid.to_be_bytes());
        wrong.extend_from_slice(&secret.wrapping_add(1).to_be_bytes());
        let mut raw = tokio::net::TcpStream::connect(("127.0.0.1", server.port))
            .await
            .unwrap();
        raw.write_all(&wrong).await.unwrap();
        let mut sink = Vec::new();
        let _ = raw.read_to_end(&mut sink).await;
        assert!(sink.is_empty(), "a cancel request gets no reply");
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!running.is_finished(), "a wrong secret must not cancel");

    // The real key, through the driver's own cancel path.
    token.cancel_query(NoTls).await.unwrap();
    let err = tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .expect("the cancel must end the statement")
        .unwrap()
        .unwrap_err();
    assert_canceled(&err, BY_USER);
    server.assert_pool_drains().await;
    let one: i64 = client
        .query_one("SELECT 1::bigint", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(one, 1, "the session survives a cancel");
}

/// A write interrupted before its commit leaves nothing behind and the
/// table stays writable; a write whose commit is in flight when the
/// deadline or a cancel arrives finishes and reports success.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_are_interrupted_only_before_their_commit() {
    let ns = "stmt_write";
    let server = Server::start(ns, Some(0)).await;
    let client = Arc::new(server.connect().await);

    // Before the commit: the INSERT's SELECT is the slow part.
    client
        .simple_query("SET statement_timeout = 200")
        .await
        .unwrap();
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        client.simple_query(&format!("INSERT INTO {ns}.t {SLOW_SELECT}")),
    )
    .await
    .expect("the deadline must end the INSERT")
    .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    server.assert_pool_drains().await;
    client
        .simple_query("SET statement_timeout = 0")
        .await
        .unwrap();
    assert_eq!(count(&client, ns).await, 0, "nothing was committed");
    client
        .simple_query(&format!("INSERT INTO {ns}.t VALUES (1, 1)"))
        .await
        .unwrap();
    assert_eq!(count(&client, ns).await, 1, "the table stays writable");

    // During the commit, deadline: the commit takes 800 ms, the deadline is
    // 200 ms. The INSERT reports success and its row is there.
    server.slow.commit_delay_ms.store(800, Ordering::SeqCst);
    client
        .simple_query("SET statement_timeout = 200")
        .await
        .unwrap();
    let rows = client
        .execute(&format!("INSERT INTO {ns}.t VALUES (2, 2)"), &[])
        .await
        .expect("a commit in flight is not abandoned");
    assert_eq!(rows, 1);
    client
        .simple_query("SET statement_timeout = 0")
        .await
        .unwrap();

    // During the commit, cancel: same outcome.
    let token = client.cancel_token();
    let insert = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .execute(&format!("INSERT INTO {ns}.t VALUES (3, 3)"), &[])
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(400)).await;
    token.cancel_query(NoTls).await.unwrap();
    let rows = tokio::time::timeout(Duration::from_secs(10), insert)
        .await
        .unwrap()
        .unwrap()
        .expect("a cancel during the commit lets it finish");
    assert_eq!(rows, 1);
    server.slow.commit_delay_ms.store(0, Ordering::SeqCst);
    assert_eq!(count(&client, ns).await, 3);
    let sum: i64 = client
        .query_one(&format!("SELECT sum(k) FROM {ns}.t"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(sum, 6, "exactly rows 1, 2 and 3, each once");
}

/// A fence flush (here before a COPY) is a commit point only while it
/// flushes: the statement that fenced keeps its deadline, and the flushed
/// rows stay committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fence_flush_does_not_shield_the_statement_that_fenced() {
    let ns = "stmt_fence";
    let server = Server::start_full(ns, Some(0), true).await;
    let client = server.connect().await;
    client
        .simple_query(&format!("INSERT INTO {ns}.t VALUES (1, 1), (2, 2)"))
        .await
        .unwrap();
    let buffer = server.buffer.clone().unwrap();
    assert!(buffer.has_pending(), "the INSERT was acked from the buffer");
    assert_eq!(server.snapshot_id(ns).await, None);

    client
        .simple_query("SET statement_timeout = 300")
        .await
        .unwrap();
    let started = Instant::now();
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        copy_out_all(&client, &format!("COPY ({SLOW_SELECT}) TO STDOUT")),
    )
    .await
    .expect("the deadline must end the COPY after its fence flush")
    .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    let took = started.elapsed();
    assert!(took < Duration::from_secs(3), "took {took:?}");
    server.assert_pool_drains().await;

    assert!(!buffer.has_pending(), "the fence flushed the buffer");
    assert!(
        server.snapshot_id(ns).await.is_some(),
        "the flushed rows are committed"
    );
    let client = server.connect().await;
    assert_eq!(count(&client, ns).await, 2);
}

/// A commit answered 409 was not applied: the statement is interruptible
/// again, so its retry (here a 5 s table reload) stays under the deadline,
/// and nothing is committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conflicted_commit_does_not_shield_its_retry() {
    let ns = "stmt_conflict";
    let server = Server::start_full(ns, Some(0), true).await;
    let client = server.connect().await;
    client
        .simple_query(&format!("INSERT INTO {ns}.t VALUES (1, 1), (2, 2)"))
        .await
        .unwrap();
    server.buffer.as_ref().unwrap().flush_now().await.unwrap();
    let before = server.snapshot_id(ns).await;
    assert!(before.is_some());
    let requests = server.script.requests.load(Ordering::SeqCst);

    // The deadline expires while the commit is in flight (the 409 takes
    // 500 ms); the retry's reload would take 5 s.
    server.script.conflicts.store(1, Ordering::SeqCst);
    server.script.conflict_delay_ms.store(500, Ordering::SeqCst);
    client
        .simple_query("SET statement_timeout = 300")
        .await
        .unwrap();
    let started = Instant::now();
    let err = tokio::time::timeout(
        Duration::from_secs(20),
        client.simple_query(&format!("DELETE FROM {ns}.t WHERE k = 1")),
    )
    .await
    .expect("the DELETE must end")
    .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    let took = started.elapsed();
    assert!(took < Duration::from_secs(3), "took {took:?}");
    assert_eq!(
        server.script.requests.load(Ordering::SeqCst),
        requests + 1,
        "the 409 was the only commit sent"
    );
    assert_eq!(server.snapshot_id(ns).await, before, "nothing committed");

    server.slow.load_delay_ms.store(0, Ordering::SeqCst);
    client
        .simple_query("SET statement_timeout = 0")
        .await
        .unwrap();
    assert_eq!(count(&client, ns).await, 2);
}

/// Each statement of a simple-query string gets its own deadline and starts
/// unmarked: an INSERT that committed does not shield the SELECT after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_insert_does_not_shield_the_rest_of_its_string() {
    let ns = "stmt_string";
    let server = Server::start_full(ns, Some(0), false).await;
    let client = server.connect().await;
    client
        .simple_query("SET statement_timeout = 300")
        .await
        .unwrap();
    let started = Instant::now();
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        client.simple_query(&format!("INSERT INTO {ns}.t VALUES (3, 3); {SLOW_SELECT}")),
    )
    .await
    .expect("the deadline must end the SELECT")
    .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    let took = started.elapsed();
    assert!(took < Duration::from_secs(3), "took {took:?}");
    server.assert_pool_drains().await;
    client
        .simple_query("SET statement_timeout = 0")
        .await
        .unwrap();
    assert_eq!(count(&client, ns).await, 1, "the INSERT committed");
}

/// A `SET statement_timeout` applies to the rest of its own string.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_set_applies_to_the_rest_of_its_string() {
    let server = Server::start_full("stmt_string_set", Some(0), false).await;
    let client = server.connect().await;
    let started = Instant::now();
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        client.simple_query(&format!("SET statement_timeout = 200; {SLOW_SELECT}")),
    )
    .await
    .expect("the SET must bound the SELECT after it")
    .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    assert!(started.elapsed() < Duration::from_secs(3));
    server.assert_pool_drains().await;
    assert_eq!(shown_timeout(&client).await, "200ms");
}

/// `SET LOCAL statement_timeout` lasts until the transaction ends, on both
/// protocols; outside a transaction block, until the end of its string.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_local_lasts_until_the_transaction_ends() {
    let server = Server::start_full("stmt_local", Some(0), false).await;
    let mut client = server.connect().await;
    client
        .simple_query("SET statement_timeout = '5s'")
        .await
        .unwrap();

    // Rolled back after an interrupted statement.
    client.simple_query("BEGIN").await.unwrap();
    client
        .simple_query("SET LOCAL statement_timeout = 200")
        .await
        .unwrap();
    assert_eq!(shown_timeout(&client).await, "200ms");
    let started = Instant::now();
    let err = tokio::time::timeout(Duration::from_secs(10), client.simple_query(SLOW_SELECT))
        .await
        .expect("SET LOCAL must bound the SELECT")
        .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    assert!(started.elapsed() < Duration::from_secs(3));
    server.assert_pool_drains().await;
    client.simple_query("ROLLBACK").await.unwrap();
    assert_eq!(shown_timeout(&client).await, "5s");

    // Committed; DEFAULT = the server default (0 here).
    client.simple_query("BEGIN").await.unwrap();
    client
        .simple_query("SET LOCAL statement_timeout TO DEFAULT")
        .await
        .unwrap();
    assert_eq!(shown_timeout(&client).await, "0");
    client.simple_query("COMMIT").await.unwrap();
    assert_eq!(shown_timeout(&client).await, "5s");

    // In one string: up to the COMMIT that ends it.
    let shown = client
        .simple_query("BEGIN; SET LOCAL statement_timeout = 100; COMMIT; SHOW statement_timeout")
        .await
        .unwrap()
        .into_iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_owned),
            _ => None,
        });
    assert_eq!(shown.as_deref(), Some("5s"));

    // Outside a transaction block: the rest of its string, then gone.
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        client.simple_query(&format!("SET LOCAL statement_timeout = 200; {SLOW_SELECT}")),
    )
    .await
    .expect("SET LOCAL must bound the rest of its string")
    .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    server.assert_pool_drains().await;
    assert_eq!(shown_timeout(&client).await, "5s");
    client
        .simple_query("SET LOCAL statement_timeout = 200")
        .await
        .unwrap();
    assert_eq!(shown_timeout(&client).await, "5s");

    // Extended protocol inside a driver transaction.
    let txn = client.transaction().await.unwrap();
    txn.execute("SET LOCAL statement_timeout = 300", &[])
        .await
        .unwrap();
    let shown = txn
        .simple_query("SHOW statement_timeout")
        .await
        .unwrap()
        .into_iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_owned),
            _ => None,
        });
    assert_eq!(shown.as_deref(), Some("300ms"));
    txn.commit().await.unwrap();
    assert_eq!(shown_timeout(&client).await, "5s");

    // A session SET inside the transaction replaces the SET LOCAL.
    client.simple_query("BEGIN").await.unwrap();
    client
        .simple_query("SET LOCAL statement_timeout = 100")
        .await
        .unwrap();
    client
        .simple_query("SET statement_timeout = '2s'")
        .await
        .unwrap();
    assert_eq!(shown_timeout(&client).await, "2s");
    client.simple_query("COMMIT").await.unwrap();
    assert_eq!(shown_timeout(&client).await, "2s");
}

/// `RESET statement_timeout` returns to the server default on both
/// protocols; `RESET ALL` and `DISCARD ALL` reset it too, then report that
/// they cannot reset the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_and_discard_return_to_the_server_default() {
    let server = Server::start_full("stmt_reset", Some(1_500), false).await;
    let client = server.connect().await;
    let set = || async {
        client
            .simple_query("SET statement_timeout = 200")
            .await
            .unwrap();
        assert_eq!(shown_timeout(&client).await, "200ms");
    };

    set().await;
    client
        .simple_query("RESET statement_timeout")
        .await
        .unwrap();
    assert_eq!(shown_timeout(&client).await, "1500ms");

    set().await;
    client
        .execute("reset STATEMENT_TIMEOUT;", &[])
        .await
        .unwrap();
    assert_eq!(shown_timeout(&client).await, "1500ms");

    set().await;
    let err = client.simple_query("RESET ALL").await.unwrap_err();
    assert_sqlstate(&err, &SqlState::FEATURE_NOT_SUPPORTED);
    assert_eq!(shown_timeout(&client).await, "1500ms");

    set().await;
    let err = client.simple_query("DISCARD ALL").await.unwrap_err();
    assert_sqlstate(&err, &SqlState::FEATURE_NOT_SUPPORTED);
    assert_eq!(shown_timeout(&client).await, "1500ms");

    set().await;
    let err = client.execute("DISCARD ALL", &[]).await.unwrap_err();
    assert_sqlstate(&err, &SqlState::FEATURE_NOT_SUPPORTED);
    assert_eq!(shown_timeout(&client).await, "1500ms");

    // Any other RESET is still unknown to the parser.
    assert!(client.simple_query("RESET search_path").await.is_err());
}

/// After a statement failed inside a transaction block: every later
/// statement, on either protocol, answers 25P02 and writes nothing, until
/// ROLLBACK; then the session autocommits again. `k` is the row the test
/// tries to write.
async fn assert_failed_until_rollback(client: &Client, other: &Client, ns: &str, k: i64) {
    let before = count(other, ns).await;
    let insert = format!("INSERT INTO {ns}.t VALUES ({k}, {k})");
    for sql in ["SET statement_timeout = 0", insert.as_str()] {
        let err = client.simple_query(sql).await.unwrap_err();
        assert_sqlstate(&err, &SqlState::IN_FAILED_SQL_TRANSACTION);
    }
    let err = client.execute(insert.as_str(), &[]).await.unwrap_err();
    assert_sqlstate(&err, &SqlState::IN_FAILED_SQL_TRANSACTION);
    assert_eq!(count(other, ns).await, before, "nothing was acknowledged");
    client.simple_query("ROLLBACK").await.unwrap();
    client.simple_query(&insert).await.unwrap();
    assert_eq!(
        count(other, ns).await,
        before + 1,
        "after ROLLBACK the session autocommits again"
    );
}

/// A statement interrupted in the same simple-query string as the `BEGIN`
/// that opened its transaction fails that transaction. pgwire records the
/// string's BEGIN only once every reply is sent, so the connection used to
/// look idle while the transaction stayed open, and every later
/// "autocommit" write joined it: acknowledged, never committed. Both
/// interruptions (deadline, CancelRequest), then the extended protocol.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupt_in_the_string_that_began_a_transaction_fails_it() {
    let ns = "stmt_begin_string";
    let server = Server::start_full(ns, Some(0), false).await;
    let other = server.connect().await;

    // By the deadline.
    let client = server.connect().await;
    client
        .simple_query("SET statement_timeout = 300")
        .await
        .unwrap();
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        client.simple_query(&format!("BEGIN; {SLOW_SELECT}")),
    )
    .await
    .expect("the deadline must end the SELECT")
    .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    server.assert_pool_drains().await;
    assert_failed_until_rollback(&client, &other, ns, 1).await;

    // By a CancelRequest.
    let client = Arc::new(server.connect().await);
    let token = client.cancel_token();
    let running = {
        let client = client.clone();
        tokio::spawn(async move { client.simple_query(&format!("BEGIN; {SLOW_SELECT}")).await })
    };
    server.wait_until_reserving().await;
    token.cancel_query(NoTls).await.unwrap();
    let err = tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .expect("the cancel must end the SELECT")
        .unwrap()
        .unwrap_err();
    assert_canceled(&err, BY_USER);
    server.assert_pool_drains().await;
    assert_failed_until_rollback(&client, &other, ns, 2).await;

    // Extended protocol: the driver's BEGIN, then an interrupted Execute.
    let mut client = server.connect().await;
    let txn = client.transaction().await.unwrap();
    txn.execute("SET LOCAL statement_timeout = 300", &[])
        .await
        .unwrap();
    // A SELECT is refused there (0A000), so the interrupted statement is a
    // slow INSERT … SELECT.
    let slow_insert = format!("INSERT INTO {ns}.t {SLOW_SELECT}");
    let err = tokio::time::timeout(Duration::from_secs(10), txn.execute(&slow_insert, &[]))
        .await
        .expect("the deadline must end the INSERT")
        .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    server.assert_pool_drains().await;
    let err = txn
        .execute(&format!("INSERT INTO {ns}.t VALUES (3, 3)"), &[])
        .await
        .unwrap_err();
    assert_sqlstate(&err, &SqlState::IN_FAILED_SQL_TRANSACTION);
    txn.rollback().await.unwrap();
    assert_eq!(count(&other, ns).await, 2, "rows 1 and 2 only");
}

/// The stock INSERT commits through `CommitMarkingCatalog::update_table`. A
/// conflict there was not applied, so the commit mark ends with it and the
/// statement is interruptible during iceberg's backoff, reload and retry;
/// any other answer keeps the mark (the earlier commit window is honored).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conflicted_catalog_commit_does_not_shield_its_retry() {
    let ns = "stmt_catalog_conflict";
    let server = Server::start(ns, Some(0)).await;
    let client = server.connect().await;

    // The conflict comes back after 500 ms, past the 300 ms deadline; the
    // retry's reload would then take 5 s.
    server.slow.commit_delay_ms.store(500, Ordering::SeqCst);
    server.slow.conflicts.store(1, Ordering::SeqCst);
    client
        .simple_query("SET statement_timeout = 300")
        .await
        .unwrap();
    let started = Instant::now();
    let err = tokio::time::timeout(
        Duration::from_secs(20),
        client.simple_query(&format!("INSERT INTO {ns}.t VALUES (1, 1)")),
    )
    .await
    .expect("the INSERT must end")
    .unwrap_err();
    assert_canceled(&err, BY_TIMEOUT);
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(450),
        "the commit in flight was not abandoned: {took:?}"
    );
    assert!(took < Duration::from_secs(3), "took {took:?}");
    assert_eq!(
        server.slow.commits.load(Ordering::SeqCst),
        1,
        "the conflicted commit was the only one sent"
    );
    assert_eq!(server.snapshot_id(ns).await, None, "nothing committed");

    server.slow.commit_delay_ms.store(0, Ordering::SeqCst);
    server.slow.load_delay_ms.store(0, Ordering::SeqCst);
    client
        .simple_query("SET statement_timeout = 0")
        .await
        .unwrap();
    client
        .simple_query(&format!("INSERT INTO {ns}.t VALUES (2, 2)"))
        .await
        .unwrap();
    assert_eq!(count(&client, ns).await, 1);
}
