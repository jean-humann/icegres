//! Statement deadline and CancelRequest, end to end over the pgwire
//! listener (real sockets, a tokio-postgres client, the handler factory the
//! server uses) against Iceberg tables in an in-memory catalog.
//!
//! Every slow statement below is slow in EXECUTION (a large aggregation),
//! not in planning, so a planning-only timeout cannot pass these tests.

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
use tokio_postgres::{Client, NoTls};

/// Runs for minutes without a deadline: ~1M groups over 2e9 generated rows.
const SLOW_SELECT: &str = "SELECT value % 1000003 AS k, count(*) AS c \
                           FROM generate_series(1, 2000000000) GROUP BY value % 1000003";

/// A catalog whose table commits (`update_table`) wait `commit_delay_ms`
/// before reaching the real catalog: the window in which a statement is
/// past its commit point.
#[derive(Debug)]
struct SlowCommits {
    inner: Arc<dyn Catalog>,
    commit_delay_ms: AtomicU64,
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
        let delay = self.commit_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        self.inner.update_table(commit).await
    }
}

/// A running pgwire listener over one in-memory catalog.
struct Server {
    port: u16,
    ctx: Arc<SessionContext>,
    slow: Arc<SlowCommits>,
}

impl Server {
    /// `namespace` gets one table `t (k bigint, c bigint)`. `default_ms` is
    /// the server-wide statement deadline (`None` = read it from the
    /// environment, as the server does at boot).
    async fn start(namespace: &str, default_ms: Option<u64>) -> Self {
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
            inner: memory,
            commit_delay_ms: AtomicU64::new(0),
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
        let ctx = Arc::new(
            crate::context::build_session_context_with(catalog.clone(), Some(4), None, None, 0)
                .await
                .unwrap(),
        );
        let hook_default = match default_ms {
            Some(ms) => ms,
            None => crate::stmtctl::env_default_ms().unwrap(),
        };
        let hooks: Vec<Arc<dyn QueryHook>> = vec![
            Arc::new(crate::stmtctl::StatementTimeoutHook::new(hook_default)),
            Arc::new(SetShowHook),
            Arc::new(crate::compat::InsertTagHook),
        ];
        let mut service = crate::traced::TracedService::new(
            Arc::new(DfSessionService::new_with_hooks(ctx.clone(), hooks)),
            catalog,
        );
        if let Some(ms) = default_ms {
            service = service.with_statement_timeout_ms(ms);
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
        Self { port, ctx, slow }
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
