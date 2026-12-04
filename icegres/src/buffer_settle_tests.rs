//! A buffered flush whose commit outcome came back unknown (no tail) is
//! settled from the table's history, so the table never stays blocked
//! until a restart, and its rows land exactly once.
//!
//! The fixture is a real [`WriteBuffer`] over an in-memory catalog. Commits
//! go to a scripted HTTP endpoint that applies (or not) each request to that
//! catalog and then loses the response; a catalog wrapper fails a chosen
//! number of table loads, so the commit client's own lost-response check
//! cannot see the snapshot.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{Array, Int64Array, RecordBatch};
use async_trait::async_trait;
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::memory::MemoryCatalogBuilder;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableCreation, TableIdent, TableUpdate,
};
use iceberg_catalog_rest::CommitTableRequest;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::WriteBuffer;
use crate::overwrite::{prepare_commit, CommitUnknown, OverwriteEngine, TableOp};

/// Delegates to the in-memory catalog; `load_table` fails while
/// `fail_loads` is above zero (one failure per call).
#[derive(Debug)]
struct FaultCatalog {
    inner: Arc<dyn Catalog>,
    fail_loads: AtomicUsize,
}

#[async_trait]
impl Catalog for FaultCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        name: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.create_namespace(name, properties).await
    }
    async fn get_namespace(&self, name: &NamespaceIdent) -> iceberg::Result<iceberg::Namespace> {
        self.inner.get_namespace(name).await
    }
    async fn namespace_exists(&self, name: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(name).await
    }
    async fn update_namespace(
        &self,
        name: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(name, properties).await
    }
    async fn drop_namespace(&self, name: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(name).await
    }
    async fn list_tables(&self, name: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(name).await
    }
    async fn create_table(
        &self,
        name: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(name, creation).await
    }
    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        let failing = self
            .fail_loads
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok();
        if failing {
            return Err(iceberg::Error::new(
                ErrorKind::Unexpected,
                "injected catalog outage",
            ));
        }
        self.inner.load_table(ident).await
    }
    async fn drop_table(&self, ident: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(ident).await
    }
    async fn table_exists(&self, ident: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(ident).await
    }
    async fn rename_table(&self, from: &TableIdent, to: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(from, to).await
    }
    async fn register_table(&self, ident: &TableIdent, location: String) -> iceberg::Result<Table> {
        self.inner.register_table(ident, location).await
    }
    async fn update_table(&self, commit: iceberg::TableCommit) -> iceberg::Result<Table> {
        self.inner.update_table(commit).await
    }
}

/// What the scripted catalog endpoint does with one commit POST.
enum Step {
    /// Apply the commit, fail the next `fail_loads` table loads, then lose
    /// the response: the catalog accepted it, the client cannot tell.
    ApplyThenLose { fail_loads: usize },
    /// Apply nothing and lose the response (the request died in transit).
    Lose,
    /// Apply ANOTHER writer's commit instead, then lose the response: the
    /// branch moves past the parent the posted commit asserts.
    ApplyForeignThenLose(Box<CommitTableRequest>),
    /// Apply the commit and answer 200 (409 when a requirement fails).
    Apply,
}

/// Apply a commit request to the in-memory catalog the way a REST catalog
/// would: requirements first, then the updates. False on a failed
/// requirement (a 409).
async fn apply(catalog: &Arc<dyn Catalog>, request: &CommitTableRequest) -> bool {
    let table = catalog
        .load_table(request.identifier.as_ref().unwrap())
        .await
        .unwrap();
    if request
        .requirements
        .iter()
        .any(|r| r.check(Some(table.metadata())).is_err())
    {
        return false;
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
    true
}

async fn read_request(socket: &mut tokio::net::TcpStream) -> CommitTableRequest {
    let mut bytes = Vec::new();
    let (offset, length) = loop {
        let mut buf = [0u8; 4096];
        let n = socket.read(&mut buf).await.unwrap();
        assert!(n > 0, "connection closed before the request ended");
        bytes.extend_from_slice(&buf[..n]);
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
        let mut buf = [0u8; 4096];
        let n = socket.read(&mut buf).await.unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&buf[..n]);
    }
    serde_json::from_slice(&bytes[offset..offset + length]).unwrap()
}

/// Serve `script` (one step per commit POST) and record the snapshot id
/// of every posted commit.
async fn catalog_endpoint(
    inner: Arc<dyn Catalog>,
    faults: Arc<FaultCatalog>,
    script: Vec<Step>,
    posted: Posted,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for step in script {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            posted.lock().unwrap().push(request.clone());
            match step {
                Step::ApplyThenLose { fail_loads } => {
                    assert!(apply(&inner, &request).await);
                    faults.fail_loads.store(fail_loads, Ordering::Release);
                }
                Step::Lose => {}
                Step::ApplyForeignThenLose(foreign) => {
                    assert!(apply(&inner, &foreign).await);
                }
                Step::Apply => {
                    let status = if apply(&inner, &request).await {
                        "200 OK"
                    } else {
                        "409 Conflict"
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            }
            // Dropping the socket without a response loses it.
        }
    });
    (url, server)
}

/// Every commit request the endpoint received, in order.
type Posted = Arc<Mutex<Vec<CommitTableRequest>>>;

fn posted_ids(posted: &Posted) -> Vec<i64> {
    posted.lock().unwrap().iter().map(snapshot_id_of).collect()
}

fn snapshot_id_of(request: &CommitTableRequest) -> i64 {
    request
        .updates
        .iter()
        .find_map(|u| match u {
            iceberg::TableUpdate::AddSnapshot { snapshot } => Some(snapshot.snapshot_id()),
            _ => None,
        })
        .expect("a flush commit adds a snapshot")
}

struct Fixture {
    inner: Arc<dyn Catalog>,
    faults: Arc<FaultCatalog>,
    ident: TableIdent,
    arrow_schema: arrow::datatypes::SchemaRef,
}

impl Fixture {
    async fn new() -> Self {
        let inner: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "test",
                    HashMap::from([("warehouse".to_string(), "memory://warehouse".to_string())]),
                )
                .await
                .unwrap(),
        );
        let namespace = NamespaceIdent::new("demo".to_string());
        inner
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .with_fields(vec![id_field()])
            .build()
            .unwrap();
        let table = inner
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("t".to_string())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();
        let arrow_schema =
            Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        Self {
            faults: Arc::new(FaultCatalog {
                inner: inner.clone(),
                fail_loads: AtomicUsize::new(0),
            }),
            inner,
            ident: table.identifier().clone(),
            arrow_schema,
        }
    }

    fn batch(&self, ids: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            self.arrow_schema.clone(),
            vec![Arc::new(Int64Array::from(ids.to_vec()))],
        )
        .unwrap()
    }

    fn buffer(&self, url: String) -> WriteBuffer {
        let catalog: Arc<dyn Catalog> = self.faults.clone();
        let engine = Arc::new(OverwriteEngine::for_tests_posting_to(catalog.clone(), url));
        WriteBuffer::new(catalog, engine, 600_000, None).unwrap()
    }

    fn buffer_rows(&self, buffer: &WriteBuffer, ids: &[i64]) {
        buffer
            .state
            .append(
                &self.ident,
                Some(self.arrow_schema.clone()),
                &[self.batch(ids)],
                None,
                None,
            )
            .unwrap();
    }

    /// Every id the table serves, sorted, and its snapshot count.
    async fn committed(&self) -> (Vec<i64>, usize) {
        let table = self.inner.load_table(&self.ident).await.unwrap();
        let snapshots = table.metadata().snapshots().len();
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
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        (ids, snapshots)
    }

    fn uncertain(&self, buffer: &WriteBuffer) -> bool {
        buffer.uncertain.lock().unwrap().contains_key(&self.ident)
    }

    /// A metadata-only commit that makes `schema` current (another client's
    /// ALTER TABLE: no data, so the branch head does not move). An equal
    /// schema already in the table gets its old id back.
    fn set_schema(&self, schema: Schema) -> CommitTableRequest {
        CommitTableRequest {
            identifier: Some(self.ident.clone()),
            requirements: Vec::new(),
            updates: vec![
                TableUpdate::AddSchema { schema },
                TableUpdate::SetCurrentSchema { schema_id: -1 },
            ],
        }
    }

    /// The `id` column again, now declared as the table's identifier field:
    /// a new schema id whose rows have the same Arrow shape, so buffered
    /// rows still fit it.
    fn keyed_schema() -> Schema {
        Schema::builder()
            .with_fields(vec![id_field()])
            .with_identifier_field_ids(vec![1])
            .build()
            .unwrap()
    }

    /// A metadata-only commit that makes schema `schema_id` current again.
    fn revert_schema(&self, schema_id: i32) -> CommitTableRequest {
        CommitTableRequest {
            identifier: Some(self.ident.clone()),
            requirements: Vec::new(),
            updates: vec![TableUpdate::SetCurrentSchema { schema_id }],
        }
    }

    async fn current_schema_id(&self) -> i32 {
        self.inner
            .load_table(&self.ident)
            .await
            .unwrap()
            .metadata()
            .current_schema_id()
    }

    /// Whether a scan of the table's current metadata would still add the
    /// buffer's retained rows on top of it (it must not once they landed).
    async fn overlays(&self, buffer: &WriteBuffer) -> bool {
        let table = self.inner.load_table(&self.ident).await.unwrap();
        buffer
            .overlay(&self.ident, table.metadata())
            .unwrap()
            .is_some_and(|overlay| overlay.batches.iter().any(|b| b.num_rows() > 0))
    }
}

fn id_field() -> Arc<NestedField> {
    Arc::new(NestedField::required(
        1,
        "id",
        Type::Primitive(PrimitiveType::Long),
    ))
}

// The catalog accepted the commit, the response was lost, and the client's
// immediate check could not load the table. The flush reads the history
// on its next try, finds its snapshot, and stops there: one POST, rows once.
#[tokio::test]
async fn ambiguous_flush_that_landed_is_settled_without_a_second_post() {
    let fx = Fixture::new().await;
    let posted: Posted = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = catalog_endpoint(
        fx.inner.clone(),
        fx.faults.clone(),
        vec![Step::ApplyThenLose { fail_loads: 1 }],
        posted.clone(),
    )
    .await;
    let buffer = fx.buffer(url);
    fx.buffer_rows(&buffer, &[1, 2, 3]);
    buffer.flush_now().await.unwrap();
    server.await.unwrap();
    assert!(!fx.uncertain(&buffer), "the table is unblocked");
    assert!(!buffer.has_pending());
    assert_eq!(posted.lock().unwrap().len(), 1, "never posted twice");
    assert_eq!(fx.committed().await, (vec![1, 2, 3], 1));
}

// The catalog stays unreadable for every settle attempt of the flush: the
// generation stays quarantined (fences fail with 40003, nothing is posted
// again). A later tick of the same process settles it once the catalog
// answers: no restart needed, rows once.
#[tokio::test]
async fn ambiguous_flush_is_settled_by_a_later_tick_without_a_restart() {
    let fx = Fixture::new().await;
    let posted: Posted = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = catalog_endpoint(
        fx.inner.clone(),
        fx.faults.clone(),
        vec![Step::ApplyThenLose {
            fail_loads: 1 + super::SETTLE_ATTEMPTS as usize,
        }],
        posted.clone(),
    )
    .await;
    let buffer = fx.buffer(url);
    fx.buffer_rows(&buffer, &[1, 2, 3]);
    let err = buffer.flush_now().await.unwrap_err();
    assert!(err.downcast_ref::<CommitUnknown>().is_some(), "{err:#}");
    assert!(fx.uncertain(&buffer), "quarantined while unknown");
    assert!(buffer.has_pending());
    server.await.unwrap();
    buffer.flush_now().await.unwrap();
    assert!(!fx.uncertain(&buffer), "the next tick unblocks the table");
    assert!(!buffer.has_pending());
    assert_eq!(posted.lock().unwrap().len(), 1, "never posted twice");
    assert_eq!(fx.committed().await, (vec![1, 2, 3], 1));
}

// The commit never applied and another writer moved the branch past its
// parent: the old request can never pass its assert-ref-snapshot-id, so
// the flush re-commits the rows on the new head. Both writes land once.
#[tokio::test]
async fn ambiguous_flush_that_did_not_land_is_recommitted_once() {
    let fx = Fixture::new().await;
    let table = fx.inner.load_table(&fx.ident).await.unwrap();
    let foreign = prepare_commit(
        &table,
        &[TableOp::Append(vec![fx.batch(&[100])])],
        None,
        "main",
        None,
    )
    .await
    .unwrap()
    .expect("a non-empty append prepares a commit");
    let posted: Posted = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = catalog_endpoint(
        fx.inner.clone(),
        fx.faults.clone(),
        vec![
            Step::ApplyForeignThenLose(Box::new(foreign.request().clone())),
            Step::Apply,
        ],
        posted.clone(),
    )
    .await;
    let buffer = fx.buffer(url);
    fx.buffer_rows(&buffer, &[1, 2, 3]);
    buffer.flush_now().await.unwrap();
    server.await.unwrap();
    assert!(!fx.uncertain(&buffer));
    assert!(!buffer.has_pending());
    let posted = posted_ids(&posted);
    assert_eq!(posted.len(), 2);
    assert_ne!(posted[0], posted[1], "a fresh commit on the new head");
    assert_eq!(fx.committed().await, (vec![1, 2, 3, 100], 2));
}

// The request died in transit and the branch still points at its parent:
// the flush re-posts the IDENTICAL request (same snapshot, same asserted
// parent), so a delayed original and the re-post can never both apply.
#[tokio::test]
async fn ambiguous_flush_still_at_its_parent_reposts_the_same_commit() {
    let fx = Fixture::new().await;
    let posted: Posted = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = catalog_endpoint(
        fx.inner.clone(),
        fx.faults.clone(),
        vec![Step::Lose, Step::Apply],
        posted.clone(),
    )
    .await;
    let buffer = fx.buffer(url);
    fx.buffer_rows(&buffer, &[1, 2, 3]);
    buffer.flush_now().await.unwrap();
    server.await.unwrap();
    assert!(!fx.uncertain(&buffer));
    assert!(!buffer.has_pending());
    let posted = posted_ids(&posted);
    assert_eq!(posted.len(), 2);
    assert_eq!(posted[0], posted[1], "the identical commit was re-posted");
    assert_eq!(fx.committed().await, (vec![1, 2, 3], 1));
}

// The POST was lost before it applied, and another client changed the
// table's schema without committing data: the branch still points at the
// commit's parent, but the commit's schema requirement fails. The flush
// rebases the same rows onto the new schema as a second request asserting
// the SAME parent, and that copy lands. The delayed original can then never
// apply, even after the old schema id becomes current again.
#[tokio::test]
async fn ambiguous_flush_after_a_schema_change_lands_rebased_once() {
    let fx = Fixture::new().await;
    let posted: Posted = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = catalog_endpoint(
        fx.inner.clone(),
        fx.faults.clone(),
        vec![
            Step::ApplyForeignThenLose(Box::new(fx.set_schema(Fixture::keyed_schema()))),
            Step::Apply,
        ],
        posted.clone(),
    )
    .await;
    let buffer = fx.buffer(url);
    fx.buffer_rows(&buffer, &[1, 2, 3]);
    buffer.flush_now().await.unwrap();
    server.await.unwrap();
    assert!(!fx.uncertain(&buffer), "the table is unblocked");
    assert!(!buffer.has_pending());
    let ids = posted_ids(&posted);
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1], "the rows were rebased into a new snapshot");
    assert_eq!(fx.current_schema_id().await, 1);
    assert_eq!(fx.committed().await, (vec![1, 2, 3], 1));
    assert!(
        !fx.overlays(&buffer).await,
        "the generation is tagged with the snapshot that landed"
    );
    // Revert check: the old schema id is current again, and the delayed
    // original finally reaches the catalog. Its parent assertion fails.
    let original = posted.lock().unwrap()[0].clone();
    assert!(apply(&fx.inner, &fx.revert_schema(0)).await);
    assert_eq!(fx.current_schema_id().await, 0);
    assert!(
        !apply(&fx.inner, &original).await,
        "the original can never apply"
    );
    assert_eq!(fx.committed().await, (vec![1, 2, 3], 1));
}

// Revert check: as above, but the rebased copy is lost too. Then the old
// schema id becomes current again and the DELAYED ORIGINAL lands. Iceberg
// allows this (set-current-schema accepts any schema id still in the
// table), so a schema mismatch was never proof of rejection. The next tick
// finds the original's snapshot among the candidates and settles it as
// landed. The rebased copy asserts the same parent and can never apply.
#[tokio::test]
async fn schema_revert_lets_the_delayed_original_land_and_nothing_twice() {
    let fx = Fixture::new().await;
    let posted: Posted = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = catalog_endpoint(
        fx.inner.clone(),
        fx.faults.clone(),
        vec![
            Step::ApplyForeignThenLose(Box::new(fx.set_schema(Fixture::keyed_schema()))),
            Step::Lose,
        ],
        posted.clone(),
    )
    .await;
    let buffer = fx.buffer(url);
    fx.buffer_rows(&buffer, &[1, 2, 3]);
    let err = buffer.flush_now().await.unwrap_err();
    assert!(err.downcast_ref::<CommitUnknown>().is_some(), "{err:#}");
    server.await.unwrap();
    assert!(fx.uncertain(&buffer), "quarantined while unknown");
    let (original, rebased) = {
        let posted = posted.lock().unwrap();
        assert_eq!(posted.len(), 2, "the original, then one rebased copy");
        (posted[0].clone(), posted[1].clone())
    };
    assert_ne!(snapshot_id_of(&original), snapshot_id_of(&rebased));
    assert_eq!(
        buffer.uncertain.lock().unwrap()[&fx.ident].len(),
        2,
        "both copies stay candidates"
    );
    assert!(apply(&fx.inner, &fx.revert_schema(0)).await);
    assert!(
        apply(&fx.inner, &original).await,
        "the delayed original lands"
    );
    // No endpoint is listening any more: the settle must not need a POST.
    buffer.flush_now().await.unwrap();
    assert!(!fx.uncertain(&buffer), "the next tick unblocks the table");
    assert!(!buffer.has_pending());
    assert!(!fx.overlays(&buffer).await);
    assert!(
        !apply(&fx.inner, &rebased).await,
        "the rebased copy can never apply"
    );
    assert_eq!(fx.committed().await, (vec![1, 2, 3], 1));
}

// The reviewer's scenario: another client adds a column, which the buffered
// rows no longer fit. The flush cannot rebase them, so it stays unknown and
// posts nothing that cannot apply (the old code re-posted the original for
// a 409 on every tick). Dropping the column again brings back an equal
// schema, which reuses the old schema id: the original's requirements hold
// again and the next tick re-posts it, landing the rows once.
#[tokio::test]
async fn incompatible_schema_change_stays_unknown_until_the_schema_returns() {
    let fx = Fixture::new().await;
    let original_schema = fx
        .inner
        .load_table(&fx.ident)
        .await
        .unwrap()
        .metadata()
        .current_schema()
        .as_ref()
        .clone();
    let widened = Schema::builder()
        .with_fields(vec![
            id_field(),
            Arc::new(NestedField::optional(
                2,
                "note",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()
        .unwrap();
    let posted: Posted = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = catalog_endpoint(
        fx.inner.clone(),
        fx.faults.clone(),
        vec![
            Step::ApplyForeignThenLose(Box::new(fx.set_schema(widened))),
            Step::Apply,
        ],
        posted.clone(),
    )
    .await;
    let buffer = fx.buffer(url);
    fx.buffer_rows(&buffer, &[1, 2, 3]);
    let err = buffer.flush_now().await.unwrap_err();
    assert!(err.downcast_ref::<CommitUnknown>().is_some(), "{err:#}");
    assert!(fx.uncertain(&buffer), "quarantined while unknown");
    assert_eq!(posted.lock().unwrap().len(), 1, "no copy that cannot apply");
    assert_eq!(fx.committed().await, (vec![], 0));
    // ALTER TABLE DROP COLUMN: the equal schema gets its old id back.
    assert!(apply(&fx.inner, &fx.set_schema(original_schema)).await);
    assert_eq!(
        fx.current_schema_id().await,
        0,
        "the asserted id is current again"
    );
    buffer.flush_now().await.unwrap();
    server.await.unwrap();
    assert!(!fx.uncertain(&buffer));
    assert!(!buffer.has_pending());
    let ids = posted_ids(&posted);
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], ids[1], "the identical original was re-posted");
    assert_eq!(fx.committed().await, (vec![1, 2, 3], 1));
}
