//! Re-execution regressions for the plan cache, run through the real
//! [`PlanCacheHook`] against freshness-mode Iceberg tables (in-memory
//! catalog). A cache hit must return exactly the rows a first execution
//! returned, however many times, from however many concurrent sessions,
//! and must leave no memory reserved once the result streams are drained.

use super::*;
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion_postgres::pgwire::api::results::Response;
use datafusion_postgres::pgwire::api::{ClientInfo, PgWireConnectionState, METADATA_USER};
use datafusion_postgres::pgwire::messages::response::TransactionStatus;
use datafusion_postgres::pgwire::messages::startup::SecretKey;
use datafusion_postgres::pgwire::messages::ProtocolVersion;
use datafusion_postgres::pgwire::tokio::tokio_rustls::rustls::pki_types::CertificateDer;
use iceberg::memory::MemoryCatalogBuilder;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};

/// A two-table TPC-H-like fixture (supplier + lineitem) in its own
/// namespace — the freshness registry is process-global, so every test uses
/// a distinct namespace. Returns a freshness-mode context with 4 target
/// partitions (repartitioned joins and aggregates).
pub(crate) async fn fixture(namespace: &str) -> SessionContext {
    let catalog: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .load(
                "test",
                HashMap::from([("warehouse".to_string(), "memory://warehouse".to_string())]),
            )
            .await
            .unwrap(),
    );
    let ns = NamespaceIdent::new(namespace.to_string());
    catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
    for (table, columns) in [
        ("supplier", &["s_suppkey", "s_nationkey"][..]),
        (
            "lineitem",
            &["l_orderkey", "l_suppkey", "l_quantity", "l_late"][..],
        ),
    ] {
        let fields: Vec<_> = columns
            .iter()
            .enumerate()
            .map(|(i, name)| {
                Arc::new(NestedField::optional(
                    i as i32 + 1,
                    *name,
                    Type::Primitive(PrimitiveType::Long),
                ))
            })
            .collect();
        let schema = Schema::builder().with_fields(fields).build().unwrap();
        catalog
            .create_table(
                &ns,
                TableCreation::builder()
                    .name(table.to_string())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();
    }
    let ctx = crate::context::build_session_context_with(catalog, Some(4), None, None, 60_000)
        .await
        .unwrap();
    for sql in [
        format!(
            "insert into {namespace}.supplier \
             select value, value % 5 from generate_series(1, 40)"
        ),
        // Every line of an even order is late, so Q21's NOT EXISTS keeps
        // the late suppliers of even orders.
        format!(
            "insert into {namespace}.lineitem \
             select value % 997, value % 40 + 1, value % 50, \
                    case when value % 997 % 2 = 0 then 1 else 0 end \
             from generate_series(1, 20000)"
        ),
    ] {
        ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    }
    ctx
}

/// TPC-H Q21's shape: an inner hash join plus a correlated EXISTS (semi
/// join) and NOT EXISTS (anti join) on the same table, aggregated, then a
/// TopK.
pub(crate) fn q21_shape(ns: &str) -> String {
    format!(
        "select s_suppkey, count(*) as numwait \
         from {ns}.supplier, {ns}.lineitem l1 \
         where s_suppkey = l1.l_suppkey and l1.l_late = 1 and s_nationkey = 2 \
           and exists (select * from {ns}.lineitem l2 \
                       where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey) \
           and not exists (select * from {ns}.lineitem l3 \
                           where l3.l_orderkey = l1.l_orderkey \
                             and l3.l_suppkey <> l1.l_suppkey and l3.l_late = 0) \
         group by s_suppkey order by numwait desc, s_suppkey limit 100"
    )
}

/// TPC-H Q20's shape: IN-subquery semi join whose subquery joins a
/// correlated scalar aggregate (decorrelated into a grouped hash join).
pub(crate) fn q20_shape(ns: &str) -> String {
    format!(
        "select s_suppkey, s_nationkey from {ns}.supplier \
         where s_suppkey in ( \
             select l_suppkey from {ns}.lineitem l \
             where l_quantity > (select 0.5 * avg(l2.l_quantity) from {ns}.lineitem l2 \
                                 where l2.l_suppkey = l.l_suppkey and l2.l_late = 1)) \
           and s_nationkey < 4 \
         order by s_suppkey"
    )
}

/// `ORDER BY … LIMIT` → SortExec(fetch) with a TopK dynamic filter.
pub(crate) fn topk(ns: &str) -> String {
    format!(
        "select l_orderkey, l_suppkey, l_quantity from {ns}.lineitem \
         order by l_quantity desc, l_orderkey, l_suppkey limit 5"
    )
}

/// A minimal pgwire client for driving the hook in tests. The one shipped by
/// `datafusion_postgres::testing` only exists in debug builds, and this
/// crate's tests run with `--release`.
struct TestClient {
    metadata: HashMap<String, String>,
}

impl TestClient {
    fn new() -> Self {
        Self {
            metadata: HashMap::from([(METADATA_USER.to_string(), "postgres".to_string())]),
        }
    }
}

impl ClientInfo for TestClient {
    fn socket_addr(&self) -> std::net::SocketAddr {
        ([127, 0, 0, 1], 0).into()
    }
    fn is_secure(&self) -> bool {
        false
    }
    fn protocol_version(&self) -> ProtocolVersion {
        ProtocolVersion::PROTOCOL3_0
    }
    fn set_protocol_version(&mut self, _version: ProtocolVersion) {}
    fn pid_and_secret_key(&self) -> (i32, SecretKey) {
        (0, SecretKey::I32(0))
    }
    fn set_pid_and_secret_key(&mut self, _pid: i32, _secret_key: SecretKey) {}
    fn state(&self) -> PgWireConnectionState {
        PgWireConnectionState::ReadyForQuery
    }
    fn set_state(&mut self, _new_state: PgWireConnectionState) {}
    fn transaction_status(&self) -> TransactionStatus {
        TransactionStatus::Idle
    }
    fn set_transaction_status(&mut self, _new_status: TransactionStatus) {}
    fn metadata(&self) -> &HashMap<String, String> {
        &self.metadata
    }
    fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
        &mut self.metadata
    }
    fn sni_server_name(&self) -> Option<&str> {
        None
    }
    fn client_certificates<'a>(&self) -> Option<&[CertificateDer<'a>]> {
        None
    }
}

fn parse(sql: &str) -> SqlStatement {
    Parser::parse_sql(&PostgreSqlDialect {}, sql)
        .unwrap()
        .pop()
        .unwrap()
}

/// Run `sql` through the hook (simple protocol) and return the wire rows.
async fn via_hook(hook: &PlanCacheHook, ctx: &SessionContext, sql: &str) -> Vec<Vec<u8>> {
    let mut client = TestClient::new();
    let response = hook.run(&parse(sql), ctx, &mut client).await.unwrap();
    let Response::Query(mut query) = response else {
        panic!("a SELECT answers with rows");
    };
    let mut rows = Vec::new();
    while let Some(row) = query.data_rows().next().await {
        rows.push(row.unwrap().data.to_vec());
    }
    rows
}

/// The uncached reference row count (default DataFusion pipeline).
async fn reference_count(ctx: &SessionContext, sql: &str) -> usize {
    ctx.sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .sum()
}

async fn assert_repeatable(ns: &str, sql: &str) {
    let ctx = fixture(ns).await;
    let hook = PlanCacheHook::new();
    let expected = reference_count(&ctx, sql).await;
    assert!(expected > 0, "the fixture must make the query non-empty");
    let first = via_hook(&hook, &ctx, sql).await;
    assert_eq!(first.len(), expected, "miss path must match the reference");
    assert_eq!(hook.cache.len(), 1, "the statement must be cached");
    for run in 2..=3 {
        let again = via_hook(&hook, &ctx, sql).await;
        assert_eq!(again, first, "cache hit #{run} returned different rows");
    }
    assert_eq!(
        ctx.runtime_env().memory_pool.reserved(),
        0,
        "every reservation must be released once the results are drained, \
         while the cache entry is still alive"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_join_q21_shape_is_repeatable_through_the_cache() {
    let ns = "plancache_q21";
    assert_repeatable(ns, &q21_shape(ns)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_join_q20_shape_is_repeatable_through_the_cache() {
    let ns = "plancache_q20";
    assert_repeatable(ns, &q20_shape(ns)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn topk_is_repeatable_through_the_cache() {
    let ns = "plancache_topk";
    assert_repeatable(ns, &topk(ns)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_hits_on_one_key_are_all_correct() {
    let ns = "plancache_concurrent";
    let ctx = Arc::new(fixture(ns).await);
    let hook = Arc::new(PlanCacheHook::new());
    let sql = q21_shape(ns);
    // A first scan after the fixture's writes refreshes the tables, so the
    // hook's miss below runs against fresh tables and caches its plan.
    let expected = reference_count(&ctx, &sql).await;
    assert!(expected > 0);
    // Prime the entry: every task below is a hit on the same key.
    let first = via_hook(&hook, &ctx, &sql).await;
    assert_eq!(first.len(), expected);
    assert_eq!(hook.cache.len(), 1);
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let (ctx, hook, sql) = (ctx.clone(), hook.clone(), sql.clone());
            tokio::spawn(async move { via_hook(&hook, &ctx, &sql).await })
        })
        .collect();
    for task in tasks {
        assert_eq!(task.await.unwrap(), first, "a concurrent hit diverged");
    }
    assert_eq!(ctx.runtime_env().memory_pool.reserved(), 0);
}

/// A cached plan that fails physical planning is a miss, not an error: the
/// hook evicts it, re-plans the statement exactly as a miss would, answers
/// with the statement's own rows, and files the fresh plan in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hit_that_fails_physical_planning_evicts_and_re_plans() {
    let ns = "plancache_broken_hit";
    let ctx = fixture(ns).await;
    let hook = PlanCacheHook::new();
    let sql = topk(ns);
    let expected = reference_count(&ctx, &sql).await;
    assert!(expected > 0);
    let first = via_hook(&hook, &ctx, &sql).await;
    assert_eq!(first.len(), expected);

    // Swap the entry for a plan the physical planner refuses (a statement
    // node), keeping its validated table versions so the lookup still hits.
    let key = PlanKey::from_state(&ctx.state(), parse(&sql).to_string());
    let (_, tables) = hook.cache.lookup(&key).expect("the statement is cached");
    let broken = Arc::new(
        ctx.state()
            .create_logical_plan("START TRANSACTION")
            .await
            .unwrap(),
    );
    assert!(
        physical_plan(&ctx.state(), &broken).await.is_err(),
        "the substitute must fail physical planning"
    );
    hook.cache.insert(key.clone(), broken.clone(), tables);
    let (hit, _) = hook.cache.lookup(&key).expect("the broken entry is a hit");
    assert!(Arc::ptr_eq(&hit, &broken));

    let again = via_hook(&hook, &ctx, &sql).await;
    assert_eq!(
        again, first,
        "the re-plan answers with the statement's rows"
    );
    let (replanned, _) = hook.cache.lookup(&key).expect("the re-plan is cached");
    assert!(
        !Arc::ptr_eq(&replanned, &broken),
        "the broken entry must be evicted and replaced"
    );
    assert_eq!(hook.cache.len(), 1);
}
