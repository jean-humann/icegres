//! Plan cache for repeated simple-protocol SELECT shapes (registered only
//! with `--freshness-ms > 0`), plus an opt-in materialized-**result** cache
//! on top of it.
//!
//! # Result cache (opt-in)
//!
//! [`ResultCache`] is a byte-bounded LRU keyed on the SAME [`PlanKey`] and
//! validated through the SAME freshness `(table, version)` set as the plan
//! cache. A hit serves the cached result batches directly — no planning, no
//! execution, no object-store IO — so a repeated identical query against an
//! unchanged snapshot (dashboards, health probes, hot point-lookups) returns
//! from memory. It rides the plan cache's exact soundness envelope
//! ([`current_version`] is `Some` only for a freshness-managed, overlay-free
//! provider, so any commit or buffered write bumps the version and
//! invalidates), and is populated by teeing the executing stream
//! ([`CachingTee`]) so only completed, small-enough results are cached; a
//! partial/errored/oversized result never is. Off unless
//! `ICEGRES_RESULT_CACHE_BYTES > 0`.
//!
//! # What upstream already caches (investigated, not duplicated)
//!
//! datafusion-postgres 0.15 caches exactly one thing: the **unoptimized
//! logical plan of an extended-protocol prepared statement**
//! (`DfSessionService`'s `Statement = (String, Option<(sqlparser Statement,
//! LogicalPlan)>)`, built once at Parse time). Every Execute still runs
//! `replace_params_with_values` → `optimize` → physical planning. The
//! **simple protocol** (what psql/psycopg2 send by default) caches nothing:
//! each statement pays pg-compat parse → `ctx.sql` (DataFusion parse +
//! logical plan) → optimize + physical plan → execute. This module adds the
//! missing layer for the simple protocol — a bounded LRU from statement
//! shape to the **optimized logical plan** — so a hit skips SQL planning,
//! analysis and the logical optimizer, and pays only physical planning.
//!
//! The extended protocol is not served here: a `QueryHook` answering
//! `handle_extended_query` is not handed the portal, so it cannot honour
//! the client's per-column result format (binary vs text) that upstream's
//! `encode_dataframe` applies — answering with text rows to a driver that
//! asked for binary would corrupt its results.
//!
//! # Why the logical plan, never the physical plan
//!
//! A DataFusion physical plan is NOT re-executable: nodes keep per-instance
//! execution state. `RepartitionExec` consumes its channels on the first
//! run; `HashJoinExec` memoizes its built side (and its memory reservation)
//! and publishes a dynamic filter into the probe-side scan; `SortExec` with
//! a fetch keeps its TopK dynamic filter, and aggregates keep theirs.
//! Rebuilding the internal nodes with `with_new_children` does not reset all
//! of it, and replaying such a plan returned wrong results (TPC-H Q20/Q21
//! returned 0 rows from their second execution). So every execution —
//! hit or miss, pgwire or Flight — gets a physical plan of its own, built
//! from the cached optimized logical plan by the session's query planner
//! ([`physical_plan`]), and no physical plan instance is ever executed
//! twice.
//!
//! # Cache key and soundness
//!
//! Key: the statement's normalized SQL text (the parsed AST re-rendered, so
//! whitespace/comment variants collapse) plus the session-relevant planning
//! state — default catalog, default schema (search path), time zone, and
//! the SQL-parser and logical-optimizer settings. Key and plan come from
//! ONE `SessionState` snapshot per statement (the same snapshot both
//! derives the key and plans on a miss), so a concurrent global `SET` can
//! never poison an entry under a mismatched key. Execution-time settings
//! (target partitions, batch size, ...) are not in the key: physical
//! planning reads them from the current state on every execution.
//!
//! A hit is only sound when every referenced table is provably at the same
//! metadata version the logical plan was built against (its schema, the
//! provider handle it scans), **without a catalog round trip** (a per-hit
//! catalog check would re-add the cost the freshness refresher just
//! removed). That is why the cache is active only in freshness mode: each
//! entry records `(table, metadata-version)` for every scanned table, and a
//! hit requires each table's `CachingTableProvider` to be currently *fresh*
//! at exactly that version ([`CachingTableProvider::plan_cache_version`]),
//! both in the freshness registry and through the provider handle the
//! cached plan itself holds. Invalidation therefore rides the same paths as
//! the freshness refresher — a foreign commit swaps the version on the next
//! poll, a local write invalidates synchronously, and a DDL fence
//! (`deregister_table`) removes the table from the freshness registry — any
//! of which makes version validation fail and the entry lazily replaced.
//! The statement's literal values are part of the key too, so only
//! *repeated identical* statements hit.
//!
//! Excluded from caching (the statement still executes normally, it just
//! re-plans every time):
//!
//! * **Overlay-bearing tables** (`--write-buffer-ms > 0`): the buffered/
//!   keyed overlay is per-scan state; these tables keep the per-scan path
//!   ([`crate::cache::plan_cache_eligible`]).
//! * **Time-travel (`table@snapshot`), metadata (`table$type`), pg_catalog
//!   and information_schema tables**: anything whose scan source is not a
//!   [`CachingTableProvider`] — cheap and rare per the scope.
//! * **Non-immutable expressions** (`now()`, `current_timestamp`,
//!   `random()`, ...): `now()` and friends are const-folded to the
//!   statement's own plan time during optimization, so replaying the
//!   optimized plan would replay a stale clock. Anything whose
//!   scalar-function volatility is not `Immutable` (or a placeholder/config
//!   variable) opts the statement out.
//! * **Table-less statements** (`select 1`, driver health probes): correct
//!   to cache but pointless (planning them is microseconds) — skipped so
//!   they don't churn the LRU.
//!
//! # Divergences from the default handler (when this hook handles a SELECT)
//!
//! Same pipeline, same statement_timeout treatment (applied to the planning
//! phase, exactly like upstream `do_query`), same streaming row encoding.
//! One diagnostic exception: with `ICEGRES_QUERY_TIMING=1` rows are
//! buffered (not streamed) so per-stage timings can be logged — the same
//! divergence timing.rs documents.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex as StdMutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::ParamValues;
use datafusion::datasource::source_as_provider;
use datafusion::execution::session_state::SessionState;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlan, Volatility};
use datafusion::physical_plan::{execute_stream, ExecutionPlan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
use datafusion_postgres::arrow_pg::datatypes::{arrow_schema_to_pg_fields, encode_recordbatch};
use datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser;
use datafusion_postgres::pgwire::api::portal::Format;
use datafusion_postgres::pgwire::api::results::{QueryResponse, Response};
use datafusion_postgres::pgwire::api::ClientInfo;
use datafusion_postgres::pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use datafusion_postgres::pgwire::messages::data::DataRow;
use datafusion_postgres::pgwire::types::format::FormatOptions;
use datafusion_postgres::QueryHook;
use futures::{Stream, StreamExt};

use crate::cache::{CachingTableProvider, MetadataVersion};
use crate::metrics::metrics;
use crate::timing;

/// Default LRU capacity; override with `ICEGRES_PLAN_CACHE_ENTRIES`
/// (`0` disables the cache — every SELECT falls through to the default
/// handler unchanged).
const DEFAULT_CAPACITY: usize = 256;

/// Cache key: normalized statement text plus the session state that affects
/// name resolution and logical planning. The session context is
/// process-shared (one `SessionContext` serves every connection), so the key
/// MUST be derived from the very [`SessionState`] snapshot that plans the
/// statement — one snapshot per statement, taken once in
/// [`PlanCacheHook::run`]. Deriving the key from a separate `ctx.state()`
/// clone would race a concurrent global `SET` (e.g.
/// `datafusion.catalog.default_schema`) between key derivation and planning,
/// permanently filing a plan under a key that describes different planning
/// state.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub(crate) struct PlanKey {
    catalog: String,
    schema: String,
    timezone: String,
    /// Fingerprint of the SQL-parser and logical-optimizer settings: the
    /// cached artifact is an OPTIMIZED logical plan, so a `SET` of an
    /// identifier-normalization or optimizer key must not hit an entry
    /// planned under the previous value. Execution settings are not part of
    /// the key — physical planning reads them from the current state.
    planning: u64,
    sql: String,
}

impl PlanKey {
    /// Derive the key from `state` — the SAME snapshot the caller plans
    /// with (see the type docs for why they must not diverge).
    pub(crate) fn from_state(state: &SessionState, sql: String) -> Self {
        let options = state.config_options();
        let mut planning = std::collections::hash_map::DefaultHasher::new();
        format!("{:?}{:?}", options.sql_parser, options.optimizer).hash(&mut planning);
        Self {
            catalog: options.catalog.default_catalog.clone(),
            schema: options.catalog.default_schema.clone(),
            timezone: format!("{:?}", options.execution.time_zone),
            planning: planning.finish(),
            sql,
        }
    }
}

/// A cache hit: the optimized logical plan and the validated
/// `(table, version)` set the hit was checked against.
pub(crate) type CachedPlan = (Arc<LogicalPlan>, Vec<(String, MetadataVersion)>);

struct Entry {
    /// The OPTIMIZED logical plan. Never a physical plan: physical plans
    /// carry per-execution state (see the module docs), so every execution
    /// builds its own with [`physical_plan`].
    plan: Arc<LogicalPlan>,
    /// Every table the plan scans, at the metadata version the plan was
    /// built against: `(freshness registry key, version)`.
    tables: Vec<(String, MetadataVersion)>,
    last_used: u64,
}

/// Bounded LRU of optimized logical plans. Shared machinery: the pgwire
/// [`PlanCacheHook`] and the Flight SQL endpoint (flight.rs) both key their
/// reusable-plan caches on it, so the freshness/eligibility rules are
/// enforced identically on both wire protocols.
pub(crate) struct PlanCache {
    entries: StdMutex<(HashMap<PlanKey, Entry>, u64)>,
    capacity: usize,
}

impl PlanCache {
    fn new(capacity: usize) -> Self {
        Self {
            entries: StdMutex::new((HashMap::new(), 0)),
            capacity,
        }
    }

    /// Capacity from `ICEGRES_PLAN_CACHE_ENTRIES` (default
    /// [`DEFAULT_CAPACITY`]; `0` disables). L5: an unparseable override
    /// WARNs and falls back — never a silent default.
    pub(crate) fn from_env() -> Self {
        let capacity = match std::env::var("ICEGRES_PLAN_CACHE_ENTRIES") {
            Ok(raw) => raw.trim().parse::<usize>().unwrap_or_else(|_| {
                tracing::warn!(
                    value = %raw,
                    default = DEFAULT_CAPACITY,
                    "invalid ICEGRES_PLAN_CACHE_ENTRIES; using default"
                );
                DEFAULT_CAPACITY
            }),
            Err(_) => DEFAULT_CAPACITY,
        };
        Self::new(capacity)
    }

    /// Whether the cache can hold anything (`ICEGRES_PLAN_CACHE_ENTRIES=0`
    /// disables it).
    pub(crate) fn is_enabled(&self) -> bool {
        self.capacity > 0
    }

    /// Look up `key`, validating every referenced table's current version
    /// through `resolve` (production: [`current_version`]). A version
    /// mismatch or vanished table removes the entry (miss) — the caller's
    /// re-plan re-inserts the fresh plan under the same key. A hit also
    /// returns the validated `(table, version)` set so callers that pin the
    /// plan elsewhere (the Flight ticket stash) can re-validate it later.
    ///
    /// The registry check proves each table's CURRENT provider is at the
    /// recorded version; the plan itself holds provider handles from plan
    /// time, so `providers_current` then checks those handles too (a table
    /// replaced in the catalog since — a DDL fence, a re-registration —
    /// leaves the plan holding a handle the registry no longer reaches).
    fn lookup_with(
        &self,
        key: &PlanKey,
        resolve: impl Fn(&str) -> Option<MetadataVersion>,
        providers_current: impl Fn(&LogicalPlan, &[(String, MetadataVersion)]) -> bool,
    ) -> Option<CachedPlan> {
        let (plan, tables) = {
            // M3: recover a poisoned lock instead of panicking — the cache
            // is shared across every connection, and one panic under the
            // lock must not turn every later SELECT into a panic. Worst case
            // after an unwind mid-insert is a stale/missing entry, which the
            // version validation below already treats as a miss.
            let mut guard = crate::freshness::recover("plan cache", self.entries.lock());
            let (map, clock) = &mut *guard;
            let entry = map.get_mut(key)?;
            if !versions_current_with(&entry.tables, &resolve) {
                map.remove(key);
                return None;
            }
            *clock += 1;
            entry.last_used = *clock;
            (entry.plan.clone(), entry.tables.clone())
        };
        // The plan walk runs outside the lock (it is per-hit work every
        // connection would otherwise serialize on).
        if !providers_current(&plan, &tables) {
            let mut guard = crate::freshness::recover("plan cache", self.entries.lock());
            // Only drop the entry this lookup validated, never a newer one
            // a concurrent miss just inserted under the same key.
            if guard
                .0
                .get(key)
                .is_some_and(|entry| Arc::ptr_eq(&entry.plan, &plan))
            {
                guard.0.remove(key);
            }
            return None;
        }
        Some((plan, tables))
    }

    pub(crate) fn lookup(&self, key: &PlanKey) -> Option<CachedPlan> {
        self.lookup_with(key, current_version, plan_providers_current)
    }

    pub(crate) fn insert(
        &self,
        key: PlanKey,
        plan: Arc<LogicalPlan>,
        tables: Vec<(String, MetadataVersion)>,
    ) {
        // M3: see lookup_with — recover, never panic-cascade.
        let mut guard = crate::freshness::recover("plan cache", self.entries.lock());
        let (map, clock) = &mut *guard;
        *clock += 1;
        map.insert(
            key,
            Entry {
                plan,
                tables,
                last_used: *clock,
            },
        );
        // Evict least-recently-used entries beyond the cap.
        while map.len() > self.capacity {
            if let Some(lru) = map
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone())
            {
                map.remove(&lru);
            } else {
                break;
            }
        }
    }

    /// Drop `key`'s entry if it still holds `plan` — the entry a caller's
    /// lookup returned and found unusable (it failed physical planning).
    /// A newer plan a concurrent miss filed under the same key is kept.
    pub(crate) fn evict(&self, key: &PlanKey, plan: &Arc<LogicalPlan>) {
        let mut guard = crate::freshness::recover("plan cache", self.entries.lock());
        if guard
            .0
            .get(key)
            .is_some_and(|entry| Arc::ptr_eq(&entry.plan, plan))
        {
            guard.0.remove(key);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.lock().expect("plan cache poisoned").0.len()
    }
}

/// Physical-plan an OPTIMIZED logical plan for exactly one execution: the
/// second half of `SessionState::create_physical_plan`, without re-running
/// the logical optimizer the cached plan already went through. Every cache
/// hit and every stashed Flight plan goes through here, so no physical plan
/// instance is ever executed twice (module docs).
pub(crate) async fn physical_plan(
    state: &SessionState,
    optimized: &LogicalPlan,
) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    state
        .query_planner()
        .create_physical_plan(optimized, state)
        .await
}

/// True when every scan in `plan` reads a provider handle that is still
/// fresh at the version `tables` records for it — the check that the
/// providers baked into a cached logical plan are the live ones.
fn plan_providers_current(plan: &LogicalPlan, tables: &[(String, MetadataVersion)]) -> bool {
    match analyze(plan) {
        Ok(found) => found
            .iter()
            .all(|pair| tables.iter().any(|recorded| recorded == pair)),
        Err(_) => false,
    }
}

/// The current cacheable metadata version of the table registered under
/// `key` in the freshness registry: `Some` only when the table's provider
/// is live, freshness-managed, currently fresh, and overlay-free
/// ([`CachingTableProvider::plan_cache_version`]).
pub(crate) fn current_version(key: &str) -> Option<MetadataVersion> {
    crate::freshness::provider(key)?.plan_cache_version()
}

/// True when every `(table, version)` pair still IS the table's current
/// cacheable version — the validation a cache hit performs, shared by the
/// insert-side "unchanged after physical planning" check and the Flight
/// ticket stash's re-validation at DoGet (flight.rs). Trivially true for an
/// empty set (a table-less plan has no version to go stale).
pub(crate) fn versions_current(tables: &[(String, MetadataVersion)]) -> bool {
    versions_current_with(tables, current_version)
}

/// [`versions_current`] with an injectable resolver (tests).
pub(crate) fn versions_current_with(
    tables: &[(String, MetadataVersion)],
    resolve: impl Fn(&str) -> Option<MetadataVersion>,
) -> bool {
    tables
        .iter()
        .all(|(table, version)| resolve(table).as_ref() == Some(version))
}

// ---------------------------------------------------------------------------
// Result cache: a MATERIALIZED-result sibling of [`PlanCache`], keyed on the
// same [`PlanKey`] and validated through the same freshness versions. A hit
// serves the cached result batches directly — no planning, no execution, no
// object-store IO — for repeated identical queries against an unchanged
// snapshot (dashboards, health probes, hot point-lookups). It rides the exact
// same soundness envelope as the plan cache: `current_version` is `Some` only
// for a freshness-managed, overlay-free provider, so any commit or buffered
// write bumps the version and invalidates the entry. Off unless
// `ICEGRES_RESULT_CACHE_BYTES > 0` (and, like the plan cache, inert without
// `--freshness-ms > 0`). Bounded by total decoded bytes, LRU-evicted.
// ---------------------------------------------------------------------------

struct ResultEntry {
    batches: Arc<Vec<RecordBatch>>,
    schema: ArrowSchemaRef,
    tables: Vec<(String, MetadataVersion)>,
    bytes: usize,
    last_used: u64,
}

struct ResultCacheInner {
    map: HashMap<PlanKey, ResultEntry>,
    clock: u64,
    total_bytes: usize,
}

pub(crate) struct ResultCache {
    inner: StdMutex<ResultCacheInner>,
    /// Total decoded-byte budget (`ICEGRES_RESULT_CACHE_BYTES`; 0 = disabled).
    budget: usize,
    /// A single result larger than this is never cached, so several distinct
    /// results always coexist (one huge result can't monopolize the budget).
    per_result_cap: usize,
}

impl ResultCache {
    pub(crate) fn from_env() -> Arc<Self> {
        let budget = match std::env::var("ICEGRES_RESULT_CACHE_BYTES") {
            Ok(raw) => raw.trim().parse::<usize>().unwrap_or_else(|_| {
                tracing::warn!(value = %raw, "invalid ICEGRES_RESULT_CACHE_BYTES; result cache disabled");
                0
            }),
            Err(_) => 0,
        };
        Arc::new(Self {
            inner: StdMutex::new(ResultCacheInner {
                map: HashMap::new(),
                clock: 0,
                total_bytes: 0,
            }),
            budget,
            per_result_cap: budget / 4,
        })
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.budget > 0
    }

    fn lookup_with(
        &self,
        key: &PlanKey,
        resolve: impl Fn(&str) -> Option<MetadataVersion>,
    ) -> Option<(Arc<Vec<RecordBatch>>, ArrowSchemaRef)> {
        if self.budget == 0 {
            return None;
        }
        let mut guard = crate::freshness::recover("result cache", self.inner.lock());
        let inner = &mut *guard;
        let entry = inner.map.get_mut(key)?;
        if !versions_current_with(&entry.tables, &resolve) {
            let bytes = entry.bytes;
            inner.map.remove(key);
            inner.total_bytes = inner.total_bytes.saturating_sub(bytes);
            return None;
        }
        inner.clock += 1;
        entry.last_used = inner.clock;
        Some((entry.batches.clone(), entry.schema.clone()))
    }

    fn lookup(&self, key: &PlanKey) -> Option<(Arc<Vec<RecordBatch>>, ArrowSchemaRef)> {
        self.lookup_with(key, current_version)
    }

    fn insert(
        &self,
        key: PlanKey,
        batches: Vec<RecordBatch>,
        schema: ArrowSchemaRef,
        tables: Vec<(String, MetadataVersion)>,
        bytes: usize,
    ) {
        // Never cache: disabled, an oversized single result, an empty result,
        // or a table-less statement (nothing to invalidate against).
        if self.budget == 0 || bytes == 0 || bytes > self.per_result_cap || tables.is_empty() {
            return;
        }
        let mut guard = crate::freshness::recover("result cache", self.inner.lock());
        let inner = &mut *guard;
        if let Some(old) = inner.map.remove(&key) {
            inner.total_bytes = inner.total_bytes.saturating_sub(old.bytes);
        }
        inner.clock += 1;
        let last_used = inner.clock;
        inner.total_bytes += bytes;
        inner.map.insert(
            key,
            ResultEntry {
                batches: Arc::new(batches),
                schema,
                tables,
                bytes,
                last_used,
            },
        );
        // Evict least-recently-used entries until back within the byte budget.
        while inner.total_bytes > self.budget {
            let Some(lru) = inner
                .map
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(e) = inner.map.remove(&lru) {
                inner.total_bytes = inner.total_bytes.saturating_sub(e.bytes);
            }
        }
    }

    #[cfg(test)]
    fn with_budget(budget: usize) -> Self {
        Self {
            inner: StdMutex::new(ResultCacheInner {
                map: HashMap::new(),
                clock: 0,
                total_bytes: 0,
            }),
            budget,
            per_result_cap: budget / 4,
        }
    }

    #[cfg(test)]
    fn entry_count(&self) -> usize {
        crate::freshness::recover("result cache", self.inner.lock())
            .map
            .len()
    }

    #[cfg(test)]
    fn total_bytes(&self) -> usize {
        crate::freshness::recover("result cache", self.inner.lock()).total_bytes
    }
}

/// Where a streamed result is captured for the result cache: the target cache,
/// the key, the validated `(table, version)` set, and the result schema.
struct PopulateSink {
    cache: Arc<ResultCache>,
    key: PlanKey,
    schema: ArrowSchemaRef,
    tables: Vec<(String, MetadataVersion)>,
}

/// Wraps the executing RecordBatch stream: forwards every batch to the client
/// unchanged while cloning it (Arc-cheap) into an accumulator, and on CLEAN
/// completion inserts the whole result into the [`ResultCache`]. A result that
/// exceeds the per-result cap, that errors, or whose stream is dropped before
/// completion (client disconnect) is never cached — no partial results.
struct CachingTee {
    inner: datafusion::physical_plan::SendableRecordBatchStream,
    acc: Vec<RecordBatch>,
    bytes: usize,
    cap: usize,
    poisoned: bool,
    inserted: bool,
    sink: PopulateSink,
}

impl CachingTee {
    fn store(&mut self) {
        if self.inserted || self.poisoned || self.acc.is_empty() {
            return;
        }
        self.inserted = true;
        let batches = std::mem::take(&mut self.acc);
        self.sink.cache.insert(
            self.sink.key.clone(),
            batches,
            self.sink.schema.clone(),
            self.sink.tables.clone(),
            self.bytes,
        );
    }
}

impl Stream for CachingTee {
    type Item = datafusion::error::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // CachingTee is Unpin (every field is), so a plain &mut is sound.
        let this = self.get_mut();
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                if !this.poisoned {
                    let b = batch.get_array_memory_size();
                    if this.bytes + b > this.cap {
                        // Too big to cache: stop accumulating, free what we held.
                        this.poisoned = true;
                        this.acc.clear();
                        this.bytes = 0;
                    } else {
                        this.bytes += b;
                        this.acc.push(batch.clone());
                    }
                }
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(Some(Err(e))) => {
                this.poisoned = true;
                this.acc.clear();
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                this.store();
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Serve a result-cache hit directly: encode the cached batches to wire rows
/// with no planning, execution, or IO.
fn respond_cached(
    batches: Arc<Vec<RecordBatch>>,
    schema: ArrowSchemaRef,
    client: &mut (dyn ClientInfo + Send + Sync),
    total: Instant,
    record_stages: bool,
) -> PgWireResult<Response> {
    let format_options = Arc::new(FormatOptions::from_client_metadata(client.metadata()));
    let fields = Arc::new(arrow_schema_to_pg_fields(
        &schema,
        &Format::UnifiedText,
        Some(format_options),
    )?);
    let mut rows: Vec<PgWireResult<DataRow>> = Vec::new();
    for batch in batches.iter() {
        rows.extend(encode_recordbatch(fields.clone(), batch.clone()));
    }
    if record_stages {
        timing::record("total", total.elapsed());
    }
    Ok(Response::Query(QueryResponse::new(
        fields,
        futures::stream::iter(rows),
    )))
}

/// Why a planned statement cannot be cached (kept for tests/debugging).
#[derive(Debug, PartialEq)]
pub(crate) enum Uncacheable {
    /// A scalar function that is not `Immutable` (now(), random(), ...), a
    /// placeholder, or a config variable.
    NonImmutableExpr,
    /// A scan source that is not a freshness-managed, overlay-free
    /// [`CachingTableProvider`] (metadata/time-travel/pg_catalog tables,
    /// buffered tables, default mode).
    IneligibleTable,
}

/// Walk the (pre-optimization) logical plan — including subquery plans —
/// and either collect every scanned table's `(registry key, current
/// version)` or report why the statement must not be cached.
pub(crate) fn analyze(plan: &LogicalPlan) -> Result<Vec<(String, MetadataVersion)>, Uncacheable> {
    let mut tables: HashMap<String, MetadataVersion> = HashMap::new();
    let mut blocker: Option<Uncacheable> = None;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|e| {
                if expr_blocks_caching(e) {
                    blocker = Some(Uncacheable::NonImmutableExpr);
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        if blocker.is_some() {
            return Ok(TreeNodeRecursion::Stop);
        }
        if let LogicalPlan::TableScan(scan) = node {
            let version = source_as_provider(&scan.source).ok().and_then(|provider| {
                provider
                    .as_any()
                    .downcast_ref::<CachingTableProvider>()
                    .map(|caching| (caching.table_key(), caching.plan_cache_version()))
            });
            match version {
                Some((key, Some(version))) => {
                    tables.insert(key, version);
                }
                _ => {
                    blocker = Some(Uncacheable::IneligibleTable);
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("plan walk is infallible");
    match blocker {
        Some(reason) => Err(reason),
        None => Ok(tables.into_iter().collect()),
    }
}

/// True for expression nodes that make a plan unsound to replay: scalar
/// functions that are not `Immutable` (`now()` et al. are const-folded to
/// plan time during optimization; `random()` is defensively excluded with
/// them), placeholders, and config variables.
fn expr_blocks_caching(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(f) => f.func.signature().volatility != Volatility::Immutable,
        Expr::Placeholder(_) | Expr::ScalarVariable(..) => true,
        _ => false,
    }
}

/// Replicates upstream `client::get_statement_timeout` (pub(crate) there):
/// the per-session statement timeout SET/SHOW stores in client metadata.
fn statement_timeout(client: &(dyn ClientInfo + Send + Sync)) -> Option<Duration> {
    client
        .metadata()
        .get("statement_timeout_ms")
        .and_then(|s| s.parse::<u64>().ok())
        .map(Duration::from_millis)
}

fn timeout_error() -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "57014".to_string(),
        "canceling statement due to statement timeout".to_string(),
    )))
}

/// Query hook implementing the plan cache. Handles plain simple-protocol
/// `SELECT`s (every specialized hook has already had its chance); extended
/// protocol falls through to upstream's prepared-statement logical-plan
/// cache (see the module docs).
pub struct PlanCacheHook {
    cache: PlanCache,
    /// Materialized-result cache (opt-in via `ICEGRES_RESULT_CACHE_BYTES`): a
    /// hit skips planning, execution, AND IO for a repeated identical query.
    results: Arc<ResultCache>,
    /// Same compatibility parser the wire handler uses — only exercised in
    /// `ICEGRES_QUERY_TIMING=1` mode to measure the real parse cost of the
    /// stage breakdown (timing.rs).
    parser: PostgresCompatibilityParser,
}

impl PlanCacheHook {
    pub fn new() -> Self {
        Self {
            cache: PlanCache::from_env(),
            results: ResultCache::from_env(),
            parser: PostgresCompatibilityParser::new(),
        }
    }

    async fn run(
        &self,
        statement: &SqlStatement,
        ctx: &SessionContext,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> PgWireResult<Response> {
        let total = Instant::now();
        let record_stages = timing::enabled();
        let sql = statement.to_string();
        // ONE SessionState snapshot for the whole statement: the cache key
        // is derived from the SAME state that plans on a miss, so a
        // concurrent global SET (the SessionContext is process-shared —
        // e.g. `SET datafusion.catalog.default_schema` from another
        // connection) between key derivation and planning can never file a
        // plan under a key describing different planning state (which would
        // permanently poison that key's entry). Locked by the
        // `plan_key_and_planning_share_one_state_snapshot` test.
        let state = ctx.state();
        let key = PlanKey::from_state(&state, sql.clone());

        // RESULT HIT: a repeated identical query at an unchanged version —
        // served straight from cached result batches, no planning/exec/IO.
        if self.results.is_enabled() {
            if let Some((batches, schema)) = self.results.lookup(&key) {
                metrics()
                    .result_cache_hits_total
                    .fetch_add(1, Ordering::Relaxed);
                return respond_cached(batches, schema, client, total, record_stages);
            }
            metrics()
                .result_cache_misses_total
                .fetch_add(1, Ordering::Relaxed);
        }

        // Build the sink that captures a streamed result into the result cache
        // (only when enabled, and only for cacheable statements — see the
        // per-call-site `tables` gate below).
        let make_sink = |schema: ArrowSchemaRef, tables: Vec<(String, MetadataVersion)>| {
            self.results.is_enabled().then(|| PopulateSink {
                cache: self.results.clone(),
                key: key.clone(),
                schema,
                tables,
            })
        };

        // PLAN HIT: every referenced table is fresh at the planned version.
        // The cached artifact is the optimized logical plan; this execution
        // gets a physical plan of its own (module docs: physical plans are
        // not re-executable).
        let lookup_started = Instant::now();
        if let Some((logical, tables)) = self.cache.lookup(&key) {
            // The physical plan pins the scanned snapshots: they must still
            // be the versions the hit was validated against (a commit racing
            // this window re-plans from SQL below instead). A cached plan
            // that no longer physical-plans is evicted and re-planned the
            // same way: the statement itself decides whether the client
            // sees an error, never a stale cache entry.
            let plan = match physical_plan(&state, &logical).await {
                Ok(plan) => Some(plan),
                Err(e) => {
                    tracing::debug!(error = %e, "cached plan failed physical planning; re-planning");
                    self.cache.evict(&key, &logical);
                    None
                }
            };
            if let Some(plan) = plan.filter(|_| versions_current(&tables)) {
                metrics()
                    .plan_cache_hits_total
                    .fetch_add(1, Ordering::Relaxed);
                if record_stages {
                    timing::record("plan_cache_hit", lookup_started.elapsed());
                }
                let schema = plan.schema();
                let sink = make_sink(schema.clone(), tables);
                return respond(
                    plan,
                    schema,
                    state.task_ctx(),
                    client,
                    record_stages,
                    total,
                    sink,
                )
                .await;
            }
        }
        metrics()
            .plan_cache_misses_total
            .fetch_add(1, Ordering::Relaxed);

        // MISS: run the default handler's pipeline (statement_timeout on the
        // planning phase, exactly like upstream do_query), then cache the
        // optimized logical plan if the statement shape is sound to replay.
        if record_stages {
            // Measure the stage-(b) pg-compat parse the wire handler already
            // paid (same approach as timing.rs, so before/after per-stage
            // breakdowns stay comparable).
            let t = Instant::now();
            self.parser
                .parse(&sql)
                .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
            timing::record("parse", t.elapsed());
        }
        let t = Instant::now();
        // Plan with the SAME state snapshot the key was derived from (the
        // equivalent of `ctx.sql` for a read-only statement, minus the
        // fresh state clone `ctx.sql` would take).
        let logical_result = match statement_timeout(client) {
            Some(limit) => tokio::time::timeout(limit, state.create_logical_plan(&sql))
                .await
                .map_err(|_| timeout_error())?,
            None => state.create_logical_plan(&sql).await,
        };
        let logical = logical_result.map_err(|e| PgWireError::ApiError(Box::new(e)))?;
        if record_stages {
            timing::record("plan_logical", t.elapsed());
        }

        // Capture cacheability + versions BEFORE planning further …
        let tables_before = analyze(&logical);
        let t = Instant::now();
        // `SessionState::create_physical_plan` split in its two halves, so
        // the optimized logical plan can be kept.
        let optimized = state
            .optimize(&logical)
            .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
        let plan = physical_plan(&state, &optimized)
            .await
            .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
        if record_stages {
            timing::record("plan_physical", t.elapsed());
        }
        let schema = plan.schema();
        let mut sink = None;
        if let Ok(tables) = tables_before {
            // … and require them UNCHANGED after: the plan was built against
            // the providers' cached snapshots, so `before == after == fresh`
            // proves the entry's versions are the ones the plan describes (a
            // write or refresh racing the planning window skips caching).
            // Table-less statements (`select 1`, health probes) are not
            // cached: planning them is already cheap and they would churn
            // the LRU and the hit/miss counters for no measurable win.
            if versions_current(&tables) && !tables.is_empty() {
                // The result cache rides the same eligibility gate as the plan
                // cache, so a streamed result is captured only when a re-plan
                // would also have cached (and thus been version-invalidated).
                sink = make_sink(schema.clone(), tables.clone());
                self.cache.insert(key.clone(), Arc::new(optimized), tables);
            }
        }
        respond(
            plan,
            schema,
            state.task_ctx(),
            client,
            record_stages,
            total,
            sink,
        )
        .await
    }
}

/// Execute `plan` and encode rows for the wire. Streaming (identical shape
/// to arrow-pg's `encode_dataframe`) in normal operation; collect-then-
/// encode when `ICEGRES_QUERY_TIMING=1` so per-stage timings can be logged
/// (same diagnostic divergence as timing.rs).
async fn respond(
    plan: Arc<dyn ExecutionPlan>,
    schema: ArrowSchemaRef,
    task_ctx: Arc<TaskContext>,
    client: &mut (dyn ClientInfo + Send + Sync),
    record_stages: bool,
    total: Instant,
    populate: Option<PopulateSink>,
) -> PgWireResult<Response> {
    let format_options = Arc::new(FormatOptions::from_client_metadata(client.metadata()));
    let fields = Arc::new(arrow_schema_to_pg_fields(
        &schema,
        &Format::UnifiedText,
        Some(format_options),
    )?);
    if record_stages {
        let t = Instant::now();
        let batches = datafusion::physical_plan::collect(plan, task_ctx)
            .await
            .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
        timing::record("execute_collect", t.elapsed());
        let t = Instant::now();
        let mut rows: Vec<PgWireResult<DataRow>> = Vec::new();
        for batch in batches {
            rows.extend(encode_recordbatch(fields.clone(), batch));
        }
        timing::record("encode", t.elapsed());
        timing::record("total", total.elapsed());
        return Ok(Response::Query(QueryResponse::new(
            fields,
            futures::stream::iter(rows),
        )));
    }
    let stream = execute_stream(plan, task_ctx).map_err(|e| PgWireError::ApiError(Box::new(e)))?;
    // Tee the executing stream into the result cache when the statement is
    // cacheable and the cache is enabled; otherwise pass it through untouched.
    let raw: Pin<Box<dyn Stream<Item = datafusion::error::Result<RecordBatch>> + Send>> =
        match populate {
            Some(sink) if sink.cache.is_enabled() => Box::pin(CachingTee {
                inner: stream,
                acc: Vec::new(),
                bytes: 0,
                cap: sink.cache.per_result_cap,
                poisoned: false,
                inserted: false,
                sink,
            }),
            _ => Box::pin(stream),
        };
    let fields_ref = fields.clone();
    let pg_row_stream = raw
        .map(move |batch| {
            let rows: Box<dyn Iterator<Item = PgWireResult<DataRow>> + Send + Sync> = match batch {
                Ok(batch) => encode_recordbatch(fields_ref.clone(), batch),
                Err(e) => Box::new(std::iter::once(Err(PgWireError::ApiError(e.into())))),
            };
            futures::stream::iter(rows)
        })
        .flatten();
    Ok(Response::Query(QueryResponse::new(fields, pg_row_stream)))
}

#[async_trait]
impl QueryHook for PlanCacheHook {
    async fn handle_simple_query(
        &self,
        statement: &SqlStatement,
        session_context: &SessionContext,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        if self.cache.capacity == 0 || !matches!(statement, SqlStatement::Query(_)) {
            return None;
        }
        Some(self.run(statement, session_context, client).await)
    }

    async fn handle_extended_parse_query(
        &self,
        _sql: &SqlStatement,
        _session_context: &SessionContext,
        _client: &(dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<LogicalPlan>> {
        // Upstream already caches the prepared statement's logical plan;
        // physical plans cannot be reused across parameter values.
        None
    }

    async fn handle_extended_query(
        &self,
        _statement: &SqlStatement,
        _logical_plan: &LogicalPlan,
        _params: &ParamValues,
        _session_context: &SessionContext,
        _client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;

    fn key(sql: &str, schema: &str) -> PlanKey {
        PlanKey {
            catalog: "icegres".into(),
            schema: schema.into(),
            timezone: "utc".into(),
            planning: 0,
            sql: sql.into(),
        }
    }

    fn dummy_plan() -> Arc<LogicalPlan> {
        Arc::new(
            datafusion::logical_expr::LogicalPlanBuilder::empty(false)
                .build()
                .unwrap(),
        )
    }

    /// Lookups in these unit tests validate versions through the injected
    /// resolver only (the plans scan no table).
    fn lookup(
        cache: &PlanCache,
        key: &PlanKey,
        resolve: impl Fn(&str) -> Option<MetadataVersion>,
    ) -> Option<CachedPlan> {
        cache.lookup_with(key, resolve, |_, _| true)
    }

    #[test]
    fn hit_and_miss_on_statement_fingerprint_and_session_state() {
        let cache = PlanCache::new(8);
        let version: MetadataVersion = (Some("v1".into()), Some(1));
        cache.insert(
            key("select * from t where id = 5", "demo"),
            dummy_plan(),
            vec![("demo\u{1f}t".into(), version.clone())],
        );
        let resolve = |k: &str| (k == "demo\u{1f}t").then(|| version.clone());
        // Same fingerprint + same session state: hit.
        assert!(lookup(
            &cache,
            &key("select * from t where id = 5", "demo"),
            resolve
        )
        .is_some());
        // Different literal (different fingerprint): miss.
        assert!(lookup(
            &cache,
            &key("select * from t where id = 6", "demo"),
            resolve
        )
        .is_none());
        // Same SQL, different search path: miss (resolves other tables).
        assert!(lookup(
            &cache,
            &key("select * from t where id = 5", "other"),
            resolve
        )
        .is_none());
    }

    #[test]
    fn snapshot_bump_invalidates_and_evicts_the_entry() {
        let cache = PlanCache::new(8);
        let v1: MetadataVersion = (Some("v1".into()), Some(1));
        let v2: MetadataVersion = (Some("v2".into()), Some(2));
        let k = key("select count(*) from t", "demo");
        cache.insert(k.clone(), dummy_plan(), vec![("demo\u{1f}t".into(), v1)]);
        // Table committed → current version moved to v2: entry invalid AND
        // removed, so the next miss re-inserts the fresh plan.
        assert!(lookup(&cache, &k, |_| Some(v2.clone())).is_none());
        assert_eq!(cache.len(), 0);
        // Table dropped (deregistered from the freshness registry): miss.
        let v1: MetadataVersion = (Some("v1".into()), Some(1));
        cache.insert(k.clone(), dummy_plan(), vec![("demo\u{1f}t".into(), v1)]);
        assert!(lookup(&cache, &k, |_| None).is_none());
    }

    #[test]
    fn lru_stays_bounded_and_evicts_least_recently_used() {
        let cache = PlanCache::new(4);
        for i in 0..10 {
            cache.insert(key(&format!("select {i}"), "demo"), dummy_plan(), vec![]);
        }
        assert_eq!(cache.len(), 4);
        // The four newest survive; older ones were evicted.
        let hit = |sql: &str| lookup(&cache, &key(sql, "demo"), |_| None).is_some();
        assert!(hit("select 9") && hit("select 6"));
        assert!(!hit("select 0") && !hit("select 5"));
    }

    #[test]
    fn a_stale_provider_handle_in_the_plan_is_a_miss_and_drops_the_entry() {
        let cache = PlanCache::new(8);
        let v1: MetadataVersion = (Some("v1".into()), Some(1));
        let k = key("select * from t", "demo");
        cache.insert(
            k.clone(),
            dummy_plan(),
            vec![("demo\u{1f}t".into(), v1.clone())],
        );
        // The registry still says v1, but the plan's own provider handle is
        // no longer the live one: miss, and the entry is dropped.
        assert!(cache
            .lookup_with(&k, |_| Some(v1.clone()), |_, _| false)
            .is_none());
        assert_eq!(cache.len(), 0);
    }

    #[tokio::test]
    async fn optimizer_and_parser_settings_are_part_of_the_key() {
        let ctx = SessionContext::new();
        let before = PlanKey::from_state(&ctx.state(), "select 1".into());
        assert_eq!(before, PlanKey::from_state(&ctx.state(), "select 1".into()));
        for set in [
            "set datafusion.optimizer.prefer_hash_join = false",
            "set datafusion.sql_parser.enable_ident_normalization = false",
        ] {
            let key_before = PlanKey::from_state(&ctx.state(), "select 1".into());
            ctx.sql(set).await.unwrap().collect().await.unwrap();
            assert_ne!(
                key_before,
                PlanKey::from_state(&ctx.state(), "select 1".into()),
                "{set} must change the key"
            );
        }
    }

    fn result_schema() -> ArrowSchemaRef {
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]))
    }
    fn result_batch(rows: usize) -> RecordBatch {
        RecordBatch::try_new(
            result_schema(),
            vec![Arc::new(Int64Array::from(
                (0..rows as i64).collect::<Vec<_>>(),
            ))],
        )
        .unwrap()
    }

    #[test]
    fn result_cache_hit_then_version_bump_evicts_and_reclaims_bytes() {
        let cache = ResultCache::with_budget(1 << 20);
        let b = result_batch(100);
        let bytes = b.get_array_memory_size();
        let v1: MetadataVersion = (Some("v1".into()), Some(1));
        let v2: MetadataVersion = (Some("v2".into()), Some(2));
        let k = key("select * from t", "demo");
        cache.insert(
            k.clone(),
            vec![b],
            result_schema(),
            vec![("demo\u{1f}t".into(), v1.clone())],
            bytes,
        );
        assert_eq!(cache.entry_count(), 1);
        // Same version: hit, returns the cached batches.
        let hit = cache.lookup_with(&k, |_| Some(v1.clone()));
        assert!(hit.is_some());
        assert_eq!(hit.unwrap().0.len(), 1);
        // Version bumped (a commit): miss, entry evicted, bytes reclaimed.
        assert!(cache.lookup_with(&k, |_| Some(v2.clone())).is_none());
        assert_eq!(cache.entry_count(), 0);
        assert_eq!(cache.total_bytes(), 0);
    }

    #[test]
    fn result_cache_rejects_oversized_untabled_and_empty() {
        let cache = ResultCache::with_budget(1000); // per-result cap = 250
        let k = key("select * from t", "demo");
        let tbl = vec![("demo\u{1f}t".into(), (Some("v1".into()), Some(1)))];
        // Oversized (bytes > per-result cap): not cached.
        cache.insert(
            k.clone(),
            vec![result_batch(1)],
            result_schema(),
            tbl.clone(),
            9999,
        );
        assert_eq!(cache.entry_count(), 0);
        // Table-less statement: not cached (nothing to invalidate against).
        cache.insert(
            k.clone(),
            vec![result_batch(1)],
            result_schema(),
            vec![],
            100,
        );
        assert_eq!(cache.entry_count(), 0);
        // Empty result (0 bytes): not cached.
        cache.insert(k, vec![], result_schema(), tbl, 0);
        assert_eq!(cache.entry_count(), 0);
    }

    #[test]
    fn result_cache_evicts_lru_to_stay_within_byte_budget() {
        let cache = ResultCache::with_budget(300); // per-result cap 75; entries 60 B
        let cur = |_: &str| Some((Some("v1".into()), Some(1)));
        for i in 0..10 {
            cache.insert(
                key(&format!("select {i}"), "demo"),
                vec![result_batch(1)],
                result_schema(),
                vec![(format!("demo\u{1f}t{i}"), (Some("v1".into()), Some(1)))],
                60,
            );
        }
        assert!(cache.total_bytes() <= 300);
        assert_eq!(cache.entry_count(), 5); // 300 / 60
        assert!(cache.lookup_with(&key("select 9", "demo"), cur).is_some());
        assert!(cache.lookup_with(&key("select 0", "demo"), cur).is_none());
    }

    async fn ctx_with_memtable() -> SessionContext {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1i64, 2, 3]))],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        ctx.register_table("t", Arc::new(table)).unwrap();
        ctx
    }

    #[tokio::test]
    async fn plan_key_and_planning_share_one_state_snapshot() {
        // F2 contract, asserted by construction/API: `run` takes ONE
        // SessionState snapshot and derives BOTH the cache key and the plan
        // from it, so a concurrent global SET between the two cannot file a
        // plan under the wrong schema key. This test replays the race
        // against the same API: snapshot, then mutate the shared context,
        // then show the snapshot still keys AND plans under its own
        // (pre-SET) schema while the mutated context does neither.
        let ctx = ctx_with_memtable().await; // registers `t` under `public`
        let state = ctx.state();
        let key = PlanKey::from_state(&state, "select id from t".into());
        assert_eq!(key.schema, "public");

        // A racing SET on the process-shared context AFTER the snapshot.
        ctx.sql("set datafusion.catalog.default_schema = 'elsewhere'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // A fresh snapshot now keys differently …
        let key_after = PlanKey::from_state(&ctx.state(), "select id from t".into());
        assert_eq!(key_after.schema, "elsewhere");
        assert_ne!(key.schema, key_after.schema);
        // … and no longer resolves `t` (proving planning follows the state
        // the key describes) …
        assert!(
            ctx.state()
                .create_logical_plan("select id from t")
                .await
                .is_err(),
            "the mutated context must not resolve t under schema 'elsewhere'"
        );
        // … while the captured snapshot still plans under exactly the
        // schema its key records: key and plan cannot diverge.
        assert!(state.create_logical_plan("select id from t").await.is_ok());
    }

    #[tokio::test]
    async fn analyze_rejects_non_caching_table_providers() {
        // A MemTable stands in for every non-CachingTableProvider source
        // (pg_catalog, metadata `$` tables, time-travel pins, buffered
        // overlays surface the same way): not cacheable.
        let ctx = ctx_with_memtable().await;
        let plan = ctx
            .sql("select id from t where id = 1")
            .await
            .unwrap()
            .into_parts()
            .1;
        assert_eq!(analyze(&plan), Err(Uncacheable::IneligibleTable));
    }

    #[tokio::test]
    async fn analyze_rejects_non_immutable_expressions() {
        let ctx = SessionContext::new();
        for sql in ["select now()", "select random()", "select current_date"] {
            let plan = ctx.sql(sql).await.unwrap().into_parts().1;
            assert_eq!(
                analyze(&plan),
                Err(Uncacheable::NonImmutableExpr),
                "{sql} must not be cacheable"
            );
        }
    }

    #[tokio::test]
    async fn analyze_rejects_non_immutable_exprs_inside_subqueries() {
        let ctx = ctx_with_memtable().await;
        let plan = ctx
            .sql("select id from t where id in (select cast(random() * 3 as bigint))")
            .await
            .unwrap()
            .into_parts()
            .1;
        assert!(analyze(&plan).is_err());
    }

    #[tokio::test]
    async fn analyze_accepts_tableless_immutable_statements() {
        let ctx = SessionContext::new();
        let plan = ctx.sql("select 1 + 1").await.unwrap().into_parts().1;
        assert_eq!(analyze(&plan), Ok(vec![]));
    }

    #[tokio::test]
    async fn a_cached_logical_plan_re_plans_for_every_execution() {
        // A multi-partition aggregate (RepartitionExec: channels consumed by
        // the first execution) and a recursive CTE (a work table shared
        // across nodes): both are physical-plan state the cache must never
        // replay. Optimizing once and physical-planning per execution — the
        // hit path — returns the same rows every time.
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1i64, 2, 3, 4]))],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        ctx.register_table("t", Arc::new(table)).unwrap();
        for (sql, expected) in [
            ("select id % 2 as k, count(*) from t group by k", 2),
            (
                "with recursive r as (select max(id) as n from t \
                 union all select n - 1 from r where n > 1) select n from r",
                4,
            ),
        ] {
            let state = ctx.state();
            let optimized = state
                .optimize(&state.create_logical_plan(sql).await.unwrap())
                .unwrap();
            for _ in 0..3 {
                let plan = physical_plan(&state, &optimized).await.unwrap();
                let batches = datafusion::physical_plan::collect(plan, state.task_ctx())
                    .await
                    .unwrap();
                let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                assert_eq!(rows, expected, "{sql}");
            }
        }
    }
}

#[cfg(test)]
#[path = "plancache_tests.rs"]
pub(crate) mod reexecution_tests;
