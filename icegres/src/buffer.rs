//! Moonlink-style buffered write mode (`--write-buffer-ms N`, opt-in).
//!
//! With `N > 0`, autocommit INSERTs acknowledge after appending their rows
//! to an in-memory per-table buffer; a background task group-commits the
//! buffer to Iceberg every `N` ms (or earlier when the row threshold
//! [`max_rows`](WriteBuffer) is hit). Every read on THIS server unions the
//! committed table scan with the buffer (the Moonlink union-read pattern —
//! see [`overlay`](WriteBuffer::overlay) and `cache.rs`), so
//! read-your-writes holds locally and cross-connection freshness on the
//! same server is instant.
//!
//! # Semantics (explicit and default-safe)
//!
//! * **Default OFF (`--write-buffer-ms 0`)**: current fully-synchronous
//!   semantics, byte-for-byte unchanged — every INSERT is an Iceberg commit
//!   before the ack.
//! * **Durability trade (why the default is 0)**: an acked-but-unflushed
//!   INSERT lives only in this process's memory. An UNCLEAN kill loses up
//!   to `N` ms of acked writes (plus whatever a slow/failing catalog delays
//!   past the cadence). `main.rs` prints a WARN at startup when the mode is
//!   enabled. Rows the flusher HAS committed are exactly as durable as any
//!   synchronous write.
//! * **Durable tail (`--tail-dir`, opt-in, closes the unclean-kill window)**:
//!   with a [`TailStore`] attached, every buffered INSERT is fsync'd to a
//!   per-table WAL BEFORE its ack (a tail failure is the statement's error —
//!   no silent downgrade), replayed into `pending` on the next boot, and
//!   truncated when the flush commit lands. One STATEMENT is one tail frame
//!   (all its batches in a single fsync'd append), so a failed statement can
//!   never leave a replayable partial prefix. Each flush commit records the
//!   highest drained tail sequence as a table property namespaced by the
//!   tail's persistent identity (`icegres.tail-seq.<tail-id>`, see
//!   [`TAIL_SEQ_PROPERTY_PREFIX`](crate::tail::TAIL_SEQ_PROPERTY_PREFIX)) in
//!   the SAME atomic commit, plus a best-effort local sidecar; boot replay
//!   drops frames at or below `max(property, sidecar)` — exactly-once across
//!   crashes, reconcilable from the lake alone even when a foreign writer
//!   drops the property. Honest scope: durability is this NODE's disk, not
//!   node-loss durability (see `tail.rs`). Tail appends are STAGED (frame
//!   written, sequence assigned) and the flush snapshot taken under the
//!   buffer lock, so per-table pending order == tail sequence order and
//!   `tail_high` is exact for any snapshot — the invariant the watermark
//!   depends on; the durability WAIT (fsync / round trip) runs after the
//!   lock drops, so concurrent statements coalesce into the local WAL's
//!   group fsync instead of serializing behind one another (tail.rs,
//!   "Group fsync"). A statement that fails at the WAIT stage errors AND
//!   its routed rows are removed from the window (exact failure; see
//!   [`BufferState::unroute_failed`]) unless a flush snapshot claimed them
//!   first — that narrow window keeps the old disclosed ambiguity and
//!   WARNs loudly. During the staging window the rows are transiently
//!   visible to same-server union reads (acceptable for buffered mode —
//!   its reads are already ahead of the lake by design).
//! * **Cross-SERVER freshness = commit cadence**: other icegres computes
//!   (and any external Iceberg reader) see buffered rows only once the
//!   flusher commits them — at most ~`N` ms after the ack. Only reads on
//!   the buffering server itself get the instant union view.
//! * **Group commit**: one flush = ONE Iceberg snapshot per table for every
//!   row buffered since the last flush (metadata pressure is 1 snapshot per
//!   `N` ms per table instead of 1 per INSERT).
//! * **Ordering fences**: statements whose semantics depend on committed
//!   state — autocommit UPDATE/DELETE, `BEGIN` (transactions pin
//!   snapshots), PK-enforced INSERT, and any DDL — force a synchronous
//!   flush FIRST, then run on their normal path. So `INSERT ...; UPDATE
//!   ...` on one connection behaves exactly as in synchronous mode, just
//!   with the INSERT's commit deferred to the fence.
//! * **Time travel excluded by design**: `table@snapshot` reads are
//!   point-in-time views of committed history and never see the buffer.
//! * **Keyed tail upserts (Phase 2, docs/sota-roadmap.md §4)**: a table
//!   with `icegres.primary-key` + `icegres.tail-upsert = "true"` (and a
//!   durable tail attached) additionally acks exact-PK-equality autocommit
//!   UPDATE/DELETE from the tail instead of fencing: the statement resolves
//!   the key's current row through the union view, fsyncs ONE keyed frame,
//!   and records the op in a per-table keyed map (per-key last-writer-wins
//!   within the window). **Tail sequence order is the total order for a
//!   key**: a plain INSERT on a keyed-activated table routes each row whose
//!   key currently has a keyed-map entry into a NEWER upsert entry (live
//!   path and boot replay run the SAME routing inside
//!   [`BufferState::append`]), so a delete-then-reinsert of one key in one
//!   window leaves the row present with the inserted values. The flusher
//!   coalesces the map into the SAME window commit as pending inserts
//!   (`[Append(pending), Delete(keys), Append(replacements)]` — pending
//!   appends fold through the later delete, and by the routing above such
//!   an append is always OLDER than the keyed op that folds it away), and
//!   the overlay gains key suppression: committed rows and older buffered
//!   layers whose key has a newer keyed op are hidden (cache.rs applies the
//!   committed-side filter via `KeySuppressExec`). Anything not exactly
//!   keyed-shaped falls back to the fence path — which, on a
//!   keyed-activated table, runs its flush + synchronous execution under
//!   the SAME per-table keyed-serial lock a keyed read-modify-write holds
//!   across its union-read → tail-frame window (and an explicit-txn COMMIT
//!   touching keyed-activated tables acquires those locks in sorted ident
//!   order), so a committed synchronous write can never be clobbered by a
//!   keyed statement's stale full-row image. Lock ORDER (deadlock-critical):
//!   keyed-serial → `flush_lock` → the tables mutex; a keyed-serial lock is
//!   never acquired while holding either of the others.
//!
//! # Union-read correctness (no duplicates, no lost rows)
//!
//! The hazard in any union-read design is the flush race: a scan must see
//! each buffered row EXACTLY once, whether the flusher is idle, mid-commit,
//! or just finished. The protocol here:
//!
//! 1. Buffered rows live in `pending` (no snapshot tag).
//! 2. The flusher PREPARES the commit (data files + manifest staged, new
//!    snapshot id `S` chosen), then — BEFORE posting to the catalog — moves
//!    the rows from `pending` to a `flushed(S)` generation.
//! 3. A scan first loads the table's current committed metadata, THEN takes
//!    the overlay under the buffer lock: all `pending` rows plus every
//!    `flushed(S)` generation whose `S` is NOT in that metadata
//!    (`snapshot_by_id(S).is_none()`).
//!
//! Whatever the interleaving, correctness holds: if the scan's metadata
//! predates commit `S`, the committed scan lacks the rows and the overlay
//! supplies them (as `pending` or as an unseen `flushed(S)`); if the
//! metadata includes `S`, the committed scan has the rows and the
//! `flushed(S)` generation is excluded. A failed/conflicted post moves the
//! generation back to the FRONT of `pending` (order preserved) and the
//! commit is retried from fresh metadata; `S` never enters the catalog, so
//! no scan could have excluded those rows. Flushed generations are garbage-
//! collected only once BOTH hold: (a) covering metadata has been OBSERVED
//! for the generation — a metadata load provably containing its commit
//! reached this server (a scan's overlay exclusion, or the flusher's fresh
//! per-attempt load; see [`FlushedGen::observed`]) — and (b) the generation
//! is older than [`FLUSHED_GC`]. Age alone is NOT sufficient: in freshness
//! mode a catalog outage keeps serving the last PRE-commit snapshot
//! (stale-serve default, `ICEGRES_STALE_READ_ON_CATALOG_ERROR`), and
//! age-only GC would make committed rows VANISH from union reads mid-outage
//! (non-monotonic reads). Once covering metadata HAS been observed, the age
//! condition suffices: the freshness cache never regresses to older
//! metadata, every in-flight scan that loaded pre-`S` metadata has long
//! since taken its overlay (the load and the overlay take are adjacent
//! awaits in one scan call), and any NEW scan's metadata contains `S`,
//! excluding the generation anyway. Buffer memory is therefore bounded by
//! rows inserted in the last `FLUSHED_GC` window while the catalog is
//! healthy, and by rows inserted since the outage began while it is not
//! (mirroring the durable tail's own documented outage growth).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context as _, Result};
use arrow::array::{ArrayData, BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use arrow::datatypes::SchemaRef as ArrowSchemaRef;
use async_trait::async_trait;
use datafusion::common::ParamValues;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::Statement;
use datafusion_postgres::pgwire::api::results::{Response, Tag};
use datafusion_postgres::pgwire::api::ClientInfo;
use datafusion_postgres::pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use datafusion_postgres::QueryHook;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::TableMetadata;
use iceberg::{Catalog, TableIdent};

use crate::dml;
use crate::keyed;
use crate::overwrite::{
    align_batch, apply_dml_to_batches, pk_columns_of, pk_columns_of_metadata, prepare_commit,
    quote_ident, same_fence, CommitOutcome, CommitUnknown, DmlKind, DmlStatement, OverwriteEngine,
    PreparedCommit, Settled, TableOp, MAX_COMMIT_ATTEMPTS,
};
use crate::tail::{
    drop_stale_frames, effective_watermark, parse_watermark_property, TailOp, TailOpKind, TailStore,
};
use crate::txn::{insert_target, plan_insert_rows, TxnRegistry};

/// Flush early once a table has this many pending buffered rows. This is a
/// scheduling threshold; the independent byte budget bounds admission.
/// Overridable via `ICEGRES_WRITE_BUFFER_MAX_ROWS`.
const DEFAULT_MAX_ROWS: usize = 50_000;

/// Includes pending writes, in-flight flush snapshots, failed-write undo and
/// retained committed generations. Query/IPC temporaries and the durable log
/// need separate limits. Zero is deliberately not an unbounded opt-out.
const DEFAULT_MAX_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug)]
struct BufferCapacityError {
    requested: usize,
    used: usize,
    limit: usize,
}

impl std::fmt::Display for BufferCapacityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "write buffer capacity exceeded: {} bytes requested, {} bytes retained, \
             {} byte limit (ICEGRES_WRITE_BUFFER_MAX_BYTES); no tail append was made \
             for this request; retry after buffered generations drain",
            self.requested, self.used, self.limit
        )
    }
}

impl std::error::Error for BufferCapacityError {}

#[derive(Debug)]
struct WriteBudget {
    limit: usize,
    used: AtomicUsize,
}

impl Default for WriteBudget {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_BYTES)
    }
}

impl WriteBudget {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            used: AtomicUsize::new(0),
        }
    }

    fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Arc<WriteReservation>> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|sum| *sum <= self.limit)
            })
            .map_err(|used| BufferCapacityError {
                requested: bytes,
                used,
                limit: self.limit,
            })?;
        Ok(Arc::new(WriteReservation {
            budget: self.clone(),
            bytes,
        }))
    }
}

/// Shared by every buffer owner of one admitted statement. Moving data from
/// pending into a flush or restoring a failed flush transfers this charge;
/// cancellation/drop cannot release it while another owner still retains it.
#[derive(Debug)]
struct WriteReservation {
    budget: Arc<WriteBudget>,
    bytes: usize,
}

impl Drop for WriteReservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

fn buffer_limit(raw: Option<&str>) -> Result<usize> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_MAX_BYTES);
    };
    let limit = raw
        .trim()
        .parse::<usize>()
        .context("ICEGRES_WRITE_BUFFER_MAX_BYTES must be a positive byte count")?;
    anyhow::ensure!(limit > 0, "ICEGRES_WRITE_BUFFER_MAX_BYTES must be positive");
    Ok(limit)
}

/// Charge retained backing allocations rather than logical row width: a
/// one-row Arrow slice can retain a much larger input allocation. Deduplicate
/// buffers within one statement, including routed row slices, but never
/// assume sharing across independently admitted statements.
#[derive(Default)]
struct WriteFootprint {
    allocations: HashMap<usize, usize>,
    overhead: usize,
}

impl WriteFootprint {
    fn add_bytes(&mut self, bytes: usize) -> Result<()> {
        self.overhead = self
            .overhead
            .checked_add(bytes)
            .context("write buffer byte accounting overflow")?;
        Ok(())
    }

    fn buffer(&mut self, buffer: &arrow::buffer::Buffer) -> Result<()> {
        let bytes = buffer.capacity().max(
            buffer
                .ptr_offset()
                .checked_add(buffer.len())
                .context("write buffer allocation size overflow")?,
        );
        self.allocations
            .entry(buffer.data_ptr().as_ptr() as usize)
            .and_modify(|previous| *previous = (*previous).max(bytes))
            .or_insert(bytes);
        Ok(())
    }

    fn array(&mut self, data: &ArrayData) -> Result<()> {
        self.add_bytes(std::mem::size_of::<ArrayData>())?;
        for buffer in data.buffers() {
            self.add_bytes(std::mem::size_of::<arrow::buffer::Buffer>())?;
            self.buffer(buffer)?;
        }
        if let Some(nulls) = data.nulls() {
            self.buffer(nulls.buffer())?;
        }
        for child in data.child_data() {
            self.array(child)?;
        }
        Ok(())
    }

    fn batch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.add_bytes(std::mem::size_of::<RecordBatch>())?;
        for column in batch.columns() {
            self.array(&column.to_data())?;
        }
        Ok(())
    }

    fn total(self) -> Result<usize> {
        self.allocations
            .values()
            .try_fold(self.overhead, |sum, bytes| {
                sum.checked_add(*bytes)
                    .context("write buffer byte accounting overflow")
            })
    }
}

fn buffer_error(error: &anyhow::Error) -> PgWireError {
    if error.downcast_ref::<BufferCapacityError>().is_some() {
        PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            "53200".to_string(),
            format!("{error:#}"),
        )))
    } else {
        dml::engine_error(error)
    }
}

/// How many times a flush reads the table history to settle a buffered
/// commit whose outcome came back unknown, before it gives up for this
/// tick (later ticks try again, once each).
const SETTLE_ATTEMPTS: u32 = 3;

/// The first pause between settle attempts; it doubles each time.
const SETTLE_DELAY: Duration = Duration::from_millis(200);

/// How long a rebase of an unsettled commit waits for its table load.
const SETTLE_LOAD_TIMEOUT: Duration = Duration::from_secs(5);

/// The most requests one unsettled generation may have in flight (the
/// original plus its rebases onto newer schemas or specs). Past this the
/// generation stays unknown rather than posting yet another copy.
const MAX_SETTLE_CANDIDATES: usize = 4;

/// Retain committed `flushed(S)` generations at least this long before
/// garbage collection. The age is the SECONDARY condition: a generation is
/// GC'd only once covering metadata has been observed for it AND it is
/// older than this (see the union-read correctness protocol in the module
/// docs and [`flushed_gen_expired`]).
const FLUSHED_GC: Duration = Duration::from_secs(30);

/// What a buffered keyed op does to its key (Phase 2, keyed tail upserts).
#[derive(Clone)]
pub(crate) enum KeyedKind {
    /// The key's full replacement row (one row, canonical schema).
    Upsert(RecordBatch),
    /// The key is deleted.
    Delete,
}

/// One buffered keyed op: the key's PK values (one-row batch of the PK
/// columns in canonical types — the flusher's SQL-literal source and the
/// tail delete payload) plus what happens to the key.
#[derive(Clone)]
pub(crate) struct KeyedOp {
    key_row: RecordBatch,
    kind: KeyedKind,
    /// The op's durable-tail sequence (`None` only when no tail is attached
    /// — pure in-memory mode, where the open tail API is unavailable
    /// anyway). Retained so TailSnapshot/TailSubscribe (tailapi.rs) can
    /// serve the per-op seq the property-watermark exclusion rule needs;
    /// pure bookkeeping — no tail or flush semantics read it.
    seq: Option<u64>,
    _reservation: Option<Arc<WriteReservation>>,
}

/// A keyed map entry: the op plus a per-table monotonic stamp. The stamp is
/// what makes flush snapshots drain EXACTLY what they committed — a key
/// overwritten after the snapshot keeps its newer entry pending
/// (last-writer-wins), and a conflicted flush merges back without ever
/// clobbering a later write.
struct KeyedEntry {
    stamp: u64,
    op: KeyedOp,
}

/// Per-table keyed state (present once the first keyed op lands).
struct KeyedState {
    /// The declared `icegres.primary-key` columns (canonical names).
    pk_cols: Vec<String>,
    /// Encoded PK -> latest op (per-key last-writer-wins within the window).
    /// ahash (randomized seed) rather than SipHash: these keys are client-
    /// supplied PK bytes hashed on every keyed write, and the seed keeps the
    /// map collision-attack resistant on a server.
    entries: ahash::AHashMap<Vec<u8>, KeyedEntry>,
    next_stamp: u64,
    /// Stamps BELOW this were taken by a flush snapshot (every snapshot
    /// covers the whole live map, so this is simply `next_stamp` at the
    /// last snapshot). A claimed stamp belongs to an in-flight (or
    /// completed) commit — a failing statement may no longer unroute it
    /// (see [`BufferState::unroute_failed`]).
    claimed_below: u64,
}

/// How a flushed generation's commit is recognizable in scan metadata —
/// the overlay excludes the generation exactly when the metadata a scan
/// just loaded provably contains its rows.
#[derive(Clone, Copy, PartialEq, Debug)]
enum GenCommit {
    /// The normal case: the generation was committed as this snapshot id;
    /// metadata containing the snapshot contains the rows.
    Snapshot(i64),
    /// The prepare-time already-committed guard's case (an earlier
    /// AMBIGUOUS flush of these rows actually landed, snapshot id unknown):
    /// the rows are committed at-or-before tail watermark `mark`, so
    /// metadata whose OWN tail watermark property is `>= mark` contains
    /// them — exact, with no snapshot-id guess that could postdate the
    /// real commit and double-count rows for scans of intermediate
    /// snapshots.
    CoveredByWatermark(u64),
}

/// One committed-but-possibly-not-yet-observed flush generation.
struct FlushedGen {
    commit: GenCommit,
    /// The committed append batches WITH their per-statement tail sequences
    /// (`None` without a tail) — seqs are retained purely for the open tail
    /// API (tailapi.rs) / peer-overlay exclusion rule.
    batches: Vec<(Option<u64>, RecordBatch)>,
    append_reservations: Vec<Option<Arc<WriteReservation>>>,
    /// The keyed ops this generation committed (key, stamp, op) — scans
    /// whose metadata predates the commit still need their suppression and
    /// upsert rows; a conflicted post merges them back stamp-aware.
    keyed: Vec<(Vec<u8>, u64, KeyedOp)>,
    committed_at: Instant,
    /// Whether a metadata load CONTAINING this generation's commit has been
    /// observed on this server — set when a real scan's overlay excludes
    /// the generation ([`BufferState::overlay_with`]) or the flusher's
    /// fresh per-attempt load proves containment
    /// ([`BufferState::note_observed`]). GC gate: an UNOBSERVED generation
    /// is never GC'd regardless of age — in freshness mode the stale-serve
    /// default keeps serving pre-commit metadata through a catalog outage,
    /// and dropping the generation would make its committed rows vanish
    /// from union reads (non-monotonic).
    observed: bool,
}

/// One pending append batch. `id` ties the batch to the statement that
/// routed it (the wait-failure unroute, [`BufferState::unroute_failed`]);
/// `claimed` is set the moment a flush snapshot takes the batch — a
/// claimed batch belongs to an in-flight (or completed) commit and may no
/// longer be removed by its failing statement, only drained/moved by the
/// flush bookkeeping. Because every snapshot claims the WHOLE pending vec
/// and new batches append behind it, claimed batches always form a prefix
/// — which is what keeps the flush's `drain(..n_batches)` positional
/// accounting exact in the presence of unroutes (they only ever remove
/// unclaimed batches, i.e. batches strictly behind any claimed prefix).
struct PendingBatch {
    id: u64,
    claimed: bool,
    /// The routing statement's tail sequence (`None` without a tail);
    /// bookkeeping for the open tail API only — see [`KeyedOp::seq`].
    seq: Option<u64>,
    batch: RecordBatch,
    reservation: Option<Arc<WriteReservation>>,
}

/// Per-table buffer state.
struct TableBuf {
    /// Canonical (field-id annotated) Arrow schema every buffered batch is
    /// aligned to — identical to what the committed scan produces.
    schema: ArrowSchemaRef,
    /// Acked rows not yet handed to a catalog commit, in insert order.
    pending: Vec<PendingBatch>,
    pending_rows: usize,
    /// Monotonic id source for [`PendingBatch::id`].
    next_batch_id: u64,
    /// Keyed tail ops of the current window (Phase 2); `None` until the
    /// first keyed op touches the table.
    keyed: Option<KeyedState>,
    /// Committed generations kept until every scan can see them (GC'd).
    flushed: Vec<FlushedGen>,
    /// Highest durable-tail sequence reflected in this buffer (None when no
    /// tail is attached). Because tail appends happen under the same lock
    /// that orders `pending`, this is exactly the max sequence of any
    /// pending-snapshot taken now — the flush commit's watermark.
    tail_high: Option<u64>,
    /// Sequences staged onto the tail whose durability wait has NOT yet
    /// succeeded (F4). Inserted at staging under this lock, removed by
    /// [`BufferState::note_durable`] after the wait succeeds or by
    /// [`BufferState::unroute_failed`]'s exact-removal path. The open tail
    /// API ([`BufferState::tail_snapshot`]) serves ONLY ops outside this
    /// set — a snapshot/backfill must never ship a row whose statement may
    /// still error (union reads on THIS server self-correct via unroute;
    /// a remote mirror has no unroute and would serve the phantom row
    /// until the next flush of the table, or forever on an idle one). An
    /// AMBIGUOUS wait failure (flush claimed the rows first) leaves its
    /// seq here permanently: the op is never tail-served, and consumers
    /// pick it up from committed data once the covering flush lands.
    undurable: HashSet<u64>,
}

/// Keyed suppression a scan must apply to its committed data (and that the
/// overlay's own rows were already filtered by, layer-aware): every key
/// with a buffered update or delete hides its committed row.
pub struct OverlaySuppress {
    pub pk_cols: Vec<String>,
    pub keys: Arc<HashSet<Vec<u8>>>,
}

/// The overlay a scan must union with its committed data (see cache.rs).
/// `batches` are ready to serve as-is (keyed suppression between buffer
/// layers is already applied); `suppress` — when present — must additionally
/// filter the committed scan (cache.rs wraps it in a `KeySuppressExec`).
pub struct Overlay {
    pub schema: ArrowSchemaRef,
    pub batches: Vec<RecordBatch>,
    pub suppress: Option<OverlaySuppress>,
}

/// What a tail op does, as served by the open tail read API and consumed by
/// peer mirrors (tailapi.rs / peer.rs). `Watermark` is subscribe-only: a
/// heartbeat carrying the highest tail sequence provably stamped into a
/// committed `icegres.tail-seq.<id>` property.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TailEventKind {
    Append,
    Upsert,
    Delete,
    Watermark,
}

/// One un-GC'd tail op in a [`TailWindowSnapshot`]: its tail sequence, what
/// it does, and its payload — append/upsert rows are canonical-schema
/// batches, a delete's batch is the key's PK columns.
#[derive(Clone, Debug)]
pub struct TailItem {
    pub seq: u64,
    pub kind: TailEventKind,
    pub batch: RecordBatch,
    _reservation: Option<Arc<WriteReservation>>,
}

/// A consistent view of one table's tail window (ONE lock acquisition):
/// everything a remote consumer needs to reproduce this server's union-read
/// overlay against its own scan metadata (docs/open-tail-protocol.md).
#[derive(Debug)]
pub struct TailWindowSnapshot {
    /// Canonical (field-id annotated) Arrow schema of the table.
    pub schema: ArrowSchemaRef,
    /// The table's DECLARED `icegres.primary-key` columns (F1) — the key
    /// encoding for every keyed op on the stream. Empty ONLY when the
    /// table declares no primary key (keyed ops are then impossible; a
    /// consumer receiving one anyway must treat it as a protocol error).
    pub pk_cols: Vec<String>,
    /// The `TailSubscribe from_seq` resume cursor: the highest DURABLE tail
    /// sequence served by this snapshot (= the window head when no
    /// durability wait is in flight). Every op with seq <= high is IN
    /// `items`, committed at-or-below the stamped watermark, or (rare:
    /// out-of-order durability across concurrent statements) covered by
    /// the NEXT flush's watermark — see [`BufferState::tail_snapshot`].
    pub high: u64,
    /// The window's ops, sorted by seq.
    pub items: Vec<TailItem>,
}

/// One broadcast tail event (TailSubscribe). Published only AFTER the op's
/// durability wait succeeded — rows a failed statement unroutes are never
/// broadcast. `Watermark` events carry no batches.
#[derive(Clone)]
pub struct TailEvent {
    pub ident: TableIdent,
    pub seq: u64,
    pub kind: TailEventKind,
    pub batches: Vec<RecordBatch>,
    _reservation: Option<Arc<WriteReservation>>,
}

/// A consistent snapshot of one table's pending work (append prefix +
/// keyed ops + the tail watermark), taken under one lock acquisition.
struct PendingSnapshot {
    batches: Vec<RecordBatch>,
    n_batches: usize,
    /// `(key, stamp, op)` sorted by stamp (arrival order).
    keyed: Vec<(Vec<u8>, u64, KeyedOp)>,
    tail_mark: Option<u64>,
    append_reservations: Vec<Option<Arc<WriteReservation>>>,
}

impl PendingSnapshot {
    fn is_empty(&self) -> bool {
        self.n_batches == 0 && self.keyed.is_empty()
    }
}

/// The pure in-memory buffer bookkeeping — the union-read state machine
/// (pending rows, flushed-but-maybe-unobserved generations) with NO catalog
/// or engine dependency, so its correctness (the flush race is the one truly
/// subtle property here) is unit-testable offline. `WriteBuffer` owns one of
/// these and adds the catalog I/O (schema load, group commit) around it.
#[derive(Default)]
struct BufferState {
    tables: StdMutex<HashMap<TableIdent, TableBuf>>,
    budget: Arc<WriteBudget>,
    /// The DECLARED `icegres.primary-key` columns per table, recorded from
    /// every metadata load `note_activation` sees. The open tail API's
    /// wire header serves THIS declaration (F1) — never `entry.keyed`
    /// presence, which is empty after a clean-shutdown boot even though
    /// keyed ops remain possible (a consumer keyed off an empty header
    /// would silently drop later upserts/deletes). Leaf lock: never held
    /// while acquiring `tables` (and vice versa is fine — `tables` first).
    declared_pks: StdMutex<HashMap<TableIdent, Vec<String>>>,
}

impl BufferState {
    fn with_limit(limit: usize) -> Self {
        Self {
            budget: Arc::new(WriteBudget::new(limit)),
            ..Self::default()
        }
    }
    fn contains(&self, ident: &TableIdent) -> bool {
        self.tables
            .lock()
            .expect("write-buffer lock poisoned")
            .contains_key(ident)
    }

    /// Align `batches` to the table's canonical schema and append them to its
    /// pending buffer, creating the entry from `schema_if_first` on first
    /// touch. With a `tail`, the aligned batches are STAGED onto it (frame
    /// written, sequence assigned) under the buffer lock — a staging error
    /// leaves `pending` untouched and becomes the statement's error — then
    /// the durability wait ([`StagedAppend::wait_durable`], the fsync /
    /// round trip) runs AFTER the lock is dropped, so concurrent statements
    /// coalesce into the tail's group fsync instead of serializing behind
    /// one another. Nothing is ever acked from memory alone: this returns
    /// (and the caller acks) only after the wait succeeds. Staging + the
    /// window bookkeeping run under ONE lock acquisition, which keeps
    /// pending order == tail sequence order AND tail_high exact for any
    /// flush snapshot (the watermark invariant). Error-path semantics: a
    /// failure at the WAIT stage (a dying disk) errors the statement AND
    /// removes its routed rows from the window ([`unroute_failed`]
    /// (Self::unroute_failed)) — exact failure — UNLESS a flush snapshot
    /// already claimed them (narrow window: the failure is then AMBIGUOUS,
    /// the rows may still commit, this WARNs loudly with the tail sequence,
    /// and the statement fails with 40003 rather than XX000). During the
    /// staging window (between routing and the wait) the rows are
    /// transiently visible to same-server union reads —
    /// acceptable for buffered mode, whose reads are already ahead of the
    /// lake. The frame itself never replays and its sequence is never
    /// reused (tail.rs burned-sequence rule), so replay stays exact either
    /// way. `replay_seq` threads the ALREADY-durable frame sequence through
    /// boot replay (tail is `None` there) so per-batch seq bookkeeping stays
    /// exact for the open tail API. Returns `(rows_appended,
    /// pending_rows_total, published)` where `published` is the statement's
    /// `(seq, aligned batches)` for the tail-event broadcast (cheap `Arc`
    /// clones; `None` without a seq source).
    #[allow(clippy::type_complexity)]
    fn append(
        &self,
        ident: &TableIdent,
        schema_if_first: Option<ArrowSchemaRef>,
        batches: &[RecordBatch],
        tail: Option<&dyn TailStore>,
        replay_seq: Option<u64>,
    ) -> Result<(
        usize,
        usize,
        Option<(u64, Vec<RecordBatch>, Arc<WriteReservation>)>,
    )> {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        if !tables.contains_key(ident) {
            // Entries are never removed, so reaching here implies the caller
            // loaded the schema (a racing first insert may have won the entry,
            // in which case contains_key is now true and we skip this).
            let schema = schema_if_first
                .ok_or_else(|| anyhow!("write-buffer schema for {ident} disappeared"))?;
            tables.insert(
                ident.clone(),
                TableBuf {
                    schema,
                    pending: Vec::new(),
                    pending_rows: 0,
                    next_batch_id: 1,
                    keyed: None,
                    flushed: Vec::new(),
                    tail_high: None,
                    undurable: HashSet::new(),
                },
            );
        }
        let entry = tables.get_mut(ident).expect("just ensured present");
        // ICEGRES_QUERY_TIMING tail-ack budget: `buffer_append` = the whole
        // statement append (align + staged tail append + window bookkeeping
        // + the durability wait; the tail backend logs its own
        // encode/durability split), `buffer_route` = the in-memory
        // bookkeeping alone. One cached bool load when unset (timing.rs).
        let timing = crate::timing::enabled();
        let append_started = timing.then(std::time::Instant::now);
        // Validate under the same lock as first-touch schema installation.
        // Alignment must never relabel a stale field with a different ID.
        for batch in batches {
            crate::overwrite::ensure_write_schema(batch.schema().as_ref(), entry.schema.as_ref())?;
        }
        let aligned: Vec<RecordBatch> = batches
            .iter()
            .map(|b| align_batch(b, &entry.schema))
            .collect::<Result<_>>()?;
        let prepared = prepare_appends(entry, &aligned)?;
        let reservation = self
            .budget
            .reserve(append_footprint(&aligned, &prepared)?)?;
        let staged = match tail {
            // ONE frame for the whole statement (all batches, one fsync,
            // one sequence): all-or-nothing by construction — a staging
            // failure leaves NO frame (tail.rs rolls back partial bytes),
            // so rows of a failed statement can never replay. The frame
            // stays a plain Append even when rows are routed into upsert
            // entries below: boot replay pushes Append frames back through
            // THIS function in sequence order, so the same routing rebuilds
            // the identical split.
            Some(tail) if !aligned.is_empty() => {
                let staged = tail.append_staged(ident, TailOpKind::Append, &aligned)?;
                entry.tail_high = Some(staged.seq());
                // F4: not tail-servable until the wait succeeds.
                entry.undurable.insert(staged.seq());
                Some(staged)
            }
            _ => None,
        };
        let rows: usize = aligned.iter().map(|b| b.num_rows()).sum();
        // The statement's tail sequence: staged live, or the replayed
        // frame's own (already-durable) sequence at boot.
        let stmt_seq = staged.as_ref().map(|s| s.seq()).or(replay_seq);
        let published = stmt_seq.map(|seq| (seq, aligned.clone(), reservation.clone()));
        let t = timing.then(std::time::Instant::now);
        let routed = route_appends(entry, prepared, stmt_seq, &reservation);
        if let Some(t) = t {
            crate::timing::record("buffer_route", t.elapsed());
        }
        let pending_rows = entry.pending_rows;
        // Durability wait OUTSIDE the buffer lock (the group-fsync win).
        drop(tables);
        if let Some(staged) = staged {
            let seq = staged.seq();
            if let Err(e) = staged.wait_durable() {
                return Err(self.unroute_failed(ident, seq, routed, e));
            }
            // F4: durable — the op may now be served by tail snapshots
            // (the post-wait broadcast below the caller stays as-is).
            self.note_durable(ident, seq);
        }
        if let Some(t) = append_started {
            crate::timing::record("buffer_append", t.elapsed());
        }
        Ok((rows, pending_rows, published))
    }

    /// F4: a staged statement's durability wait succeeded — its ops become
    /// servable by the open tail API. Runs under a fresh lock acquisition
    /// (the wait itself ran lock-free); the seq is unique per statement, so
    /// this marks every batch/keyed entry the statement routed, wherever
    /// the window bookkeeping moved them meanwhile.
    fn note_durable(&self, ident: &TableIdent, seq: u64) {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        if let Some(entry) = tables.get_mut(ident) {
            entry.undurable.remove(&seq);
        }
    }

    /// Record that tail frames up to `seq` are reflected in this buffer
    /// (boot replay pushes recovered rows via [`append`](Self::append) with
    /// no tail — they are already durable — then notes their sequences here
    /// so the next flush commit's watermark covers them).
    fn note_tail_high(&self, ident: &TableIdent, seq: u64) {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        if let Some(entry) = tables.get_mut(ident) {
            entry.tail_high = Some(entry.tail_high.map_or(seq, |h| h.max(seq)));
        }
    }

    fn has_pending(&self) -> bool {
        let tables = self.tables.lock().expect("write-buffer lock poisoned");
        tables.values().any(|t| {
            !t.pending.is_empty() || t.keyed.as_ref().is_some_and(|k| !k.entries.is_empty())
        })
    }

    /// Idents with pending rows or keyed ops (flush work list).
    fn pending_idents(&self) -> Vec<TableIdent> {
        let tables = self.tables.lock().expect("write-buffer lock poisoned");
        tables
            .iter()
            .filter(|(_, t)| {
                !t.pending.is_empty() || t.keyed.as_ref().is_some_and(|k| !k.entries.is_empty())
            })
            .map(|(ident, _)| ident.clone())
            .collect()
    }

    /// The current keyed op for `key`: `Some(Some(row))` = buffered upsert
    /// (row = the key's current value), `Some(None)` = buffered delete,
    /// `None` = no keyed entry (resolve through the union view instead).
    /// Test-only view of the raw map; production reads go through
    /// [`keyed_current`](Self::keyed_current), which adds the pk-cols
    /// declaration check.
    #[cfg(test)]
    fn keyed_lookup(&self, ident: &TableIdent, key: &[u8]) -> Option<Option<RecordBatch>> {
        let tables = self.tables.lock().expect("write-buffer lock poisoned");
        let entry = tables.get(ident)?;
        let keyed = entry.keyed.as_ref()?;
        keyed.entries.get(key).map(|e| match &e.op.kind {
            KeyedKind::Upsert(row) => Some(row.clone()),
            KeyedKind::Delete => None,
        })
    }

    /// The key's current version when it is PROVABLY resolvable from the
    /// live keyed map (the keyed-map RMW shortcut, write-latency scope
    /// item 3): `Some(Some(row))` = current row, `Some(None)` = currently
    /// deleted, `None` = not resolvable here — read through the union view.
    ///
    /// Only the LIVE map qualifies, and that is load-bearing: a map entry
    /// is strictly newer than any pending append of its key (the routing
    /// invariant, [`route_appends`]), and every serialized sync write on a
    /// keyed table drains the map FIRST (`try_serialized_sync_dml` fences
    /// via flush under L1 before committing), so a live entry can never be
    /// staler than a local sync commit. A keyed op retained in a FLUSHED
    /// generation has neither property — a sync write may have committed a
    /// newer value for the key after the generation's commit while it is
    /// still window-retained, and a re-inserted key may sit in `pending` or
    /// a newer generation's batches (a duplicate only the engine read is
    /// honest about) — so window-retained generations were deliberately
    /// NOT made a fast-path source; their keys resolve through the union
    /// view, which composes all of this correctly.
    ///
    /// A `pk_cols` mismatch with the buffered keyed state declines: the
    /// map's keys were encoded under a different declaration and equal
    /// bytes would not prove an equal logical key (the caller's
    /// keyed_write later fails loudly on the change, exactly as before).
    fn keyed_current(
        &self,
        ident: &TableIdent,
        key: &[u8],
        pk_cols: &[String],
    ) -> Option<Option<RecordBatch>> {
        let tables = self.tables.lock().expect("write-buffer lock poisoned");
        let entry = tables.get(ident)?;
        let keyed = entry.keyed.as_ref()?;
        if keyed.pk_cols != pk_cols {
            return None;
        }
        keyed.entries.get(key).map(|e| match &e.op.kind {
            KeyedKind::Upsert(row) => Some(row.clone()),
            KeyedKind::Delete => None,
        })
    }

    /// Record one keyed op: durable tail append FIRST (under this lock, so
    /// keyed seq order == map order — the watermark invariant), then the
    /// map insert (per-key last-writer-wins). Creates the table entry /
    /// keyed state on first touch. Returns `(keyed_entries, pending_rows,
    /// seq)` — counts feed the flush-kick heuristic, `seq` the tail-event
    /// broadcast (staged live; boot replay pre-sets `op.seq` and passes no
    /// tail).
    #[allow(clippy::too_many_arguments)]
    fn keyed_write(
        &self,
        ident: &TableIdent,
        schema_if_first: Option<ArrowSchemaRef>,
        pk_cols: &[String],
        key: Vec<u8>,
        mut op: KeyedOp,
        tail: Option<&dyn TailStore>,
    ) -> Result<(usize, usize, Option<u64>, Arc<WriteReservation>)> {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        if let (Some(incoming), Some(entry)) = (schema_if_first.as_ref(), tables.get(ident)) {
            crate::overwrite::ensure_write_schema(incoming.as_ref(), entry.schema.as_ref())?;
        }
        if !tables.contains_key(ident) {
            let schema = schema_if_first
                .ok_or_else(|| anyhow!("write-buffer schema for {ident} disappeared"))?;
            tables.insert(
                ident.clone(),
                TableBuf {
                    schema,
                    pending: Vec::new(),
                    pending_rows: 0,
                    next_batch_id: 1,
                    keyed: None,
                    flushed: Vec::new(),
                    tail_high: None,
                    undurable: HashSet::new(),
                },
            );
        }
        let entry = tables.get_mut(ident).expect("just ensured present");
        if entry.keyed.is_none() {
            entry.keyed = Some(KeyedState {
                pk_cols: pk_cols.to_vec(),
                entries: ahash::AHashMap::default(),
                next_stamp: 1,
                claimed_below: 1,
            });
        }
        // S3: a pk_cols mismatch is only fatal while keys encoded under the
        // OLD declaration are still buffered (live entries, or flushed
        // generations whose keyed ops still overlay/merge back) — those keys
        // would no longer address the same rows. Otherwise the property
        // legitimately changed between windows: refresh and proceed instead
        // of failing keyed ops until restart.
        let old_keys_buffered = entry.keyed.as_ref().is_some_and(|k| !k.entries.is_empty())
            || entry.flushed.iter().any(|g| !g.keyed.is_empty());
        {
            let keyed = entry.keyed.as_mut().expect("just ensured present");
            if keyed.pk_cols != pk_cols {
                if old_keys_buffered {
                    // The primary-key property changed while keyed ops were
                    // pending: the buffered keys would no longer address the
                    // same rows.
                    bail_pk_changed(ident, &keyed.pk_cols, pk_cols)?;
                }
                keyed.pk_cols = pk_cols.to_vec();
            }
        }
        // ICEGRES_QUERY_TIMING: the keyed ack's durable half — tail append
        // (backend logs its own encode/durability split) + map insert.
        let write_started = crate::timing::enabled().then(std::time::Instant::now);
        let mut footprint = WriteFootprint::default();
        footprint.add_bytes(std::mem::size_of::<KeyedEntry>())?;
        footprint.add_bytes(key.capacity())?;
        footprint.batch(&op.key_row)?;
        if let KeyedKind::Upsert(row) = &op.kind {
            footprint.batch(row)?;
        }
        let reservation = self.budget.reserve(footprint.total()?)?;
        op._reservation = Some(reservation.clone());
        // Staged like BufferState::append: frame written + seq assigned +
        // map insert under THIS lock acquisition (keyed seq order == map
        // order — the watermark invariant), the durability wait after the
        // lock drops. Same error-path semantics as append: a WAIT-stage
        // failure errors the statement AND unroutes its map entry
        // (restoring whatever earlier acked entry it displaced) — exact
        // failure — unless a flush snapshot already claimed the entry
        // (narrow window: disclosed ambiguity, WARNed loudly and reported
        // as 40003). The frame never replays and its sequence is never
        // reused either way.
        let staged = match tail {
            Some(tail) => {
                let (kind, frame): (TailOpKind, &RecordBatch) = match &op.kind {
                    KeyedKind::Upsert(row) => (TailOpKind::Upsert, row),
                    KeyedKind::Delete => (TailOpKind::Delete, &op.key_row),
                };
                let staged = tail.append_staged(ident, kind, std::slice::from_ref(frame))?;
                entry.tail_high = Some(staged.seq());
                // F4: not tail-servable until the wait succeeds.
                entry.undurable.insert(staged.seq());
                Some(staged)
            }
            None => None,
        };
        // Seq bookkeeping for the open tail API: a staged op carries its
        // fresh sequence; boot replay pre-sets `op.seq` before calling.
        if let Some(staged) = &staged {
            op.seq = Some(staged.seq());
        }
        let stmt_seq = op.seq;
        let keyed = entry.keyed.as_mut().expect("just ensured present");
        let stamp = keyed.next_stamp;
        keyed.next_stamp += 1;
        let displaced = keyed.entries.insert(key.clone(), KeyedEntry { stamp, op });
        let routed = RoutedStmt {
            batch_ids: Vec::new(),
            keyed: vec![(key, stamp, displaced)],
        };
        let counts = (keyed.entries.len(), entry.pending_rows);
        drop(tables);
        if let Some(staged) = staged {
            let seq = staged.seq();
            if let Err(e) = staged.wait_durable() {
                return Err(self.unroute_failed(ident, seq, routed, e));
            }
            // F4: durable — servable by tail snapshots from here on.
            self.note_durable(ident, seq);
        }
        if let Some(t) = write_started {
            crate::timing::record("keyed_write", t.elapsed());
        }
        Ok((counts.0, counts.1, stmt_seq, reservation))
    }

    /// The wait-failure unroute: a statement whose tail durability wait
    /// failed has already errored to its client — its routed rows must not
    /// silently commit. Under the buffer lock, remove EXACTLY what the
    /// statement routed (its pending batches; its keyed entries, restoring
    /// whatever earlier acked entry each displaced), making the failure
    /// exact — UNLESS a flush snapshot already claimed any of it (the
    /// narrow staging-to-failure window): then nothing is touched (partial
    /// removal would make the outcome worse than the disclosed ambiguity)
    /// and this WARNs loudly with the burned tail sequence. A key
    /// overwritten by a NEWER statement is left alone either way — the
    /// newer op supersedes the failed value regardless. Known bounded
    /// residual: if TWO statements fail their waits on the same key in one
    /// window, the later one's restore can resurrect the earlier one's
    /// failed entry (both clients errored; only reachable while the tail
    /// is already dying).
    ///
    /// Returns the error the statement reports. An exact failure keeps the
    /// wait's own error. A claimed (ambiguous) failure becomes
    /// [`CommitUnknown`] — SQLSTATE 40003, statement_completion_unknown —
    /// because the rows may still commit with the in-flight flush: a
    /// generic XX000 reads as "nothing happened", and a client that
    /// retries on it would write the rows twice.
    fn unroute_failed(
        &self,
        ident: &TableIdent,
        seq: u64,
        routed: RoutedStmt,
        wait_error: anyhow::Error,
    ) -> anyhow::Error {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        let Some(entry) = tables.get_mut(ident) else {
            return wait_error;
        };
        // Claim check first, all-or-nothing. A snapshot claims the WHOLE
        // window at once, so a statement's routed state is either fully
        // unclaimed or fully claimed — mixed states only arise vs. batches
        // of OTHER statements, never within one.
        let ids: HashSet<u64> = routed.batch_ids.iter().copied().collect();
        let mut present_unclaimed = 0usize;
        for pb in &entry.pending {
            if ids.contains(&pb.id) && !pb.claimed {
                present_unclaimed += 1;
            }
        }
        let batches_claimed = present_unclaimed != ids.len();
        let keyed_claimed = routed.keyed.iter().any(|(key, stamp, _)| {
            match entry.keyed.as_ref() {
                // Missing state with routed keyed ops = drained wholesale.
                None => true,
                // Claimed when a snapshot took our stamp, or the key
                // vanished from the live map entirely (only a snapshot
                // drain removes keys — an overwrite keeps the key present
                // under a newer stamp, which is NOT ambiguous: the failed
                // value was displaced and can no longer flush).
                Some(state) => *stamp < state.claimed_below || !state.entries.contains_key(key),
            }
        });
        if batches_claimed || keyed_claimed {
            tracing::warn!(
                table = %ident,
                tail_seq = seq,
                "a statement's tail durability wait FAILED after a flush \
                 snapshot claimed its rows — AMBIGUOUS failure: the client \
                 saw an error but the rows may still commit with the \
                 in-flight flush (the tail frame itself never replays and \
                 sequence {seq} is burned, so replay stays exactly-once)"
            );
            // The seq deliberately STAYS in `undurable` (F4): the rows may
            // commit with the in-flight flush, but the wait failed — the
            // tail API never serves them; consumers get them from the
            // committed data the covering flush produces.
            return anyhow::Error::new(CommitUnknown {
                message: format!(
                    "the write-ahead tail failed to make this statement durable \
                     ({wait_error:#}) after a flush on {ident} had already \
                     claimed its rows: they may or may not commit with that \
                     flush. Check the table before retrying"
                ),
            });
        }
        // Exact removal: pending batches out, keyed entries removed or
        // rolled back to what they displaced — and the burned seq leaves
        // the undurable set with them (F4: nothing of it remains).
        entry.undurable.remove(&seq);
        if !ids.is_empty() {
            let mut removed_rows = 0usize;
            entry.pending.retain(|pb| {
                if ids.contains(&pb.id) {
                    removed_rows += pb.batch.num_rows();
                    false
                } else {
                    true
                }
            });
            entry.pending_rows -= removed_rows;
        }
        for (key, stamp, displaced) in routed.keyed {
            let Some(state) = entry.keyed.as_mut() else {
                unreachable!("checked above: keyed state present");
            };
            match state.entries.get(&key) {
                Some(e) if e.stamp == stamp => {
                    match displaced {
                        Some(prev) => {
                            state.entries.insert(key, prev);
                        }
                        None => {
                            state.entries.remove(&key);
                        }
                    };
                }
                // A newer statement overwrote the key: the failed value
                // can no longer flush on its own — leave the newer op.
                _ => {}
            }
        }
        tracing::warn!(
            table = %ident,
            tail_seq = seq,
            "a statement's tail durability wait FAILED; its routed rows were \
             removed from the buffer window (exact failure — nothing of the \
             statement will commit; sequence {seq} is burned, never reused)"
        );
        wait_error
    }

    /// Snapshot the current pending prefix AND keyed map WITHOUT removing
    /// anything (rows stay readable through the union while the commit is
    /// in flight; new writes land behind/over the snapshot). The tail mark
    /// is taken under the same lock, so it is exact for this snapshot.
    /// Everything snapshotted is marked CLAIMED (batches and keyed stamps):
    /// from here on it belongs to the flush bookkeeping and a failing
    /// statement may no longer unroute it (see [`unroute_failed`]
    /// (Self::unroute_failed)).
    fn snapshot_pending(&self, ident: &TableIdent) -> PendingSnapshot {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        match tables.get_mut(ident) {
            Some(entry) => {
                let mut keyed: Vec<(Vec<u8>, u64, KeyedOp)> = match &entry.keyed {
                    Some(k) => k
                        .entries
                        .iter()
                        .map(|(key, e)| (key.clone(), e.stamp, e.op.clone()))
                        .collect(),
                    None => Vec::new(),
                };
                keyed.sort_by_key(|(_, stamp, _)| *stamp);
                for pb in entry.pending.iter_mut() {
                    pb.claimed = true;
                }
                if let Some(state) = entry.keyed.as_mut() {
                    state.claimed_below = state.next_stamp;
                }
                PendingSnapshot {
                    batches: entry.pending.iter().map(|pb| pb.batch.clone()).collect(),
                    n_batches: entry.pending.len(),
                    keyed,
                    tail_mark: entry.tail_high,
                    append_reservations: entry
                        .pending
                        .iter()
                        .map(|pb| pb.reservation.clone())
                        .collect(),
                }
            }
            None => PendingSnapshot {
                batches: Vec::new(),
                n_batches: 0,
                keyed: Vec::new(),
                tail_mark: None,
                append_reservations: Vec::new(),
            },
        }
    }

    /// The union overlay for one table: pending rows, keyed upsert rows, and
    /// every committed generation the scan's metadata cannot see yet —
    /// layered so newer keyed ops suppress older layers' rows for the same
    /// key (and a layer's own keyed ops suppress its own appended rows,
    /// exactly as the flush composes them). `is_committed` is the caller's
    /// test of whether the scan's metadata already contains a generation
    /// (by snapshot membership, or — for a generation parked by the
    /// already-committed guard — by the metadata's own tail watermark; see
    /// [`GenCommit`]). `None` when there is nothing to add or suppress.
    ///
    /// Side effect (I1): a generation `is_committed` excludes here is marked
    /// OBSERVED — the metadata the caller just loaded provably contains its
    /// commit, so from now on age may garbage-collect it
    /// ([`flushed_gen_expired`]).
    fn overlay_with(
        &self,
        ident: &TableIdent,
        is_committed: impl Fn(&GenCommit) -> bool,
    ) -> Result<Option<Overlay>> {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        let Some(entry) = tables.get_mut(ident) else {
            return Ok(None);
        };
        struct Layer {
            appends: Vec<RecordBatch>,
            upserts: Vec<RecordBatch>,
            keys: HashSet<Vec<u8>>,
        }
        let mut layers: Vec<Layer> = Vec::new();
        for flushed_gen in entry.flushed.iter_mut() {
            if is_committed(&flushed_gen.commit) {
                flushed_gen.observed = true;
                continue;
            }
            layers.push(Layer {
                appends: flushed_gen.batches.iter().map(|(_, b)| b.clone()).collect(),
                upserts: flushed_gen
                    .keyed
                    .iter()
                    .filter_map(|(_, _, op)| match &op.kind {
                        KeyedKind::Upsert(row) => Some(row.clone()),
                        KeyedKind::Delete => None,
                    })
                    .collect(),
                keys: flushed_gen
                    .keyed
                    .iter()
                    .map(|(k, _, _)| k.clone())
                    .collect(),
            });
        }
        layers.push(Layer {
            appends: entry.pending.iter().map(|pb| pb.batch.clone()).collect(),
            upserts: entry
                .keyed
                .iter()
                .flat_map(|k| k.entries.values())
                .filter_map(|e| match &e.op.kind {
                    KeyedKind::Upsert(row) => Some(row.clone()),
                    KeyedKind::Delete => None,
                })
                .collect(),
            keys: entry
                .keyed
                .iter()
                .flat_map(|k| k.entries.keys().cloned())
                .collect(),
        });
        // Fast path (no keyed ops anywhere): plain concatenation, no
        // suppression — byte-for-byte the pre-Phase-2 overlay.
        if layers.iter().all(|l| l.keys.is_empty()) {
            let batches: Vec<RecordBatch> = layers.into_iter().flat_map(|l| l.appends).collect();
            if batches.is_empty() {
                return Ok(None);
            }
            return Ok(Some(Overlay {
                schema: entry.schema.clone(),
                batches,
                suppress: None,
            }));
        }
        // The keyed state struct survives flushes (only its entries drain),
        // so keyed layers imply it exists — but a missing PK set must fail
        // loudly, never mis-serve.
        let pk_cols = entry
            .keyed
            .as_ref()
            .map(|k| k.pk_cols.clone())
            .ok_or_else(|| anyhow!("keyed generations without keyed state for {ident}"))?;
        // suffix_keys[i] = keys of every layer NEWER than i.
        let n = layers.len();
        let mut suffix: Vec<HashSet<Vec<u8>>> = vec![HashSet::new(); n];
        for i in (0..n.saturating_sub(1)).rev() {
            let mut s = suffix[i + 1].clone();
            s.extend(layers[i + 1].keys.iter().cloned());
            suffix[i] = s;
        }
        let mut batches: Vec<RecordBatch> = Vec::new();
        for (i, layer) in layers.iter().enumerate() {
            // A layer's own keyed ops suppress its own appends (the flush
            // composes [Append, Delete-by-key, Append-upserts], folding the
            // delete over the appends); newer layers suppress everything.
            let mut own_and_newer = suffix[i].clone();
            own_and_newer.extend(layer.keys.iter().cloned());
            for b in &layer.appends {
                let filtered = keyed::suppress_batch(b, &pk_cols, &own_and_newer)?;
                if filtered.num_rows() > 0 {
                    batches.push(filtered);
                }
            }
            for u in &layer.upserts {
                let filtered = keyed::suppress_batch(u, &pk_cols, &suffix[i])?;
                if filtered.num_rows() > 0 {
                    batches.push(filtered);
                }
            }
        }
        let mut all_keys: HashSet<Vec<u8>> = HashSet::new();
        for layer in &layers {
            all_keys.extend(layer.keys.iter().cloned());
        }
        if batches.is_empty() && all_keys.is_empty() {
            return Ok(None);
        }
        Ok(Some(Overlay {
            schema: entry.schema.clone(),
            batches,
            suppress: (!all_keys.is_empty()).then(|| OverlaySuppress {
                pk_cols,
                keys: Arc::new(all_keys),
            }),
        }))
    }

    /// Mark every flushed generation whose commit `is_committed` proves
    /// contained in just-loaded REAL table metadata as OBSERVED (I1) —
    /// without taking an overlay. The flusher calls this with the fresh
    /// metadata of each flush attempt, so covering metadata is observed
    /// even on write-only tables that no scan ever touches (otherwise
    /// their generations would be retained forever).
    fn note_observed(&self, ident: &TableIdent, is_committed: impl Fn(&GenCommit) -> bool) {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        if let Some(entry) = tables.get_mut(ident) {
            for flushed_gen in entry.flushed.iter_mut() {
                if !flushed_gen.observed && is_committed(&flushed_gen.commit) {
                    flushed_gen.observed = true;
                }
            }
        }
    }

    fn drop_pending_prefix(
        &self,
        ident: &TableIdent,
        n_batches: usize,
        keyed: &[(Vec<u8>, u64, KeyedOp)],
    ) {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        if let Some(entry) = tables.get_mut(ident) {
            let dropped_rows: usize = entry
                .pending
                .drain(..n_batches)
                .map(|pb| pb.batch.num_rows())
                .sum();
            entry.pending_rows -= dropped_rows;
            drain_keyed_snapshot(entry, keyed);
        }
    }

    fn move_pending_to_flushed(
        &self,
        ident: &TableIdent,
        n_batches: usize,
        keyed: &[(Vec<u8>, u64, KeyedOp)],
        snapshot_id: i64,
    ) {
        self.move_pending_to_flushed_gen(ident, n_batches, keyed, GenCommit::Snapshot(snapshot_id));
    }

    /// L3: park a generation the prepare-time already-committed guard
    /// proved committed by an EARLIER ambiguous flush — its snapshot id is
    /// unknown, so it is tagged with the covering tail watermark instead of
    /// a guessed (possibly too-young) snapshot that would hide the rows
    /// from scans of intermediate snapshots and double-count them for
    /// scans at the guessed head.
    fn move_pending_to_flushed_covered(
        &self,
        ident: &TableIdent,
        n_batches: usize,
        keyed: &[(Vec<u8>, u64, KeyedOp)],
        mark: u64,
    ) {
        self.move_pending_to_flushed_gen(
            ident,
            n_batches,
            keyed,
            GenCommit::CoveredByWatermark(mark),
        );
    }

    fn move_pending_to_flushed_gen(
        &self,
        ident: &TableIdent,
        n_batches: usize,
        keyed: &[(Vec<u8>, u64, KeyedOp)],
        commit: GenCommit,
    ) {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        if let Some(entry) = tables.get_mut(ident) {
            let append_reservations = entry.pending[..n_batches]
                .iter()
                .map(|pb| pb.reservation.clone())
                .collect();
            let batches: Vec<(Option<u64>, RecordBatch)> = entry
                .pending
                .drain(..n_batches)
                .map(|pb| (pb.seq, pb.batch))
                .collect();
            entry.pending_rows -= batches.iter().map(|(_, b)| b.num_rows()).sum::<usize>();
            drain_keyed_snapshot(entry, keyed);
            entry.flushed.push(FlushedGen {
                commit,
                batches,
                append_reservations,
                keyed: keyed.to_vec(),
                committed_at: Instant::now(),
                observed: false,
            });
        }
    }

    /// A rebased candidate of an unsettled generation landed instead of the
    /// original: tag the generation with the snapshot that holds its rows.
    fn retag_flushed(&self, ident: &TableIdent, from: i64, to: i64) {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        if let Some(flushed_gen) = tables.get_mut(ident).and_then(|entry| {
            entry
                .flushed
                .iter_mut()
                .find(|g| g.commit == GenCommit::Snapshot(from))
        }) {
            flushed_gen.commit = GenCommit::Snapshot(to);
        }
    }

    /// A copy of the rows of the flushed generation committed as
    /// `snapshot_id`, to re-prepare the same commit on newer metadata.
    #[allow(clippy::type_complexity)]
    fn flushed_rows(
        &self,
        ident: &TableIdent,
        snapshot_id: i64,
    ) -> Option<(Vec<RecordBatch>, Vec<(Vec<u8>, u64, KeyedOp)>)> {
        let tables = self.tables.lock().expect("write-buffer lock poisoned");
        let flushed_gen = tables
            .get(ident)?
            .flushed
            .iter()
            .find(|g| g.commit == GenCommit::Snapshot(snapshot_id))?;
        Some((
            flushed_gen.batches.iter().map(|(_, b)| b.clone()).collect(),
            flushed_gen.keyed.clone(),
        ))
    }

    fn move_flushed_back_to_pending(&self, ident: &TableIdent, snapshot_id: i64) {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        if let Some(entry) = tables.get_mut(ident) {
            let Some(pos) = entry
                .flushed
                .iter()
                .position(|g| g.commit == GenCommit::Snapshot(snapshot_id))
            else {
                return;
            };
            let flushed_gen = entry.flushed.remove(pos);
            entry.pending_rows += flushed_gen
                .batches
                .iter()
                .map(|(_, b)| b.num_rows())
                .sum::<usize>();
            // These were the OLDEST rows: restore insert order at the front.
            // They stay CLAIMED (they belonged to acked statements a flush
            // took; the next snapshot re-claims everything anyway).
            let mut restored: Vec<PendingBatch> = flushed_gen
                .batches
                .into_iter()
                .zip(flushed_gen.append_reservations)
                .map(|((seq, batch), reservation)| {
                    let id = entry.next_batch_id;
                    entry.next_batch_id += 1;
                    PendingBatch {
                        id,
                        claimed: true,
                        seq,
                        batch,
                        reservation,
                    }
                })
                .collect();
            restored.append(&mut entry.pending);
            entry.pending = restored;
            // Keyed merge-back, last-writer-wins: a key updated AFTER the
            // snapshot keeps its newer entry — only absent keys restore
            // (with their original stamps, still unique and older than any
            // current stamp by construction).
            if !flushed_gen.keyed.is_empty() {
                let keyed = entry
                    .keyed
                    .as_mut()
                    .expect("keyed generation implies keyed state");
                for (key, stamp, op) in flushed_gen.keyed {
                    keyed.entries.entry(key).or_insert(KeyedEntry { stamp, op });
                }
            }
        }
    }

    /// Drop flushed generations for which `keep` returns false.
    fn retain_flushed(&self, keep: impl Fn(&FlushedGen) -> bool) {
        let mut tables = self.tables.lock().expect("write-buffer lock poisoned");
        for entry in tables.values_mut() {
            entry.flushed.retain(&keep);
        }
    }

    /// Idle write-only tables need a metadata observation too: otherwise the
    /// final committed generation can retain its admission charge forever.
    /// Bound each pass so maintenance cannot queue one request per table.
    fn observation_candidates(&self) -> Vec<TableIdent> {
        let tables = self.tables.lock().expect("write-buffer lock poisoned");
        tables
            .iter()
            .filter(|(_, entry)| {
                entry.flushed.iter().any(|generation| {
                    !generation.observed && generation.committed_at.elapsed() >= FLUSHED_GC
                })
            })
            .take(8)
            .map(|(ident, _)| ident.clone())
            .collect()
    }

    /// The open tail API's TailSnapshot source (tailapi.rs): every un-GC'd
    /// DURABLE op of the table's window — pending appends, live keyed ops,
    /// AND retained flushed generations (their commits stamped a
    /// covering watermark into the SAME atomic commit, so a consumer's
    /// property-watermark exclusion is exact whether its metadata predates
    /// or contains those commits) — with per-op seqs, under ONE lock
    /// acquisition. Ops whose durability wait has not succeeded are
    /// EXCLUDED (F4: a snapshot/backfill must never ship a row whose
    /// statement may still error) and `high` is then capped at the max
    /// served seq, so an excluded op's later post-wait broadcast passes
    /// the subscriber's `seq > high` filter. Errors loudly if any op lacks
    /// a seq (only possible without a durable tail, where the caller must
    /// not offer the API).
    fn tail_snapshot(&self, ident: &TableIdent) -> Result<Option<TailWindowSnapshot>> {
        let tables = self.tables.lock().expect("write-buffer lock poisoned");
        let Some(entry) = tables.get(ident) else {
            return Ok(None);
        };
        fn push(
            items: &mut Vec<TailItem>,
            ident: &TableIdent,
            seq: Option<u64>,
            kind: TailEventKind,
            batch: &RecordBatch,
            reservation: Option<Arc<WriteReservation>>,
        ) -> Result<()> {
            let seq = seq.ok_or_else(|| {
                anyhow!(
                    "tail snapshot unavailable for {ident}: a buffered op carries no \
                     tail sequence (this is a bug — the tail API requires a durable tail)"
                )
            })?;
            items.push(TailItem {
                seq,
                kind,
                batch: batch.clone(),
                _reservation: reservation,
            });
            Ok(())
        }
        let mut items: Vec<TailItem> = Vec::new();
        let keyed_item = |items: &mut Vec<TailItem>, op: &KeyedOp| match &op.kind {
            KeyedKind::Upsert(row) => push(
                items,
                ident,
                op.seq,
                TailEventKind::Upsert,
                row,
                op._reservation.clone(),
            ),
            KeyedKind::Delete => push(
                items,
                ident,
                op.seq,
                TailEventKind::Delete,
                &op.key_row,
                op._reservation.clone(),
            ),
        };
        for flushed_gen in &entry.flushed {
            for ((seq, batch), reservation) in flushed_gen
                .batches
                .iter()
                .zip(&flushed_gen.append_reservations)
            {
                push(
                    &mut items,
                    ident,
                    *seq,
                    TailEventKind::Append,
                    batch,
                    reservation.clone(),
                )?;
            }
            for (_, _, op) in &flushed_gen.keyed {
                keyed_item(&mut items, op)?;
            }
        }
        for pb in &entry.pending {
            push(
                &mut items,
                ident,
                pb.seq,
                TailEventKind::Append,
                &pb.batch,
                pb.reservation.clone(),
            )?;
        }
        if let Some(keyed) = &entry.keyed {
            for e in keyed.entries.values() {
                keyed_item(&mut items, &e.op)?;
            }
        }
        items.sort_by_key(|i| i.seq);
        // F4 (durable-only serving): exclude in-flight/failed waits and cap
        // `high` at the max SERVED seq. A durable-but-excluded interleaving
        // cannot arise for `high`: every served seq stays <= high, so the
        // subscribe path never re-delivers a backfilled op, and an excluded
        // op is either broadcast after its wait succeeds (seq > high — the
        // marking precedes the publish) or covered by the next flush's
        // stamped watermark. Rare residual (out-of-order durability across
        // concurrent statements): an undurable op BELOW a durable one loses
        // the event-bound freshness bonus and is picked up at the flush.
        let high = if entry.undurable.is_empty() {
            entry.tail_high.unwrap_or(0)
        } else {
            items.retain(|i| !entry.undurable.contains(&i.seq));
            items.iter().map(|i| i.seq).max().unwrap_or(0)
        };
        // F1: the wire header's pk-cols is the table's DECLARED primary key
        // — buffered keyed state (when present) wins because the window's
        // keyed items were encoded under exactly that declaration, but its
        // ABSENCE proves nothing (clean-shutdown boots replay no keyed
        // state while keyed ops remain possible on the stream).
        let pk_cols = entry
            .keyed
            .as_ref()
            .map(|k| k.pk_cols.clone())
            .or_else(|| {
                self.declared_pks
                    .lock()
                    .expect("declared-pk lock poisoned")
                    .get(ident)
                    .cloned()
            })
            .unwrap_or_default();
        Ok(Some(TailWindowSnapshot {
            schema: entry.schema.clone(),
            pk_cols,
            high,
            items,
        }))
    }

    /// Record (or clear) a table's DECLARED `icegres.primary-key` columns
    /// from fresh metadata (F1 — see [`BufferState::declared_pks`]).
    fn note_declared_pk(&self, ident: &TableIdent, pk_cols: Option<Vec<String>>) {
        let mut pks = self.declared_pks.lock().expect("declared-pk lock poisoned");
        match pk_cols {
            Some(cols) => {
                pks.insert(ident.clone(), cols);
            }
            None => {
                pks.remove(ident);
            }
        }
    }
}

/// What one statement routed into the buffer window — the undo record for
/// the wait-failure path ([`BufferState::unroute_failed`]): the pending
/// batch ids it pushed, and the keyed entries it created as
/// `(key, its stamp, the entry it displaced)`.
#[derive(Default)]
struct RoutedStmt {
    batch_ids: Vec<u64>,
    keyed: Vec<(Vec<u8>, u64, Option<KeyedEntry>)>,
}

/// Push one aligned batch into `pending`, tagged for unroute.
fn push_pending(
    entry: &mut TableBuf,
    routed: &mut RoutedStmt,
    batch: RecordBatch,
    seq: Option<u64>,
    reservation: Arc<WriteReservation>,
) {
    let id = entry.next_batch_id;
    entry.next_batch_id += 1;
    routed.batch_ids.push(id);
    entry.pending_rows += batch.num_rows();
    entry.pending.push(PendingBatch {
        id,
        claimed: false,
        seq,
        batch,
        reservation: Some(reservation),
    });
}

/// Route one statement's aligned append batches into the table buffer
/// (L2 — tail sequence order is the total order for keyed keys): a row
/// whose PK currently has a keyed-map entry supersedes it as a NEWER
/// Upsert entry (stamped now, i.e. at this statement's position in the
/// per-table sequence order); rows without a map entry stay plain pending
/// appends. Multi-row statements split accordingly. Tables without
/// buffered keyed ops take the plain-append fast path and pay nothing.
/// Live inserts and boot replay both land here (via
/// [`BufferState::append`]), so replay rebuilds the identical routing by
/// construction. Returns the statement's undo record ([`RoutedStmt`]).
enum PreparedAppend {
    Pending(RecordBatch),
    Upsert {
        key: Vec<u8>,
        key_row: RecordBatch,
        row: RecordBatch,
    },
}

/// Finish fallible key decoding and batch filtering before staging any tail
/// bytes or changing the visible buffer. Admission rejection leaves no partial
/// prefix to flush or replay.
fn prepare_appends(entry: &TableBuf, aligned: &[RecordBatch]) -> Result<Vec<PreparedAppend>> {
    let mut prepared = Vec::new();
    for batch in aligned.iter().filter(|batch| batch.num_rows() > 0) {
        let Some(keyed) = entry.keyed.as_ref().filter(|k| !k.entries.is_empty()) else {
            prepared.push(PreparedAppend::Pending(batch.clone()));
            continue;
        };
        let keys = keyed::encode_batch_keys(batch, &keyed.pk_cols)?;
        let hit: Vec<bool> = keys
            .iter()
            .map(|key| keyed.entries.contains_key(key))
            .collect();
        if hit.iter().all(|h| !h) {
            prepared.push(PreparedAppend::Pending(batch.clone()));
            continue;
        }
        let key_rows = keyed::project_key_rows(batch, &keyed.pk_cols)?;
        for (index, key) in keys.into_iter().enumerate().filter(|(row, _)| hit[*row]) {
            prepared.push(PreparedAppend::Upsert {
                key,
                key_row: key_rows.slice(index, 1),
                row: batch.slice(index, 1),
            });
        }
        if hit.iter().any(|h| !h) {
            let mask = BooleanArray::from_iter(hit.iter().map(|h| Some(!h)));
            let filtered = filter_record_batch(batch, &mask)
                .map_err(|e| anyhow!("cannot split a routed insert batch: {e}"))?;
            prepared.push(PreparedAppend::Pending(filtered));
        }
    }
    Ok(prepared)
}

fn append_footprint(aligned: &[RecordBatch], prepared: &[PreparedAppend]) -> Result<usize> {
    let mut footprint = WriteFootprint::default();
    // Tail broadcasts can retain the original aligned batches, including the
    // rows split into separate keyed entries below.
    for batch in aligned {
        footprint.batch(batch)?;
    }
    for route in prepared {
        match route {
            PreparedAppend::Pending(batch) => {
                footprint.add_bytes(std::mem::size_of::<PendingBatch>())?;
                footprint.batch(batch)?;
            }
            PreparedAppend::Upsert { key, key_row, row } => {
                footprint.add_bytes(std::mem::size_of::<KeyedEntry>())?;
                footprint.add_bytes(key.capacity())?;
                footprint.batch(key_row)?;
                footprint.batch(row)?;
            }
        }
    }
    footprint.total()
}

fn route_appends(
    entry: &mut TableBuf,
    prepared: Vec<PreparedAppend>,
    seq: Option<u64>,
    reservation: &Arc<WriteReservation>,
) -> RoutedStmt {
    let mut routed = RoutedStmt::default();
    for route in prepared {
        match route {
            PreparedAppend::Pending(batch) => {
                push_pending(entry, &mut routed, batch, seq, reservation.clone());
            }
            PreparedAppend::Upsert { key, key_row, row } => {
                let keyed = entry.keyed.as_mut().expect("prepared keyed route");
                let stamp = keyed.next_stamp;
                keyed.next_stamp += 1;
                let displaced = keyed.entries.insert(
                    key.clone(),
                    KeyedEntry {
                        stamp,
                        op: KeyedOp {
                            key_row,
                            kind: KeyedKind::Upsert(row),
                            seq,
                            _reservation: Some(reservation.clone()),
                        },
                    },
                );
                routed.keyed.push((key, stamp, displaced));
            }
        }
    }
    routed
}

/// Remove exactly the snapshotted keyed entries from the live map: an entry
/// is removed only when its stamp still matches — a key overwritten after
/// the snapshot keeps its NEWER entry pending (it is not covered by the
/// commit being accounted for).
fn drain_keyed_snapshot(entry: &mut TableBuf, keyed: &[(Vec<u8>, u64, KeyedOp)]) {
    if keyed.is_empty() {
        return;
    }
    let Some(state) = entry.keyed.as_mut() else {
        return;
    };
    for (key, stamp, _) in keyed {
        if state.entries.get(key).is_some_and(|e| e.stamp == *stamp) {
            state.entries.remove(key);
        }
    }
}

/// The `icegres.primary-key` property changed while keyed ops were pending
/// for the table — fail the statement loudly (the buffered keys would no
/// longer address the same rows). Cold path, factored for the error text.
fn bail_pk_changed(ident: &TableIdent, had: &[String], now: &[String]) -> Result<()> {
    Err(anyhow!(
        "the primary key of {ident} changed from {had:?} to {now:?} while keyed tail \
         ops were pending; flush the buffer (any fenced statement) before changing \
         the {} property",
        crate::overwrite::PK_PROPERTY
    ))
}

/// Per-table keyed serialization locks (L1). One lock per keyed-activated
/// table serializes every keyed read-modify-write's union-read → tail-frame
/// window against (a) other keyed statements on the table, (b) the fenced
/// synchronous UPDATE/DELETE path, and (c) explicit-txn COMMITs touching
/// the table — so a committed synchronous write can never fall between a
/// keyed statement's read and its frame and be clobbered by the stale
/// full-row image at flush.
///
/// Lock ORDER (deadlock-critical, documented in the module docs): a
/// keyed-serial lock is acquired FIRST — before `flush_lock` (the fenced
/// path flushes while holding it) and before the tables mutex; neither is
/// ever held while acquiring keyed-serial. Multi-table COMMITs acquire
/// their keyed-serial locks in sorted ident order.
#[derive(Default)]
struct KeyedSerial {
    locks: StdMutex<HashMap<TableIdent, Arc<tokio::sync::Mutex<()>>>>,
}

impl KeyedSerial {
    /// Get-or-create the table's lock (cloning the `Arc` so the caller can
    /// `lock().await` without holding the map mutex).
    fn lock_for(&self, ident: &TableIdent) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().expect("keyed-serial lock poisoned");
        locks
            .entry(ident.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
}

/// One cached keyed-activation decision (S5), keyed by metadata location.
struct ActivationEntry {
    metadata_location: Option<String>,
    activated: bool,
}

/// Shared in-memory write buffer + its flush machinery. Constructed once
/// per server when `--write-buffer-ms > 0`; `spawn_flusher` starts the
/// background group-commit task.
pub struct WriteBuffer {
    catalog: Arc<dyn Catalog>,
    engine: Arc<OverwriteEngine>,
    interval: Duration,
    max_rows: usize,
    state: BufferState,
    /// Durable tail (`--tail-dir`): acked rows are fsync'd here before the
    /// ack and replayed at boot. `None` = today's in-memory-only semantics.
    tail: Option<Arc<dyn TailStore>>,
    /// Serializes flushes (background cadence vs. forced fences).
    flush_lock: tokio::sync::Mutex<()>,
    /// Without a durable tail watermark, an uncertain POST must retain its
    /// exact request and block fences until the table's history settles it
    /// (its snapshot is there, or the branch moved past its parent without
    /// it — [`OverwriteEngine::settle_prepared`]). Installed before POST so
    /// task cancellation follows the same rule. Each table holds the
    /// CANDIDATES posted for its one unsettled generation: the original
    /// first (its snapshot id tags the flushed generation), then any rebase
    /// onto a newer schema or spec ([`Settled::Stale`]). All assert the same
    /// table UUID and branch parent, so at most one can ever apply.
    uncertain: StdMutex<HashMap<TableIdent, Vec<Arc<PreparedCommit>>>>,
    /// Per-table keyed serialization (L1; see [`KeyedSerial`]).
    keyed_serial: KeyedSerial,
    /// S5 — per-table keyed-activation cache, so the fallback path never
    /// pays a per-statement catalog `load_table` for tables that never
    /// opted in. The caching rule: an entry is recorded from every place a
    /// fresh `load_table` is otherwise unavoidable — a keyed-shaped
    /// statement's own activation load, the fenced sync path's one-time
    /// resolution, a buffered INSERT's first-touch schema load, boot
    /// replay, and every scan's snapshot check (cache.rs calls
    /// [`note_activation`](Self::note_activation) whenever it rebuilds its
    /// provider from fresh metadata, which any commit — local or foreign —
    /// triggers). It is invalidated wholesale by property-changing DDL
    /// through this server (the BufferHook fence arm); a property flipped
    /// by a FOREIGN writer is picked up by the next scan's rebuild. Staleness
    /// is fail-safe in both directions: a stale "not activated" routes to
    /// the always-correct synchronous path; a stale "activated" costs one
    /// keyed-path load that re-checks the live property and re-records.
    activation: StdMutex<HashMap<TableIdent, ActivationEntry>>,
    /// Wakes the flusher early when `max_rows` is hit.
    kick: tokio::sync::Notify,
    /// Tail-event broadcast for the open tail API (TailSubscribe,
    /// tailapi.rs). Ops are published only AFTER their durability wait
    /// succeeded; watermark heartbeats fire when a flush commit stamps the
    /// `icegres.tail-seq.<id>` property. Zero cost with no subscribers
    /// (one atomic receiver-count load per publish site).
    events: tokio::sync::broadcast::Sender<TailEvent>,
    /// Concurrent TailSubscribe budget (F15, [`TAIL_MAX_SUBSCRIBERS`]).
    subscribers: TailSubscribers,
}

/// Broadcast capacity for tail events. A subscriber that lags past this
/// many undelivered events receives `RecvError::Lagged`; the serving stream
/// then ends with an error and the consumer re-runs TailSnapshot.
const TAIL_EVENT_CAPACITY: usize = 4096;

/// Cap on concurrent TailSubscribe streams per server (F15): each stream
/// pins a task, a broadcast receiver, a bounded wire-batch queue, and the
/// h2 send window — linear in stream count, so it must be bounded even on
/// a trusted network. Beyond the cap the request is answered
/// RESOURCE_EXHAUSTED (documented in docs/open-tail-protocol.md); a
/// legitimate fleet needs one stream per (peer, table).
pub const TAIL_MAX_SUBSCRIBERS: usize = 64;

/// The concurrent-subscriber budget ([`TAIL_MAX_SUBSCRIBERS`]): a permit is
/// held for a TailSubscribe stream's whole life (the fan-out task owns it)
/// and returns to the budget when the stream ends — including the ~1 s
/// heartbeat-send reap of an abandoned consumer.
pub struct TailSubscribers(Arc<tokio::sync::Semaphore>);

impl Default for TailSubscribers {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::Semaphore::new(TAIL_MAX_SUBSCRIBERS)))
    }
}

impl TailSubscribers {
    /// Take one subscriber slot; `None` = the cap is reached (the caller
    /// answers RESOURCE_EXHAUSTED).
    pub fn try_acquire(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.0.clone().try_acquire_owned().ok()
    }
}

impl WriteBuffer {
    pub fn new(
        catalog: Arc<dyn Catalog>,
        engine: Arc<OverwriteEngine>,
        interval_ms: u64,
        tail: Option<Arc<dyn TailStore>>,
    ) -> Result<Self> {
        let max_rows = std::env::var("ICEGRES_WRITE_BUFFER_MAX_ROWS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(DEFAULT_MAX_ROWS);
        let raw_bytes = match std::env::var("ICEGRES_WRITE_BUFFER_MAX_BYTES") {
            Ok(raw) => Some(raw),
            Err(std::env::VarError::NotPresent) => None,
            Err(e) => return Err(e).context("ICEGRES_WRITE_BUFFER_MAX_BYTES is not valid Unicode"),
        };
        let max_bytes = buffer_limit(raw_bytes.as_deref())?;
        tracing::info!(max_bytes, "buffered write admission byte limit");
        Ok(Self {
            catalog,
            engine,
            interval: Duration::from_millis(interval_ms),
            max_rows,
            state: BufferState::with_limit(max_bytes),
            tail,
            flush_lock: tokio::sync::Mutex::new(()),
            uncertain: StdMutex::new(HashMap::new()),
            keyed_serial: KeyedSerial::default(),
            activation: StdMutex::new(HashMap::new()),
            kick: tokio::sync::Notify::new(),
            events: tokio::sync::broadcast::channel(TAIL_EVENT_CAPACITY).0,
            subscribers: TailSubscribers::default(),
        })
    }

    /// One TailSubscribe stream slot (F15); `None` when
    /// [`TAIL_MAX_SUBSCRIBERS`] streams are already live — the tail API
    /// answers RESOURCE_EXHAUSTED. The permit lives as long as the stream.
    pub fn try_subscribe_permit(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.subscribers.try_acquire()
    }

    /// Subscribe to durable tail events (the open tail API's TailSubscribe
    /// source). See [`TailEvent`]; a lagged receiver must re-snapshot.
    pub fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<TailEvent> {
        self.events.subscribe()
    }

    /// The full `icegres.tail-seq.<tail-id>` property key this server's
    /// flushes stamp — the key a tail-API consumer looks up in ITS scan
    /// metadata for the exclusion rule. `None` without a durable tail
    /// (the open tail API is unavailable then).
    pub fn tail_watermark_property(&self) -> Option<String> {
        self.tail
            .as_deref()
            .map(|t| t.watermark_property().to_string())
    }

    /// Idents this buffer has ever routed (tail-API table discovery).
    /// Entries are never removed, so this is "tables with a window now or
    /// earlier this boot" — a superset is fine for discovery.
    pub fn buffered_tables(&self) -> Vec<TableIdent> {
        let tables = self
            .state
            .tables
            .lock()
            .expect("write-buffer lock poisoned");
        tables.keys().cloned().collect()
    }

    /// TailSnapshot source (tailapi.rs): one consistent view of the table's
    /// tail window. `None` = the table has no window (never buffered here).
    pub fn tail_snapshot(&self, ident: &TableIdent) -> Result<Option<TailWindowSnapshot>> {
        anyhow::ensure!(
            self.tail.is_some(),
            "the open tail API requires a durable tail (--tail-dir/--tail-url/--tail-quorum)"
        );
        self.state.tail_snapshot(ident)
    }

    /// Broadcast one tail event (no-op without subscribers).
    fn publish(&self, event: TailEvent) {
        if self.events.receiver_count() > 0 {
            let _ = self.events.send(event);
        }
    }

    /// Broadcast a watermark heartbeat after a flush commit stamped (or was
    /// proven covered by) `mark` — lets subscribers GC their mirrors.
    fn publish_watermark(&self, ident: &TableIdent, mark: Option<u64>) {
        if let Some(mark) = mark {
            self.publish(TailEvent {
                ident: ident.clone(),
                seq: mark,
                kind: TailEventKind::Watermark,
                batches: Vec::new(),
                _reservation: None,
            });
        }
    }

    /// The per-table keyed serialization lock (L1; see [`KeyedSerial`]).
    /// `pub(crate)` so the transaction hook can serialize its COMMIT
    /// against in-flight keyed read-modify-writes.
    pub(crate) fn keyed_serial_lock(&self, ident: &TableIdent) -> Arc<tokio::sync::Mutex<()>> {
        self.keyed_serial.lock_for(ident)
    }

    /// Record the keyed-activation decision fresh table metadata implies
    /// (S5 — see the `activation` field for the caching rule). Cheap and
    /// idempotent: an unchanged metadata location short-circuits.
    pub fn note_activation(
        &self,
        ident: &TableIdent,
        metadata_location: Option<&str>,
        metadata: &TableMetadata,
    ) {
        let mut map = self.activation.lock().expect("activation lock poisoned");
        if let Some(entry) = map.get(ident) {
            if metadata_location.is_some()
                && entry.metadata_location.as_deref() == metadata_location
            {
                return;
            }
        }
        let activated =
            keyed::property_is_true(metadata.properties().get(keyed::TAIL_UPSERT_PROPERTY));
        map.insert(
            ident.clone(),
            ActivationEntry {
                metadata_location: metadata_location.map(str::to_string),
                activated,
            },
        );
        drop(map);
        // F1: record the DECLARED PK for the tail wire header (best-effort:
        // a malformed declaration serves an empty header — the keyed write
        // path fails it loudly on use, exactly as before).
        self.state.note_declared_pk(
            ident,
            pk_columns_of_metadata(metadata, &ident.to_string())
                .ok()
                .flatten(),
        );
    }

    /// The cached keyed-activation decision, if any (S5).
    fn cached_activation(&self, ident: &TableIdent) -> Option<bool> {
        self.activation
            .lock()
            .expect("activation lock poisoned")
            .get(ident)
            .map(|e| e.activated)
    }

    /// Drop every cached activation decision (S5): called by the fence arm
    /// for property-changing DDL, so an `ALTER TABLE ... tail-upsert`
    /// through this server takes effect on the very next statement.
    pub fn invalidate_activation(&self) {
        self.activation
            .lock()
            .expect("activation lock poisoned")
            .clear();
    }

    pub fn max_rows(&self) -> usize {
        self.max_rows
    }

    /// Whether a durable tail is attached (shutdown messaging honesty:
    /// a failed shutdown flush is not lossy when the tail replays).
    pub fn tail_enabled(&self) -> bool {
        self.tail.is_some()
    }

    /// The attached tail's health (`Ok` when no tail is attached): `Err`
    /// means this process can no longer ack buffered writes — e.g. the
    /// quorum tail poisoned itself after being fenced by a newer server or
    /// timing out a quorum ack. Surfaced through `/health` (ops.rs) so a
    /// supervisor replaces a wedged-but-alive compute; the replacement's
    /// tail election fences the old term and replays the window.
    pub fn tail_health(&self) -> Result<()> {
        match &self.tail {
            Some(tail) => tail.health(),
            None => Ok(()),
        }
    }

    /// Boot-time recovery (`--tail-dir`): replay every surviving tail frame,
    /// drop those at or below each table's committed watermark (the
    /// `icegres.tail-seq.<tail-id>` property, belt-and-braced with the local
    /// sidecar), and push the survivors into `pending` for the normal
    /// flusher to drain. Call once, after catalog/engine init and BEFORE
    /// `spawn_flusher`/the listener. Fails loudly (aborting startup) rather
    /// than silently dropping acked rows — if a tailed table was dropped
    /// since the crash, remove its `<ns>.<table>` directory from the tail
    /// dir to acknowledge the loss.
    pub async fn replay_tail(&self) -> Result<()> {
        let Some(tail) = &self.tail else {
            return Ok(());
        };
        let replayed = tail.replay()?;
        if replayed.is_empty() {
            tracing::info!("durable tail is empty; nothing to replay");
            return Ok(());
        }
        let (mut recovered_rows, mut recovered_tables) = (0usize, 0usize);
        for table_tail in replayed {
            let ident = table_tail.ident;
            let table = match self.catalog.load_table(&ident).await {
                Ok(t) => t,
                // A frameless tail dir holds no acked rows, so a table that
                // no longer loads (dropped since?) costs nothing: WARN and
                // move on. With frames present, abort loudly as ever.
                Err(e) if table_tail.frames.is_empty() => {
                    tracing::warn!(
                        table = %ident,
                        "tail replay: cannot load the table behind a FRAMELESS tail \
                         dir (dropped since the crash?); skipping it — no acked rows \
                         are at stake: {e}"
                    );
                    // The sidecar alone (no catalog needed) must still floor
                    // the sequence: if the table is merely UNLOADABLE (not
                    // gone) and later takes appends, numbering restarting at
                    // 1 UNDER the committed watermark would make the next
                    // crash-replay drop those acked rows as already covered.
                    apply_sidecar_seq_floor(tail.as_ref(), &ident, table_tail.sidecar_watermark)?;
                    continue;
                }
                Err(e) => {
                    return Err(anyhow!(
                        "tail replay: cannot load table {ident} (its tail holds acked \
                         rows; if the table was dropped, delete its directory under \
                         --tail-dir to acknowledge losing them): {e}"
                    ));
                }
            };
            // A load we pay anyway: record the activation decision (S5).
            self.note_activation(&ident, table.metadata_location(), table.metadata());
            // Watermark = max(own namespaced property, local sidecar): the
            // sidecar survives a foreign writer dropping the property; the
            // property survives a crash before the sidecar write.
            let watermark = effective_watermark(
                &ident,
                table
                    .metadata()
                    .properties()
                    .get(tail.watermark_property())
                    .map(String::as_str),
                table_tail.sidecar_watermark,
            );
            // Sequence floor for EVERY table dir — crucially including the
            // frameless ones a full truncate + restart leaves behind:
            // without it, numbering restarts at 1 UNDER the persisted
            // watermark and the NEXT crash-replay silently drops the new
            // acked rows as "already covered".
            if let Some(w) = watermark {
                tail.ensure_seq_floor(&ident, w + 1)?;
            }
            let (survivors, dropped) = drop_stale_frames(table_tail.frames, watermark);
            if dropped > 0 {
                tracing::info!(
                    table = %ident,
                    dropped,
                    watermark = watermark.unwrap_or_default(),
                    "tail replay: dropped frames already covered by the committed \
                     watermark (crash landed between commit and truncate)"
                );
                // Best-effort disk cleanup of the covered frames — through
                // the SAME watermark-record-then-truncate discipline as the
                // flush path (FIX C1a). The boot path used to truncate from
                // the LAKE property alone: with no watermark record ever
                // written (the crash landed between the property stamp and
                // record_watermark), the truncate deleted the table's ONLY
                // records, the next restart replayed nothing for it, the
                // sequence floor never applied, and freshly acked rows were
                // silently dropped as already-committed. record_watermark
                // BEFORE truncate retains the table's trace; a failed
                // watermark record skips the truncate (bounded leak, zero
                // loss — same rule as the flush path).
                tail_truncate_covered(Some(tail.as_ref()), &ident, watermark);
            }
            let Some((max_seq, _)) = survivors.last() else {
                continue;
            };
            let max_seq = *max_seq;
            let schema = Arc::new(
                schema_to_arrow_schema(table.metadata().current_schema())
                    .map_err(|e| anyhow!("schema conversion failed for {ident}: {e}"))?,
            );
            // Keyed frames need the table's PK declaration to rebuild the
            // map. Read it lazily (only when a keyed frame appears) so
            // plain-append tables replay exactly as before.
            let mut pk_cols: Option<Vec<String>> = None;
            let mut rows_here = 0usize;
            // Process frames IN SEQUENCE ORDER: appends re-enter `pending`,
            // keyed ops rebuild the map last-writer-wins. No tail below:
            // the frames are already durable. align_batch fails loudly if
            // the table's schema evolved past the frames.
            for (seq, op) in survivors {
                match op {
                    TailOp::Append(batches) => {
                        // The frame is already durable: no tail below, but
                        // its real sequence threads through so per-batch seq
                        // bookkeeping (open tail API) stays exact.
                        let (rows, _, _) = self
                            .state
                            .append(&ident, Some(schema.clone()), &batches, None, Some(seq))
                            .with_context(|| {
                                format!("tail replay: cannot re-buffer rows for {ident}; acknowledged WAL is retained; if the byte budget is too small, raise ICEGRES_WRITE_BUFFER_MAX_BYTES before restarting")
                            })?;
                        rows_here += rows;
                    }
                    TailOp::Upsert(_) | TailOp::Delete(_) => {
                        let pk = match &pk_cols {
                            Some(pk) => pk.clone(),
                            None => {
                                let pk = pk_columns_of(&table)?.ok_or_else(|| {
                                    anyhow!(
                                        "tail replay: {ident} holds keyed frames (acked \
                                     updates/deletes) but declares no {} property; \
                                     restore the property, or delete the table's tail \
                                     state to acknowledge losing them",
                                        crate::overwrite::PK_PROPERTY
                                    )
                                })?;
                                pk_cols = Some(pk.clone());
                                pk
                            }
                        };
                        rows_here += self
                            .replay_keyed_frame(&ident, &schema, &pk, seq, op)
                            .with_context(|| {
                                format!("tail replay: cannot re-buffer keyed op for {ident}; acknowledged WAL is retained; if the byte budget is too small, raise ICEGRES_WRITE_BUFFER_MAX_BYTES before restarting")
                            })?;
                    }
                }
            }
            self.state.note_tail_high(&ident, max_seq);
            recovered_rows += rows_here;
            recovered_tables += 1;
        }
        tracing::info!(
            rows = recovered_rows,
            tables = recovered_tables,
            "recovered {recovered_rows} rows for {recovered_tables} tables from the \
             durable tail; the flusher will commit them"
        );
        Ok(())
    }

    /// Rebuild one keyed tail frame into the keyed map (boot replay; frames
    /// arrive in sequence order, so plain map insertion IS last-writer-wins).
    /// Returns the number of keyed ops applied.
    fn replay_keyed_frame(
        &self,
        ident: &TableIdent,
        schema: &ArrowSchemaRef,
        pk_cols: &[String],
        seq: u64,
        op: TailOp,
    ) -> Result<usize> {
        let mut applied = 0usize;
        match op {
            TailOp::Upsert(batches) => {
                for batch in batches {
                    let aligned = align_batch(&batch, schema)?;
                    let key_rows = keyed::project_key_rows(&aligned, pk_cols)?;
                    let keys = keyed::encode_batch_keys(&aligned, pk_cols)?;
                    for (row, key) in keys.into_iter().enumerate() {
                        let op = KeyedOp {
                            key_row: key_rows.slice(row, 1),
                            kind: KeyedKind::Upsert(aligned.slice(row, 1)),
                            seq: Some(seq),
                            _reservation: None,
                        };
                        self.state.keyed_write(
                            ident,
                            Some(schema.clone()),
                            pk_cols,
                            key,
                            op,
                            None,
                        )?;
                        applied += 1;
                    }
                }
            }
            TailOp::Delete(batches) => {
                for batch in batches {
                    // Key-only frame: re-align by name onto the canonical PK
                    // types (schema evolution fails loudly, like align_batch).
                    let key_batch = keyed::align_key_batch(&batch, schema, pk_cols)?;
                    let keys = keyed::encode_batch_keys(&key_batch, pk_cols)?;
                    for (row, key) in keys.into_iter().enumerate() {
                        let op = KeyedOp {
                            key_row: key_batch.slice(row, 1),
                            kind: KeyedKind::Delete,
                            seq: Some(seq),
                            _reservation: None,
                        };
                        self.state.keyed_write(
                            ident,
                            Some(schema.clone()),
                            pk_cols,
                            key,
                            op,
                            None,
                        )?;
                        applied += 1;
                    }
                }
            }
            TailOp::Append(_) => unreachable!("the caller routes append frames"),
        }
        Ok(applied)
    }

    /// Start the background group-commit task: flush every `interval`, or
    /// immediately when kicked by a threshold-crossing insert. A flush
    /// failure (catalog down, ...) is logged loudly and the rows STAY
    /// buffered — they retry on the next tick and remain readable through
    /// the union view meanwhile.
    pub fn spawn_flusher(self: &Arc<Self>) {
        let buf = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(buf.interval) => {}
                    _ = buf.kick.notified() => {}
                }
                if let Err(e) = buf.flush_now().await {
                    tracing::error!(
                        "write-buffer flush FAILED (rows stay buffered and readable on this \
                         server; retrying next tick): {e:#}"
                    );
                }
            }
        });
    }

    /// Buffer aligned `batches` for `ident`; the INSERT is acked as soon as
    /// this returns. Returns the number of buffered rows.
    async fn buffer_insert(&self, ident: &TableIdent, batches: Vec<RecordBatch>) -> Result<usize> {
        // First touch of a table: capture its canonical Arrow schema (one
        // catalog load); afterwards inserts are pure in-memory appends.
        let schema_if_first = if self.state.contains(ident) {
            None
        } else {
            let table = self
                .catalog
                .load_table(ident)
                .await
                .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
            // A load we pay anyway: record the activation decision (S5).
            self.note_activation(ident, table.metadata_location(), table.metadata());
            Some(Arc::new(
                schema_to_arrow_schema(table.metadata().current_schema())
                    .map_err(|e| anyhow!("schema conversion failed for {ident}: {e}"))?,
            ))
        };
        // With a tail: durable append FIRST, then pending, then the ack
        // (a tail error is this statement's error — never a silent
        // downgrade to non-durable buffering).
        let result =
            self.state
                .append(ident, schema_if_first, &batches, self.tail.as_deref(), None);
        if result
            .as_ref()
            .is_err_and(|e| e.downcast_ref::<BufferCapacityError>().is_some())
        {
            self.kick.notify_one();
        }
        let (rows, pending_total, published) = result?;
        // Open tail API: broadcast AFTER the durability wait succeeded —
        // never rows a failed statement unroutes.
        if let Some((seq, batches, reservation)) = published {
            self.publish(TailEvent {
                ident: ident.clone(),
                seq,
                kind: TailEventKind::Append,
                batches,
                _reservation: Some(reservation),
            });
        }
        if pending_total >= self.max_rows {
            self.kick.notify_one();
        }
        Ok(rows)
    }

    /// Keyed tail path for one autocommit UPDATE/DELETE (Phase 2,
    /// docs/sota-roadmap.md §4). `Ok(None)` = not eligible — the caller
    /// falls back to the unchanged fence-then-synchronous path. Eligible =
    /// the statement is an exact-PK-equality UPDATE (literal SETs) or
    /// DELETE, AND the table opts in (`icegres.tail-upsert=true` + declared
    /// `icegres.primary-key` of renderable types), AND a durable tail is
    /// attached. The ack is: resolve the key's current row through the same
    /// union view a scan sees, apply the statement, fsync ONE keyed frame
    /// to the tail, insert into the keyed map — no Iceberg commit until the
    /// flush window closes.
    pub async fn try_keyed_dml(
        &self,
        stmt: &Statement,
        ctx: &SessionContext,
    ) -> Result<Option<Response>> {
        // Activation requires a durable tail (acked keyed ops must survive
        // an unclean kill exactly like buffered inserts).
        if self.tail.is_none() {
            return Ok(None);
        }
        let Some(cand) = keyed::parse_keyed_candidate(stmt) else {
            return Ok(None);
        };
        // S5: a cached "not activated" decision skips the catalog load
        // entirely — an exact-PK-shaped sync DML on a never-opted table
        // costs no new per-statement catalog round trip (see the
        // `activation` field for the caching rule).
        if self.cached_activation(&cand.ident) == Some(false) {
            return Ok(None);
        }
        // ICEGRES_QUERY_TIMING keyed-ack budget (cached bool when unset):
        // `keyed_gate` = the activation catalog load, `keyed_rmw_read` = the
        // current-row resolution, `keyed_apply` = folding the statement over
        // it, `keyed_write` (keyed_write fn) = durable tail append + map
        // insert, `keyed_total` = the whole eligible statement.
        let timing = crate::timing::enabled();
        let keyed_started = timing.then(std::time::Instant::now);
        // Activation gate. With `--freshness-ms` on and the table's cache
        // fresh, the gate serves the freshness-cached metadata with NO
        // catalog round trip — the same bounded-staleness contract every
        // read already rides (local writes/DDL invalidate synchronously,
        // foreign property flips land within the bound). Otherwise (default
        // mode, or a stale cache) one `load_table`, exactly as before.
        let (metadata_location, metadata) =
            match crate::freshness::provider(&crate::freshness::table_key(&cand.ident))
                .and_then(|p| p.fresh_metadata())
            {
                Some((location, metadata)) => (location, metadata),
                None => match self.catalog.load_table(&cand.ident).await {
                    Ok(t) => (t.metadata_location().map(str::to_string), t.metadata_ref()),
                    // Unknown table etc.: let the normal path produce the
                    // error.
                    Err(_) => return Ok(None),
                },
            };
        if let Some(t) = keyed_started {
            crate::timing::record("keyed_gate", t.elapsed());
        }
        self.note_activation(&cand.ident, metadata_location.as_deref(), &metadata);
        if !keyed::property_is_true(metadata.properties().get(keyed::TAIL_UPSERT_PROPERTY)) {
            return Ok(None);
        }
        // The table opted in: a broken PK declaration is now a loud error,
        // not a silent fallback.
        let Some(pk_cols) = pk_columns_of_metadata(&metadata, &cand.ident.to_string())? else {
            return Ok(None);
        };
        // WHERE must bind EVERY PK column exactly once and nothing else
        // (S1: quoted identifiers bind only on an exact-case match); SET
        // must not move the key.
        if cand.eq.len() != pk_cols.len() {
            return Ok(None);
        }
        for pk in &pk_cols {
            let bound = cand
                .eq
                .iter()
                .filter(|(c, _)| keyed::key_col_matches(c, pk))
                .count();
            if bound != 1 {
                return Ok(None);
            }
        }
        if cand
            .assigned
            .iter()
            .any(|a| pk_cols.iter().any(|p| p.eq_ignore_ascii_case(a)))
        {
            return Ok(None);
        }
        let schema = Arc::new(
            schema_to_arrow_schema(metadata.current_schema())
                .map_err(|e| anyhow!("schema conversion failed for {}: {e}", cand.ident))?,
        );
        let pk_idx = keyed::pk_indices(&schema, &pk_cols)?;
        if pk_idx
            .iter()
            .any(|&i| !keyed::key_type_supported(schema.field(i).data_type()))
        {
            return Ok(None);
        }
        // The key in canonical types. A literal the PK type cannot represent
        // falls back — the synchronous path surfaces the same cast error the
        // planner would.
        let Ok(key_batch) = keyed::literals_to_key_batch(&cand.eq, &pk_cols, &schema) else {
            return Ok(None);
        };
        let key = keyed::encode_batch_keys(&key_batch, &pk_cols)?
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("empty key batch"))?;
        // S2: validate the statement against the schema BEFORE the key
        // lookup, exactly as the sync path does at prepare time — an
        // unknown SET column or un-castable SET literal errors identically
        // whether or not the key matches (never a silent `UPDATE 0`).
        crate::overwrite::validate_dml_against_schema(&cand.dml, &schema)
            .await
            .with_context(|| format!("DML against {} failed", cand.ident))?;

        // L1: serialize this read-modify-write PER TABLE — against other
        // keyed statements AND against the fenced synchronous path / txn
        // COMMITs on keyed-activated tables (which take the same lock), so
        // nothing can commit between the union read below and the tail
        // frame and then be clobbered by our stale full-row image at flush.
        let serial = self.keyed_serial.lock_for(&cand.ident);
        let _rmw = serial.lock().await;
        let predicate = cand
            .dml
            .predicate
            .as_deref()
            .expect("keyed candidates always carry a predicate");
        // Resolve the key's current row: the keyed map is the newest layer
        // (fast path, no IO); otherwise read through the same union view a
        // scan sees (committed + pending + unseen flushed generations, with
        // keyed suppression applied by the scan path itself).
        let rmw_started = timing.then(std::time::Instant::now);
        let current: Vec<RecordBatch> =
            match self.state.keyed_current(&cand.ident, &key, &pk_cols) {
                Some(Some(row)) => vec![row],
                Some(None) => Vec::new(), // deleted earlier in this window
                None => {
                    let from = match &cand.dml.alias {
                        Some(alias) => format!(
                            "{}.{} AS {}",
                            quote_ident(&cand.dml.namespace),
                            quote_ident(&cand.dml.table),
                            quote_ident(alias)
                        ),
                        None => format!(
                            "{}.{}",
                            quote_ident(&cand.dml.namespace),
                            quote_ident(&cand.dml.table)
                        ),
                    };
                    let sql = format!("SELECT * FROM {from} WHERE ({predicate}) LIMIT 2");
                    let df = ctx.sql(&sql).await.map_err(|e| {
                        anyhow!("keyed lookup for {} failed to plan: {e}", cand.ident)
                    })?;
                    df.collect()
                        .await
                        .map_err(|e| anyhow!("keyed lookup for {} failed: {e}", cand.ident))?
                }
            };
        if let Some(t) = rmw_started {
            crate::timing::record("keyed_rmw_read", t.elapsed());
        }
        let current_rows: usize = current.iter().map(|b| b.num_rows()).sum();
        if current_rows == 0 {
            // Missing key: 0 rows affected, nothing stored (same answer the
            // synchronous path gives).
            return Ok(Some(Response::Execution(Tag::new(cand.tag).with_rows(0))));
        }
        if current_rows > 1 {
            // Duplicate keys exist (declaration != enforcement): only the
            // synchronous path is honest about multi-row effects.
            return Ok(None);
        }
        let apply_started = timing.then(std::time::Instant::now);
        let nonempty: Vec<RecordBatch> = current.into_iter().filter(|b| b.num_rows() > 0).collect();
        let current_row = align_batch(
            &arrow::compute::concat_batches(&nonempty[0].schema(), &nonempty)
                .map_err(|e| anyhow!("cannot assemble the current row: {e}"))?,
            &schema,
        )?;
        let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let kind = match &cand.dml.kind {
            DmlKind::Delete => {
                // S1: re-evaluate the ORIGINAL predicate against the
                // resolved current row exactly as the UPDATE branch does —
                // any residual divergence between key derivation and the
                // engine's comparison semantics becomes an honest DELETE 0
                // instead of deleting a row sync would not match.
                let (matched, out) =
                    apply_dml_to_batches(&cand.dml, &columns, vec![current_row.clone()]).await?;
                if matched == 0 {
                    return Ok(Some(Response::Execution(Tag::new(cand.tag).with_rows(0))));
                }
                let rows_out: usize = out.iter().map(|b| b.num_rows()).sum();
                anyhow::ensure!(
                    matched == 1 && rows_out == 0,
                    "keyed DELETE row accounting mismatch: 1 row in, {matched} matched, \
                     {rows_out} out"
                );
                KeyedKind::Delete
            }
            DmlKind::Update { .. } => {
                let (matched, out) =
                    apply_dml_to_batches(&cand.dml, &columns, vec![current_row.clone()]).await?;
                if matched == 0 {
                    // The predicate re-evaluated false on the resolved row
                    // (e.g. a cast quirk): honest 0-row answer.
                    return Ok(Some(Response::Execution(Tag::new(cand.tag).with_rows(0))));
                }
                let rows_out: usize = out.iter().map(|b| b.num_rows()).sum();
                anyhow::ensure!(
                    rows_out == 1,
                    "keyed UPDATE row accounting mismatch: 1 row in, {rows_out} out"
                );
                let replacement = align_batch(
                    &arrow::compute::concat_batches(&out[0].schema(), &out)
                        .map_err(|e| anyhow!("cannot assemble the replacement row: {e}"))?,
                    &schema,
                )?;
                KeyedKind::Upsert(replacement)
            }
        };
        if let Some(t) = apply_started {
            crate::timing::record("keyed_apply", t.elapsed());
        }
        // Durable tail append + map insert, under the buffer lock (ordering
        // vs. inserts) — the statement's ack rides on this succeeding.
        // Payload clones for the tail-event broadcast (cheap Arc clones).
        let (publish_kind, publish_batch) = match &kind {
            KeyedKind::Upsert(row) => (TailEventKind::Upsert, row.clone()),
            KeyedKind::Delete => (TailEventKind::Delete, key_batch.clone()),
        };
        let result = self.state.keyed_write(
            &cand.ident,
            Some(schema),
            &pk_cols,
            key,
            KeyedOp {
                key_row: key_batch,
                kind,
                seq: None,
                _reservation: None,
            },
            self.tail.as_deref(),
        );
        if result
            .as_ref()
            .is_err_and(|e| e.downcast_ref::<BufferCapacityError>().is_some())
        {
            self.kick.notify_one();
        }
        let (keyed_total, pending_rows, seq, reservation) = result?;
        // Open tail API: broadcast AFTER the durability wait succeeded.
        if let Some(seq) = seq {
            self.publish(TailEvent {
                ident: cand.ident.clone(),
                seq,
                kind: publish_kind,
                batches: vec![publish_batch],
                _reservation: Some(reservation),
            });
        }
        if keyed_total + pending_rows >= self.max_rows {
            self.kick.notify_one();
        }
        if let Some(t) = keyed_started {
            crate::timing::record("keyed_total", t.elapsed());
        }
        Ok(Some(Response::Execution(Tag::new(cand.tag).with_rows(1))))
    }

    /// L1(b): the fenced synchronous UPDATE/DELETE arm for KEYED-ACTIVATED
    /// tables. `Ok(None)` = the table is not keyed-activated (or the
    /// statement is a shape the DML hook must reject itself) — the caller
    /// falls through to the plain fence + DmlHook path unchanged. When it
    /// IS activated, the fence flush and the synchronous execution run
    /// under the table's keyed-serial lock, so no keyed read-modify-write
    /// can slip its union read between them and later clobber this
    /// statement's committed effect with a stale full-row image.
    pub async fn try_serialized_sync_dml(&self, stmt: &Statement) -> Result<Option<Response>> {
        // Without a tail no table can be keyed-activated on this server —
        // nothing to serialize against.
        if self.tail.is_none() {
            return Ok(None);
        }
        // Unsupported shapes fall through so DmlHook produces its own
        // rejection (identical errors, nothing executed => no race).
        let Ok(Some((dml, tag))) = crate::dml::translate(stmt) else {
            return Ok(None);
        };
        let Ok(ident) = TableIdent::from_strs([dml.namespace.as_str(), dml.table.as_str()]) else {
            return Ok(None);
        };
        let activated = match self.cached_activation(&ident) {
            Some(a) => a,
            // Unknown table: resolve once (amortized — the decision is
            // cached under the caching rule on the `activation` field;
            // never-opted tables pay no per-statement load).
            None => match self.catalog.load_table(&ident).await {
                Ok(t) => {
                    self.note_activation(&ident, t.metadata_location(), t.metadata());
                    keyed::property_is_true(
                        t.metadata().properties().get(keyed::TAIL_UPSERT_PROPERTY),
                    )
                }
                Err(_) => return Ok(None),
            },
        };
        if !activated {
            return Ok(None);
        }
        // Keyed-serial FIRST, then the fence flush (which takes flush_lock)
        // — the documented lock order. Held across the synchronous commit.
        let serial = self.keyed_serial.lock_for(&ident);
        let _serial = serial.lock().await;
        if self.has_pending() {
            self.flush_now()
                .await
                .context("write-buffer flush (required before this statement) failed")?;
        }
        let outcome = self.engine.execute(&dml).await?;
        Ok(Some(Response::Execution(
            Tag::new(tag).with_rows(outcome.rows as usize),
        )))
    }

    /// The generation-containment test `metadata` implies: a flushed
    /// generation is contained exactly when the metadata holds its snapshot
    /// or — for a watermark-tagged generation parked by the prepare-time
    /// already-committed guard (L3) — when the metadata's OWN tail
    /// watermark property covers its mark. Shared by the scan overlay and
    /// the flusher's observed-metadata note (I1) so both apply the
    /// identical rule.
    fn contained_in<'m>(
        &self,
        ident: &TableIdent,
        metadata: &'m TableMetadata,
    ) -> impl Fn(&GenCommit) -> bool + 'm {
        let scan_mark = self.tail.as_deref().and_then(|t| {
            parse_watermark_property(
                ident,
                metadata
                    .properties()
                    .get(t.watermark_property())
                    .map(String::as_str),
            )
        });
        // An unsettled generation is tagged with its ORIGINAL request's
        // snapshot id, but a rebase of it may be the copy that landed: any
        // candidate's snapshot proves the rows are in the table. Read before
        // the closure runs, so no lock nests inside the state lock.
        let rebased: Option<(i64, Vec<i64>)> = self
            .uncertain
            .lock()
            .expect("uncertain commit lock poisoned")
            .get(ident)
            .and_then(|candidates| {
                let (first, rest) = candidates.split_first()?;
                Some((
                    first.snapshot_id(),
                    rest.iter().map(|c| c.snapshot_id()).collect(),
                ))
            });
        move |commit| match commit {
            GenCommit::Snapshot(s) => {
                metadata.snapshot_by_id(*s).is_some()
                    || rebased.as_ref().is_some_and(|(tag, others)| {
                        tag == s && others.iter().any(|o| metadata.snapshot_by_id(*o).is_some())
                    })
            }
            GenCommit::CoveredByWatermark(mark) => scan_mark.is_some_and(|w| w >= *mark),
        }
    }

    /// The union overlay for one table against the committed metadata a
    /// scan just loaded: all pending rows plus committed generations that
    /// metadata cannot see yet. `None` when there is nothing to add
    /// (fast path — scans are unchanged when the buffer is idle).
    pub fn overlay(&self, ident: &TableIdent, metadata: &TableMetadata) -> Result<Option<Overlay>> {
        // A generation `S` is "committed" (and so already in the scan's data)
        // exactly when the just-loaded metadata contains it — the overlay
        // also records the observation (I1), unblocking the generation's GC.
        self.state
            .overlay_with(ident, self.contained_in(ident, metadata))
    }

    /// Synchronously flush every table's pending rows (ordering fence /
    /// background tick body). Serialized by `flush_lock`.
    pub async fn flush_now(&self) -> Result<()> {
        let _guard = self.flush_lock.lock().await;
        // A wire statement that fences on the buffer may be interrupted
        // while it waits for the lock, never while it flushes rows other
        // sessions were already acked for (stmtctl.rs). The mark ends with
        // the flush: the fencing statement itself stays bounded.
        let _commit = crate::stmtctl::commit_scope();
        self.gc_flushed();
        let uncertain: Vec<TableIdent> = self
            .uncertain
            .lock()
            .expect("uncertain commit lock poisoned")
            .keys()
            .cloned()
            .collect();
        let mut first_err: Option<anyhow::Error> = None;
        // One settle attempt per tick: the flush cadence is the retry delay.
        for ident in uncertain {
            let Some((tag, settled)) = self.settle_once(&ident).await else {
                continue;
            };
            if self.apply_settled(&ident, tag, settled) {
                first_err.get_or_insert_with(|| anyhow!(CommitUnknown {
                    message: format!("buffered commit for {ident} remains unknown; its rows stay retained, and each flush tick re-reads the table history and, while the branch still points at the commit's parent, posts the commit again (every copy asserts that same parent, so at most one can apply)"),
                }));
            }
        }
        let idents = self.state.pending_idents();
        for ident in idents {
            if self
                .uncertain
                .lock()
                .expect("uncertain commit lock poisoned")
                .contains_key(&ident)
            {
                continue;
            }
            if let Err(e) = self.flush_table(&ident).await {
                tracing::error!(table = %ident, "write-buffer flush failed: {e:#}");
                first_err.get_or_insert(e);
            }
        }
        // No pending work is needed to release an old committed generation.
        // Do this after flushes, concurrently and with a fixed deadline, so
        // admission pressure cannot starve the writes that free capacity.
        use futures::StreamExt as _;
        let observations =
            self.state
                .observation_candidates()
                .into_iter()
                .map(|ident| async move {
                    if let Some(provider) =
                        crate::freshness::provider(&crate::freshness::table_key(&ident))
                    {
                        // Refresh the provider itself before releasing its overlay.
                        // A bare catalog load could otherwise leave a precommit
                        // snapshot available to the stale-read fallback.
                        if matches!(
                            tokio::time::timeout(Duration::from_secs(2), provider.refresh()).await,
                            Ok(Ok(()))
                        ) {
                            if let Some((_, metadata)) = provider.fresh_metadata() {
                                self.state
                                    .note_observed(&ident, self.contained_in(&ident, &metadata));
                            }
                        }
                    } else if !explicit_stale_reads() {
                        if let Ok(Ok(table)) = tokio::time::timeout(
                            Duration::from_secs(2),
                            self.catalog.load_table(&ident),
                        )
                        .await
                        {
                            self.state
                                .note_observed(&ident, self.contained_in(&ident, table.metadata()));
                        }
                    }
                });
        futures::stream::iter(observations)
            .buffer_unordered(8)
            .collect::<Vec<_>>()
            .await;
        self.gc_flushed();
        match first_err {
            None => Ok(()),
            Some(e) => Err(e),
        }
    }

    /// Whether any pending rows exist (cheap check for the fence path).
    pub fn has_pending(&self) -> bool {
        self.state.has_pending()
            || !self
                .uncertain
                .lock()
                .expect("uncertain commit lock poisoned")
                .is_empty()
    }

    /// Group-commit one table's pending rows AND coalesced keyed ops as ONE
    /// snapshot, with bounded optimistic-concurrency retries (fresh metadata
    /// per attempt, exactly like autocommit INSERT). Keyed ops compose as
    /// `[Append(pending), Delete(all keyed keys), Append(upsert rows)]` —
    /// appends fold through the later delete, and by the insert-routing
    /// invariant (L2, [`route_appends`]) a pending append whose key has a
    /// keyed entry is always OLDER than that entry, so the fold only ever
    /// erases rows a later keyed op superseded — exactly as the overlay
    /// hides them (an insert acked AFTER the keyed op became the key's
    /// upsert row instead and survives); N updates to one hot row become
    /// ONE file rewrite.
    async fn flush_table(&self, ident: &TableIdent) -> Result<()> {
        // Rotate the tail ONCE per flush, before the commit is built: new
        // appends land in a fresh segment, so a successful commit can delete
        // whole covered segments instead of head-truncating a live file.
        // Retries reuse the rotation; on failure the segments simply stay
        // until a later successful flush covers them.
        if let Some(tail) = &self.tail {
            tail.rotate(ident)?;
        }
        let mut conflicts: Vec<String> = Vec::new();
        for attempt in 1..=MAX_COMMIT_ATTEMPTS {
            // Snapshot the current pending prefix + keyed map WITHOUT
            // removing anything: the rows must stay readable through the
            // union view while the commit is in flight. New inserts append
            // behind the prefix; newer keyed writes overwrite by stamp.
            // `tail_mark` is the generation's exact watermark (taken under
            // the same lock, see snapshot_pending).
            let snap = self.state.snapshot_pending(ident);
            if snap.is_empty() {
                return Ok(());
            }
            let PendingSnapshot {
                batches,
                n_batches,
                keyed: keyed_snapshot,
                tail_mark,
                append_reservations: _append_reservations,
            } = snap;
            // LOAD-BEARING: reload the table metadata on EVERY attempt. The
            // fresh properties feed the generation_already_committed guard
            // below, and the fresh snapshot pins the commit's
            // assert-ref-snapshot-id CAS. Together these — NOT the tail's
            // one-writer lock, which is only best-effort boot-time
            // exclusion and releases with a dead tail connection — are
            // what make a flush racing a replacement writer on the same
            // tail unable to double-apply.
            let table = self
                .catalog
                .load_table(ident)
                .await
                .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
            // I1: this fresh load is covering metadata for every EARLIER
            // generation it contains — record the observation so their GC
            // unblocks even on write-only tables no scan ever overlays.
            if crate::freshness::provider(&crate::freshness::table_key(ident)).is_none()
                && !explicit_stale_reads()
            {
                self.state
                    .note_observed(ident, self.contained_in(ident, table.metadata()));
            }
            let pk = self.engine.pk_columns(&table)?;
            let rows: usize =
                batches.iter().map(|b| b.num_rows()).sum::<usize>() + keyed_snapshot.len();
            let ops = compose_flush_ops(ident, batches, &keyed_snapshot)?;
            // Record the drained tail sequence in the SAME atomic commit
            // (the exactly-once watermark boot replay filters against),
            // under THIS tail's namespaced key only. Never regress a
            // previously stamped value: after a full truncate + restart the
            // in-memory mark starts over from the floor, and a lower stamp
            // would re-open the double-apply window the watermark closes.
            let tail_props = match (&self.tail, tail_mark) {
                (Some(tail), Some(mark)) => {
                    let key = tail.watermark_property();
                    let prev = parse_watermark_property(
                        ident,
                        table.metadata().properties().get(key).map(String::as_str),
                    );
                    // Prepare-time already-committed guard: when the stamp
                    // in the metadata just loaded already covers this whole
                    // generation, an EARLIER flush of these same rows
                    // committed but its outcome came back ambiguous (POST
                    // error + failed disambiguation reload re-queued it).
                    // Re-posting would double-apply the rows. Run the
                    // Committed-arm bookkeeping instead: park the rows as a
                    // flushed generation tagged "covered at-or-before
                    // watermark <mark>" (L3) — NOT with a guessed snapshot
                    // id: the guard's branch head may POSTDATE the real
                    // commit, and a scan of an intermediate snapshot (own
                    // watermark < mark) must still overlay these rows while
                    // one at-or-past the real commit (watermark >= mark)
                    // must exclude them. Then sidecar + truncate the
                    // covered tail frames — the reload-failure residual
                    // heals on the next flush.
                    if generation_already_committed(prev, mark) {
                        tracing::warn!(
                            table = %ident,
                            rows,
                            tail_mark = mark,
                            committed_watermark = prev.unwrap_or_default(),
                            "flush generation is already covered by the committed \
                             tail watermark (an earlier ambiguous flush LANDED); \
                             skipping the post instead of double-applying"
                        );
                        self.state.move_pending_to_flushed_covered(
                            ident,
                            n_batches,
                            &keyed_snapshot,
                            mark,
                        );
                        tail_truncate_covered(self.tail.as_deref(), ident, tail_mark);
                        self.publish_watermark(ident, tail_mark);
                        return Ok(());
                    }
                    let stamped = prev.map_or(mark, |p| p.max(mark));
                    Some(HashMap::from([(key.to_string(), stamped.to_string())]))
                }
                _ => None,
            };
            let Some(prepared) = prepare_commit(
                &table,
                &ops,
                pk.as_deref(),
                self.engine.branch(),
                tail_props.as_ref(),
            )
            .await
            .map_err(|e| anyhow!("buffered flush of {ident} failed to prepare: {e:#}"))?
            else {
                // Zero net rows (e.g. a keyed delete of keys absent
                // everywhere): drop the snapshot, nothing to commit. The
                // covered tail frames also net zero rows on any future
                // replay, so forgetting them without a commit is safe.
                self.state
                    .drop_pending_prefix(ident, n_batches, &keyed_snapshot);
                tail_truncate_covered(self.tail.as_deref(), ident, tail_mark);
                self.publish_watermark(ident, tail_mark);
                return Ok(());
            };
            let snapshot_id = prepared.snapshot_id();
            // Tag the prefix as flushed(S) BEFORE posting: see the module
            // docs for why this ordering makes the union race-free.
            self.state
                .move_pending_to_flushed(ident, n_batches, &keyed_snapshot, snapshot_id);
            let prepared = Arc::new(prepared);
            if self.tail.is_none() {
                self.uncertain
                    .lock()
                    .expect("uncertain commit lock poisoned")
                    .insert(ident.clone(), vec![prepared.clone()]);
            }
            match self.engine.post_prepared(ident, &prepared).await {
                Ok(CommitOutcome::Committed) => {
                    self.uncertain
                        .lock()
                        .expect("uncertain commit lock poisoned")
                        .remove(ident);
                    // The commit carries the watermark, so the covered tail
                    // segments are dead weight from here on.
                    tail_truncate_covered(self.tail.as_deref(), ident, tail_mark);
                    self.publish_watermark(ident, tail_mark);
                    tracing::debug!(
                        table = %ident,
                        rows,
                        snapshot_id,
                        attempt,
                        "write-buffer flushed (group commit)"
                    );
                    return Ok(());
                }
                Ok(CommitOutcome::Conflict(msg)) => {
                    self.uncertain
                        .lock()
                        .expect("uncertain commit lock poisoned")
                        .remove(ident);
                    tracing::warn!(
                        table = %ident,
                        attempt,
                        "buffered flush conflict (409), retrying from fresh metadata: {msg}"
                    );
                    self.state.move_flushed_back_to_pending(ident, snapshot_id);
                    conflicts.push(msg);
                }
                Err(e) => {
                    if self.tail.is_none() && e.downcast_ref::<CommitUnknown>().is_some() {
                        // The generation remains flushed/charged and readable
                        // through the overlay. Settle it from the table's
                        // history, a bounded number of times: absence of the
                        // snapshot alone never authorizes a fresh commit, but
                        // a branch that moved past the asserted parent does.
                        match self.settle_bounded(ident).await {
                            Settled::Landed(_) => return Ok(()),
                            Settled::Rejected => {
                                conflicts.push(format!(
                                    "unknown outcome settled as not committed: {e:#}"
                                ));
                                continue;
                            }
                            // Still unknown: later flush ticks keep asking.
                            Settled::Stale | Settled::Unknown => return Err(e),
                        }
                    }
                    self.uncertain
                        .lock()
                        .expect("uncertain commit lock poisoned")
                        .remove(ident);
                    // Ambiguous outcome: a transport error / 5xx can follow
                    // a commit the catalog actually APPLIED, and re-queueing
                    // then double-applies the generation on the next tick.
                    // The tail watermark makes this detectable while alive:
                    // reload the metadata once, and if our own namespaced
                    // key already covers this generation's mark, the commit
                    // landed — treat it exactly as the Committed arm (the
                    // flushed(S) bookkeeping with the known snapshot id is
                    // already in place; just truncate, no re-queue). The
                    // mark cannot come from an OLDER commit: this
                    // generation holds at least one seq consumed after the
                    // last stamped watermark, and flush_lock serializes any
                    // newer one.
                    if let (Some(tail), Some(mark)) = (&self.tail, tail_mark) {
                        match tokio::time::timeout(
                            Duration::from_secs(5),
                            self.catalog.load_table(ident),
                        )
                        .await
                        {
                            Ok(Ok(fresh)) => {
                                let seen = parse_watermark_property(
                                    ident,
                                    fresh
                                        .metadata()
                                        .properties()
                                        .get(tail.watermark_property())
                                        .map(String::as_str),
                                );
                                if seen.is_some_and(|s| s >= mark) {
                                    tracing::warn!(
                                        table = %ident,
                                        rows,
                                        snapshot_id,
                                        tail_mark = mark,
                                        "flush POST errored but the committed tail \
                                         watermark covers this generation: the commit \
                                         LANDED — treating it as committed (no \
                                         re-queue, no double-apply): {e:#}"
                                    );
                                    tail_truncate_covered(self.tail.as_deref(), ident, tail_mark);
                                    self.publish_watermark(ident, tail_mark);
                                    return Ok(());
                                }
                            }
                            Ok(Err(load_err)) => tracing::warn!(
                                table = %ident,
                                "cannot reload metadata to disambiguate a failed flush \
                                 POST; re-queueing the generation (the prepare-time \
                                 already-committed guard resolves it on the next \
                                 flush): {load_err}"
                            ),
                            Err(_) => tracing::warn!(table = %ident,
                                "timed out reconciling the tail watermark; retained frames guard the next flush"),
                        }
                    }
                    self.state.move_flushed_back_to_pending(ident, snapshot_id);
                    return Err(e);
                }
            }
        }
        Err(anyhow!(
            "buffered flush of {ident} lost the optimistic-concurrency race \
             {MAX_COMMIT_ATTEMPTS} times; rows stay buffered for the next tick. Conflicts: {}",
            conflicts.join(" | ")
        ))
    }

    /// Settle an unknown buffered commit with up to [`SETTLE_ATTEMPTS`]
    /// history reads, [`SETTLE_DELAY`] apart (doubling), then apply the
    /// verdict ([`apply_settled`](Self::apply_settled)).
    async fn settle_bounded(&self, ident: &TableIdent) -> Settled {
        let mut delay = SETTLE_DELAY;
        let mut verdict = None;
        for attempt in 1..=SETTLE_ATTEMPTS {
            verdict = self.settle_once(ident).await;
            let unsettled = verdict.is_none_or(|(_, s)| matches!(s, Settled::Unknown));
            if !unsettled || attempt == SETTLE_ATTEMPTS {
                break;
            }
            tokio::time::sleep(delay).await;
            delay *= 2;
        }
        let Some((tag, settled)) = verdict else {
            return Settled::Unknown;
        };
        self.apply_settled(ident, tag, settled);
        settled
    }

    /// One settle read over the table's candidates
    /// ([`OverwriteEngine::settle_prepared`]). A [`Settled::Stale`] verdict
    /// rebases the generation ([`rebase_unsettled`](Self::rebase_unsettled)),
    /// so the result is never `Stale`. Returns the generation's tag (the
    /// original request's snapshot id) with the verdict, or `None` when the
    /// table has nothing unsettled.
    async fn settle_once(&self, ident: &TableIdent) -> Option<(i64, Settled)> {
        let candidates = self
            .uncertain
            .lock()
            .expect("uncertain commit lock poisoned")
            .get(ident)
            .cloned()?;
        let tag = candidates.first()?.snapshot_id();
        let settled = match self.engine.settle_prepared(ident, &candidates).await {
            Settled::Stale => self.rebase_unsettled(ident, &candidates).await,
            settled => settled,
        };
        Some((tag, settled))
    }

    /// No candidate of an unsettled generation can apply on the current
    /// metadata, although the branch still points at their parent: another
    /// client changed the current schema or default spec without committing
    /// data. Re-prepare the SAME rows on the current metadata. The new
    /// request asserts the same parent, so it and every earlier candidate
    /// stay mutually exclusive even if an older schema or spec id becomes
    /// current again and a delayed copy arrives. It joins the candidates
    /// BEFORE it is posted: from then on any of their snapshots settles the
    /// generation. When the rows cannot be prepared on the new schema (an
    /// incompatible change), the generation stays unknown, exactly as
    /// pending rows would fail their flush.
    async fn rebase_unsettled(
        &self,
        ident: &TableIdent,
        candidates: &[Arc<PreparedCommit>],
    ) -> Settled {
        let Some(original) = candidates.first() else {
            return Settled::Unknown;
        };
        if self.tail.is_some() || candidates.len() >= MAX_SETTLE_CANDIDATES {
            tracing::warn!(
                table = %ident,
                candidates = candidates.len(),
                "an unsettled buffered commit was rebased too many times; it stays unknown"
            );
            return Settled::Unknown;
        }
        let tag = original.snapshot_id();
        let Some((batches, keyed)) = self.state.flushed_rows(ident, tag) else {
            return Settled::Unknown;
        };
        let rebased = async {
            let table = tokio::time::timeout(SETTLE_LOAD_TIMEOUT, self.catalog.load_table(ident))
                .await
                .map_err(|_| anyhow!("timed out loading {ident}"))?
                .map_err(|e| anyhow!("failed to load table {ident}: {e}"))?;
            let pk = self.engine.pk_columns(&table)?;
            let ops = compose_flush_ops(ident, batches, &keyed)?;
            prepare_commit(&table, &ops, pk.as_deref(), self.engine.branch(), None).await
        }
        .await;
        let prepared = match rebased {
            Ok(Some(prepared)) => Arc::new(prepared),
            Ok(None) => return Settled::Unknown,
            Err(error) => {
                tracing::warn!(
                    table = %ident,
                    snapshot_id = tag,
                    "cannot rebase an unsettled buffered commit onto the table's new schema \
                     or spec; it stays unknown: {error:#}"
                );
                return Settled::Unknown;
            }
        };
        // Exclusive only if it asserts the very same table and parent; the
        // branch or the table may have changed since the settle read.
        if !same_fence(original.request(), prepared.request()) {
            return Settled::Unknown;
        }
        {
            let mut uncertain = self
                .uncertain
                .lock()
                .expect("uncertain commit lock poisoned");
            match uncertain.get_mut(ident) {
                Some(current) if current.first().map(|c| c.snapshot_id()) == Some(tag) => {
                    current.push(prepared.clone());
                }
                _ => return Settled::Unknown,
            }
        }
        tracing::warn!(
            table = %ident,
            snapshot_id = tag,
            rebased_snapshot_id = prepared.snapshot_id(),
            "an unsettled buffered commit no longer matches the table's current schema or \
             spec; posting its rows rebased onto the same parent"
        );
        match self.engine.post_prepared(ident, &prepared).await {
            Ok(CommitOutcome::Committed) => Settled::Landed(prepared.snapshot_id()),
            Ok(CommitOutcome::Conflict(_)) => {
                // A 409 is definite: this copy never applied and never will.
                if let Some(current) = self
                    .uncertain
                    .lock()
                    .expect("uncertain commit lock poisoned")
                    .get_mut(ident)
                {
                    current.retain(|c| c.snapshot_id() != prepared.snapshot_id());
                }
                Settled::Unknown
            }
            Err(error) => {
                tracing::warn!(table = %ident, "posting a rebased buffered commit failed: {error:#}");
                Settled::Unknown
            }
        }
    }

    /// Apply a settle verdict to a retained generation, so the table is
    /// unblocked whichever way it went. Landed: the flushed generation is
    /// tagged with the snapshot that landed (a rebased candidate's, if that
    /// copy won), and only the quarantine lifts. Rejected: the generation's
    /// rows go back to pending and the next flush commits them afresh (no
    /// candidate can ever apply). `tag` is the original request's snapshot
    /// id. Returns whether the commit is still unknown (the table stays
    /// quarantined).
    fn apply_settled(&self, ident: &TableIdent, tag: i64, settled: Settled) -> bool {
        match settled {
            Settled::Stale | Settled::Unknown => return true,
            Settled::Landed(snapshot_id) => {
                tracing::warn!(
                    table = %ident,
                    snapshot_id,
                    "buffered commit with an unknown outcome LANDED (its snapshot is in \
                     the table history); the table is unblocked"
                );
                if snapshot_id != tag {
                    self.state.retag_flushed(ident, tag, snapshot_id);
                }
            }
            Settled::Rejected => {
                tracing::warn!(
                    table = %ident,
                    snapshot_id = tag,
                    "buffered commit with an unknown outcome did NOT land (the branch \
                     moved past its parent without it); its rows are re-queued"
                );
                self.state.move_flushed_back_to_pending(ident, tag);
            }
        }
        let mut uncertain = self
            .uncertain
            .lock()
            .expect("uncertain commit lock poisoned");
        if uncertain
            .get(ident)
            .and_then(|candidates| candidates.first())
            .is_some_and(|p| p.snapshot_id() == tag)
        {
            uncertain.remove(ident);
        }
        false
    }

    /// Drop flushed generations no scan can still need: covering metadata
    /// was OBSERVED (a scan overlay excluded them or a flush load contained
    /// them — I1) AND they are older than [`FLUSHED_GC`] (module docs: the
    /// metadata-load -> overlay-take window inside one scan is
    /// microseconds; FLUSHED_GC is 30 s). An unobserved generation is
    /// retained regardless of age — the stale-serve default may still be
    /// serving pre-commit metadata during a catalog outage, and its rows
    /// must not vanish from union reads.
    fn gc_flushed(&self) {
        self.state
            .retain_flushed(|g| !flushed_gen_expired(g, FLUSHED_GC));
    }
}

/// Compose one flush window: pending inserts first, then ONE delete
/// covering every keyed key (updated AND deleted), then the replacement
/// rows of the upserts. `prepare_commit` folds each Append through every
/// LATER Dml op, so ordering is semantic.
fn compose_flush_ops(
    ident: &TableIdent,
    batches: Vec<RecordBatch>,
    keyed: &[(Vec<u8>, u64, KeyedOp)],
) -> Result<Vec<TableOp>> {
    let mut ops: Vec<TableOp> = Vec::with_capacity(3);
    if !batches.is_empty() {
        ops.push(TableOp::Append(batches));
    }
    if !keyed.is_empty() {
        let key_rows: Vec<RecordBatch> =
            keyed.iter().map(|(_, _, op)| op.key_row.clone()).collect();
        let keys_batch = arrow::compute::concat_batches(&key_rows[0].schema(), &key_rows)
            .map_err(|e| anyhow!("cannot concatenate keyed keys: {e}"))?;
        let predicate = keyed::render_keys_predicate(&keys_batch)?;
        ops.push(TableOp::Dml(DmlStatement {
            kind: DmlKind::Delete,
            namespace: ident.namespace().clone().inner().join("."),
            table: ident.name().to_string(),
            alias: None,
            predicate: Some(predicate),
        }));
        let upserts: Vec<RecordBatch> = keyed
            .iter()
            .filter_map(|(_, _, op)| match &op.kind {
                KeyedKind::Upsert(row) => Some(row.clone()),
                KeyedKind::Delete => None,
            })
            .collect();
        if !upserts.is_empty() {
            ops.push(TableOp::Append(upserts));
        }
    }
    Ok(ops)
}

/// Without a registered freshness provider we cannot advance an optional
/// stale-read cache, so only a scan can safely observe its overlay for GC.
fn explicit_stale_reads() -> bool {
    std::env::var("ICEGRES_STALE_READ_ON_CATALOG_ERROR")
        .ok()
        .is_some_and(|raw| matches!(raw.trim(), "1" | "true" | "on" | "yes"))
}

/// The GC predicate for one flushed generation (I1): expired only once
/// covering metadata has been OBSERVED for it and it has aged past
/// `gc_age`. Age is the secondary condition; observation is the primary
/// (see [`FlushedGen::observed`]).
fn flushed_gen_expired(flushed_gen: &FlushedGen, gc_age: Duration) -> bool {
    flushed_gen.observed && flushed_gen.committed_at.elapsed() >= gc_age
}

/// Floor a table's next tail sequence from its watermark SIDECAR alone —
/// the boot-replay path for a FRAMELESS tail dir whose table failed to
/// load from the catalog (needs no catalog: the sidecar is a local file).
/// Without it, a full truncate + restart + transiently unloadable table
/// would restart numbering at 1 UNDER the committed watermark, and the
/// next crash-replay would silently drop freshly acked rows as covered.
fn apply_sidecar_seq_floor(
    tail: &dyn TailStore,
    ident: &TableIdent,
    sidecar: Option<u64>,
) -> Result<()> {
    match sidecar {
        Some(w) => tail.ensure_seq_floor(ident, w + 1),
        None => Ok(()),
    }
}

/// Whether the watermark already stamped in table metadata (`prev`) covers
/// a generation about to be posted (whose highest tail seq is `mark`).
/// Sequence numbers are only ever consumed ABOVE the last stamped
/// watermark (the boot floor plus the never-regress stamp guarantee it),
/// so full coverage can only mean an earlier flush of exactly these rows
/// COMMITTED but its outcome came back ambiguous and the generation was
/// re-queued — posting it again would double-apply.
fn generation_already_committed(prev: Option<u64>, mark: u64) -> bool {
    prev.is_some_and(|p| p >= mark)
}

/// After a flush generation is safely committed (or netted out to zero
/// rows), record the covered watermark in the sidecar (the second gate
/// against a foreign writer dropping the table property) and forget its
/// tail frames. Neither failure ever fails the flush (the committed
/// watermark keeps replay exactly-once regardless), but a FAILED watermark
/// record SKIPS the truncate: deleting the frames anyway could leave a
/// table — on its very first flush — with NEITHER frames NOR a watermark
/// row in the durable store, so replay would not report the table at all,
/// the `icegres.tail-seq.<id>` property floor would never be applied, and
/// post-restart sequences would restart UNDER the committed watermark (the
/// next crash-replay then silently drops those acked rows as covered).
/// Keeping the frames instead is a bounded leak with zero loss: replay
/// neutralizes them via the in-commit property watermark.
fn tail_truncate_covered(tail: Option<&dyn TailStore>, ident: &TableIdent, mark: Option<u64>) {
    let (Some(tail), Some(upto_seq)) = (tail, mark) else {
        return;
    };
    if let Err(e) = tail.record_watermark(ident, upto_seq) {
        tracing::warn!(
            table = %ident,
            upto_seq,
            "cannot record the tail watermark sidecar; SKIPPING the covered-frame \
             truncate for this generation so the table cannot vanish from the \
             durable store (frames stay until a later flush covers them; replay \
             drops them via the committed watermark — bounded leak, zero loss): {e:#}"
        );
        return;
    }
    if let Err(e) = tail.truncate(ident, upto_seq) {
        tracing::warn!(
            table = %ident,
            upto_seq,
            "tail truncate after commit failed (segments leak until a later flush \
             covers them; replay stays exact via the committed watermark): {e:#}"
        );
    }
}

// ---------------------------------------------------------------------------
// The hook
// ---------------------------------------------------------------------------

/// Query hook for buffered write mode. Must be FIRST in the hook chain:
///
/// * autocommit INSERT (no open transaction, PK enforcement off) is acked
///   from the buffer;
/// * autocommit UPDATE/DELETE by exact PK equality on an opted-in keyed
///   table (`icegres.tail-upsert`) is acked from the keyed tail;
/// * ordering fences (non-keyed UPDATE/DELETE, BEGIN, DDL, PK-enforced
///   INSERT) flush synchronously and fall through (`None`) to their normal
///   handler;
/// * everything else (SELECT, SET/SHOW, COMMIT/ROLLBACK, statements on a
///   connection with an open transaction) passes through untouched — reads
///   get buffer visibility via the union in `cache.rs`, transactions flushed
///   at BEGIN and then run on committed state (snapshot isolation).
pub struct BufferHook {
    buffer: Arc<WriteBuffer>,
    registry: Arc<TxnRegistry>,
    /// With `--enforce-pk`, INSERTs must keep their check-then-commit path:
    /// buffering is bypassed (flush-fence first so checks see acked rows).
    enforce_pk: bool,
}

impl BufferHook {
    pub fn new(buffer: Arc<WriteBuffer>, registry: Arc<TxnRegistry>, enforce_pk: bool) -> Self {
        Self {
            buffer,
            registry,
            enforce_pk,
        }
    }

    /// Plan the INSERT (identical rules to the stock path: column-list
    /// reordering, NULL filling, coercion), buffer the rows, ack.
    async fn buffered_insert(
        &self,
        stmt: &Statement,
        shared: &SessionContext,
        params: Option<&ParamValues>,
    ) -> Result<Response> {
        // ICEGRES_QUERY_TIMING tail-ack budget: `insert_plan` = shaping the
        // rows through DataFusion, `buffer_ack_total` = the whole buffered
        // ack (plan + durable tail append + bookkeeping). Cached bool when
        // unset (timing.rs).
        let timing = crate::timing::enabled();
        let ack_started = timing.then(std::time::Instant::now);
        // Target must be a real Iceberg table (planning through the shared
        // context also validates this — insert_target is the cheap check).
        let ident = insert_target(stmt)?;
        let (plan_ident, batches) = plan_insert_rows(shared, stmt, params).await?;
        if let Some(t) = ack_started {
            crate::timing::record("insert_plan", t.elapsed());
        }
        anyhow::ensure!(
            plan_ident == ident,
            "INSERT target resolution mismatch: {plan_ident} vs {ident}"
        );
        let rows = self.buffer.buffer_insert(&ident, batches).await?;
        if let Some(t) = ack_started {
            crate::timing::record("buffer_ack_total", t.elapsed());
        }
        Ok(Response::Execution(
            Tag::new("INSERT").with_oid(0).with_rows(rows),
        ))
    }

    /// Shared dispatch for both wire protocols. `None` = fall through.
    async fn dispatch(
        &self,
        stmt: &Statement,
        shared: &SessionContext,
        client: &(dyn ClientInfo + Send + Sync),
        params: Option<&ParamValues>,
    ) -> Option<PgWireResult<Response>> {
        // A connection with an open transaction is owned by TxnHook.
        if self.registry.active(client.socket_addr()) {
            return None;
        }
        match stmt {
            Statement::Insert(_) if !self.enforce_pk => Some(
                self.buffered_insert(stmt, shared, params)
                    .await
                    .map_err(|e| buffer_error(&e)),
            ),
            // Pass-throughs that need no fence: reads see the buffer via
            // the union view; SET/SHOW are session-local; COMMIT/ROLLBACK
            // without a transaction are warnings/no-ops.
            Statement::Query(_)
            | Statement::Explain { .. }
            | Statement::Set { .. }
            | Statement::ShowVariable { .. }
            | Statement::ShowStatus { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. } => None,
            // UPDATE/DELETE: exact-PK-equality statements on an opted-in
            // table (icegres.tail-upsert + icegres.primary-key, durable
            // tail attached) ack from the keyed tail — no fence, no COW
            // commit until the flush window. Anything else on a
            // keyed-ACTIVATED table runs fence + synchronous execution
            // under the table's keyed-serial lock (L1 — a concurrent keyed
            // RMW must not clobber the committed sync write); anything else
            // again (incl. bind parameters, which the DML engine rejects
            // downstream) falls through to the fence below.
            Statement::Update { .. } | Statement::Delete(_) => {
                let has_params = params.is_some_and(|p| match p {
                    ParamValues::List(l) => !l.is_empty(),
                    ParamValues::Map(m) => !m.is_empty(),
                });
                if !has_params {
                    match self.buffer.try_keyed_dml(stmt, shared).await {
                        Ok(Some(resp)) => return Some(Ok(resp)),
                        Ok(None) => {} // not keyed-shaped: sync path below
                        Err(e) => return Some(Err(buffer_error(&e))),
                    }
                    match self.buffer.try_serialized_sync_dml(stmt).await {
                        Ok(Some(resp)) => return Some(Ok(resp)),
                        Ok(None) => {} // not keyed-activated: plain fence
                        Err(e) => return Some(Err(buffer_error(&e))),
                    }
                }
                self.fence().await
            }
            // Everything else — BEGIN, DDL, PK-enforced INSERT, COPY, ... —
            // is an ordering fence: acked rows must be committed before it
            // runs on its normal path. Property-changing DDL additionally
            // invalidates the keyed-activation cache (S5), so an
            // `ALTER TABLE ... icegres.tail-upsert` through this server is
            // honored by the very next statement.
            _ => {
                if matches!(
                    stmt,
                    Statement::AlterTable { .. }
                        | Statement::Drop { .. }
                        | Statement::CreateTable(_)
                ) {
                    self.buffer.invalidate_activation();
                }
                self.fence().await
            }
        }
    }

    /// The ordering fence: force a synchronous flush of every pending row
    /// and keyed op, then fall through (`None`) to the statement's normal
    /// handler. A flush failure is the statement's error.
    async fn fence(&self) -> Option<PgWireResult<Response>> {
        if self.buffer.has_pending() {
            if let Err(e) = self.buffer.flush_now().await {
                return Some(Err(dml::engine_error(&anyhow!(
                    "write-buffer flush (required before this statement) failed: {e:#}"
                ))));
            }
        }
        None
    }
}

#[async_trait]
impl QueryHook for BufferHook {
    async fn handle_simple_query(
        &self,
        statement: &Statement,
        session_context: &SessionContext,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        self.dispatch(statement, session_context, client, None)
            .await
    }

    async fn handle_extended_parse_query(
        &self,
        _sql: &Statement,
        _session_context: &SessionContext,
        _client: &(dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<LogicalPlan>> {
        // The default planner plans INSERT fine; execution is intercepted in
        // handle_extended_query (same pattern as TxnHook::autocommit_insert).
        None
    }

    async fn handle_extended_query(
        &self,
        statement: &Statement,
        _logical_plan: &LogicalPlan,
        params: &ParamValues,
        session_context: &SessionContext,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        self.dispatch(statement, session_context, client, Some(params))
            .await
    }
}

// ---------------------------------------------------------------------------
// Unit tests — the union-read state machine (BufferState).
//
// These exercise the one genuinely subtle property of buffered mode: a scan
// must see every buffered row EXACTLY once regardless of where the flusher is
// (idle, mid-commit, just-conflicted). BufferState has no catalog/engine
// dependency, so the whole flush race is testable offline with hand-built
// batches and a closure standing in for the "is this snapshot in the metadata
// the scan just loaded?" test.
// ---------------------------------------------------------------------------
#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};

    fn field(name: &str, data_type: DataType, nullable: bool, id: i32) -> Field {
        Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
            "PARQUET:field_id".to_string(),
            id.to_string(),
        )]))
    }

    fn schema() -> ArrowSchemaRef {
        Arc::new(Schema::new(vec![field("id", DataType::Int64, false, 1)]))
    }

    fn ident() -> TableIdent {
        TableIdent::from_strs(["demo", "t"]).unwrap()
    }

    fn batch(sch: &ArrowSchemaRef, vals: &[i64]) -> RecordBatch {
        RecordBatch::try_new(sch.clone(), vec![Arc::new(Int64Array::from(vals.to_vec()))]).unwrap()
    }

    #[test]
    fn admission_rejects_changed_field_ids_before_tail_staging() {
        let st = BufferState::default();
        let tail = MockTail::default();
        st.append(
            &ident(),
            Some(schema()),
            &[batch(&schema(), &[1])],
            None,
            None,
        )
        .unwrap();
        let evolved = Arc::new(Schema::new(vec![field("id", DataType::Int64, false, 2)]));
        let before = st.budget.used.load(Ordering::Acquire);
        let err = st
            .append(
                &ident(),
                Some(evolved.clone()),
                &[batch(&evolved, &[2])],
                Some(&tail),
                None,
            )
            .unwrap_err();
        assert!(err.to_string().contains("field id"));
        assert!(tail.appends.lock().unwrap().is_empty());
        assert_eq!(st.budget.used.load(Ordering::Acquire), before);
        assert_eq!(
            ids(&st.overlay_with(&ident(), |_| false).unwrap().unwrap()),
            vec![1]
        );
    }

    #[test]
    fn admission_configuration_is_finite_and_rejects_invalid_values() {
        assert_eq!(buffer_limit(None).unwrap(), DEFAULT_MAX_BYTES);
        assert_eq!(buffer_limit(Some(" 4096 ")).unwrap(), 4096);
        for value in ["0", "-1", "", "1.5", "18446744073709551616000"] {
            assert!(buffer_limit(Some(value)).is_err(), "accepted {value:?}");
        }
    }

    #[test]
    fn admission_rejects_a_wide_row_before_tail_staging_or_replay_mutation() {
        let st = BufferState::with_limit(4096);
        let tail = MockTail::default();
        let wide = krow(1, &"x".repeat(16 * 1024));
        let error = st
            .append(
                &ident(),
                Some(kschema()),
                std::slice::from_ref(&wide),
                Some(&tail),
                None,
            )
            .unwrap_err();
        assert!(error.downcast_ref::<BufferCapacityError>().is_some());
        assert!(tail.appends.lock().unwrap().is_empty());
        assert!(!st.has_pending());
        assert_eq!(st.budget.used.load(Ordering::Relaxed), 0);
        match buffer_error(&error.context("buffered INSERT")) {
            PgWireError::UserError(info) => assert_eq!(info.code, "53200"),
            other => panic!("expected resource error, got {other:?}"),
        }

        // An already acknowledged frame must remain available when recovery
        // cannot fit it. Replay never rewrites or truncates that frame.
        let seq = tail
            .append(&ident(), TailOpKind::Append, std::slice::from_ref(&wide))
            .unwrap();
        assert!(st
            .append(&ident(), Some(kschema()), &[wide], None, Some(seq))
            .is_err());
        assert_eq!(tail.appends.lock().unwrap().len(), 1);
        assert!(tail.truncates.lock().unwrap().is_empty());
        assert_eq!(st.budget.used.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn admission_accounts_for_arrow_backing_buffers_and_deduplicates_slices() {
        let source = kbatch(&[(1, "x"), (2, &"y".repeat(16 * 1024))]);
        let slice = source.slice(0, 1);
        let mut footprint = WriteFootprint::default();
        footprint.batch(&slice).unwrap();
        let one = footprint.total().unwrap();
        assert!(
            one >= 16 * 1024,
            "one-row slice retains the wide backing buffer"
        );
        let mut footprint = WriteFootprint::default();
        footprint.batch(&slice).unwrap();
        footprint.batch(&source.slice(1, 1)).unwrap();
        let two = footprint.total().unwrap();
        assert!(
            two < 2 * one,
            "shared allocation must not be charged per slice"
        );
    }

    #[test]
    fn admission_charge_survives_flush_conflict_retention_and_inflight_snapshot() {
        let sch = schema();
        let rows = batch(&sch, &[1, 2]);
        let measure = BufferState::default();
        measure
            .append(
                &ident(),
                Some(sch.clone()),
                std::slice::from_ref(&rows),
                None,
                None,
            )
            .unwrap();
        let limit = measure.budget.used.load(Ordering::Relaxed);
        let st = BufferState::with_limit(limit);
        st.append(
            &ident(),
            Some(sch.clone()),
            std::slice::from_ref(&rows),
            None,
            None,
        )
        .unwrap();
        let other = TableIdent::from_strs(["demo", "another"]).unwrap();
        assert!(st
            .append(
                &other,
                Some(sch.clone()),
                std::slice::from_ref(&rows),
                None,
                None
            )
            .is_err());
        let snapshot = st.snapshot_pending(&ident());
        st.move_pending_to_flushed(&ident(), snapshot.n_batches, &[], 7);
        assert_eq!(st.budget.used.load(Ordering::Relaxed), limit);
        st.move_flushed_back_to_pending(&ident(), 7);
        assert_eq!(st.budget.used.load(Ordering::Relaxed), limit);
        st.move_pending_to_flushed(&ident(), snapshot.n_batches, &[], 8);
        st.retain_flushed(|g| !flushed_gen_expired(g, Duration::ZERO));
        assert_eq!(
            st.budget.used.load(Ordering::Relaxed),
            limit,
            "unobserved generation remains charged"
        );
        st.note_observed(&ident(), |_| true);
        st.retain_flushed(|g| !flushed_gen_expired(g, Duration::ZERO));
        assert_eq!(
            st.budget.used.load(Ordering::Relaxed),
            limit,
            "in-flight snapshot still owns the allocation"
        );
        drop(snapshot);
        assert_eq!(st.budget.used.load(Ordering::Relaxed), 0);
        st.append(&other, Some(sch), &[rows], None, None).unwrap();
    }

    #[test]
    fn admission_releases_failed_tail_writes_and_retains_displaced_keyed_data() {
        let st = BufferState::default();
        let sch = schema();
        let tail = MockTail::default();
        tail.fail_appends.store(true, Ordering::SeqCst);
        assert!(st
            .append(
                &ident(),
                Some(sch.clone()),
                &[batch(&sch, &[1])],
                Some(&tail),
                None
            )
            .is_err());
        assert_eq!(st.budget.used.load(Ordering::Relaxed), 0);
        assert!(st
            .append(
                &ident(),
                Some(sch.clone()),
                &[batch(&sch, &[1])],
                Some(&FailWaitTail::default()),
                None
            )
            .is_err());
        assert_eq!(st.budget.used.load(Ordering::Relaxed), 0);

        let keyed = BufferState::default();
        write_upsert(&keyed, 1, "old", None);
        let before = keyed.budget.used.load(Ordering::Relaxed);
        let error = keyed
            .keyed_write(
                &ident(),
                Some(kschema()),
                &pk(),
                key_of(1),
                KeyedOp {
                    key_row: key_row(1),
                    kind: KeyedKind::Upsert(krow(1, "replacement")),
                    seq: None,
                    _reservation: None,
                },
                Some(&FailWaitTail::default()),
            )
            .unwrap_err();
        assert!(error.to_string().contains("wait failed"));
        assert_eq!(upserted_val(&keyed, 1), "old");
        assert_eq!(keyed.budget.used.load(Ordering::Relaxed), before);
        let snapshot = keyed.snapshot_pending(&ident());
        write_upsert(&keyed, 1, "new", None);
        assert!(
            keyed.budget.used.load(Ordering::Relaxed) > before,
            "replaced row remains owned by in-flight snapshot"
        );
        drop(snapshot);
        assert_eq!(keyed.budget.used.load(Ordering::Relaxed), before);
    }

    #[test]
    fn admission_reclaims_idle_committed_generations_only_after_observation() {
        let st = BufferState::default();
        let sch = schema();
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1])],
            None,
            None,
        )
        .unwrap();
        st.move_pending_to_flushed(&ident(), 1, &[], 7);
        assert!(st.observation_candidates().is_empty());
        {
            let mut tables = st.tables.lock().unwrap();
            tables.get_mut(&ident()).unwrap().flushed[0].committed_at = Instant::now() - FLUSHED_GC;
        }
        assert_eq!(st.observation_candidates(), vec![ident()]);
        st.retain_flushed(|g| !flushed_gen_expired(g, FLUSHED_GC));
        assert!(st.budget.used.load(Ordering::Relaxed) > 0);
        st.note_observed(&ident(), |_| true);
        assert!(st.observation_candidates().is_empty());
        st.retain_flushed(|g| !flushed_gen_expired(g, FLUSHED_GC));
        assert_eq!(st.budget.used.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn admission_reservation_releases_on_task_cancellation() {
        let budget = Arc::new(WriteBudget::new(64));
        let (ready, wait) = tokio::sync::oneshot::channel();
        let task_budget = budget.clone();
        let task = tokio::spawn(async move {
            let _reservation = task_budget.reserve(64).unwrap();
            ready.send(()).unwrap();
            futures::future::pending::<()>().await;
        });
        wait.await.unwrap();
        assert!(budget.reserve(1).is_err());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
        assert!(budget.reserve(usize::MAX).is_err());
    }

    #[test]
    fn admission_concurrent_reservations_cannot_exceed_the_global_limit() {
        let budget = Arc::new(WriteBudget::new(64));
        let barrier = Arc::new(std::sync::Barrier::new(9));
        let successful = Arc::new(AtomicUsize::new(0));
        let workers: Vec<_> = (0..8)
            .map(|_| {
                let (budget, barrier, successful) =
                    (budget.clone(), barrier.clone(), successful.clone());
                std::thread::spawn(move || {
                    let reserved = budget.reserve(32);
                    if reserved.is_ok() {
                        successful.fetch_add(1, Ordering::Relaxed);
                    }
                    barrier.wait();
                    barrier.wait();
                    drop(reserved);
                })
            })
            .collect();
        barrier.wait();
        assert_eq!(successful.load(Ordering::Relaxed), 2);
        assert_eq!(budget.used.load(Ordering::Relaxed), 64);
        barrier.wait();
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
    }

    /// The old 3-tuple view of a pending snapshot (most tests only need
    /// the append side).
    fn snap3(st: &BufferState) -> (Vec<RecordBatch>, usize, Option<u64>) {
        let s = st.snapshot_pending(&ident());
        (s.batches, s.n_batches, s.tail_mark)
    }

    /// Flatten an overlay's batches into the id column, in order.
    fn ids(ov: &Overlay) -> Vec<i64> {
        let mut out = Vec::new();
        for b in &ov.batches {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column is Int64");
            out.extend(col.values().iter().copied());
        }
        out
    }

    // Overlay of pending rows always includes them: nothing is committed yet.
    #[test]
    fn overlay_sees_all_pending() {
        let st = BufferState::default();
        let sch = schema();
        let (rows, total, _) = st
            .append(
                &ident(),
                Some(sch.clone()),
                &[batch(&sch, &[1, 2, 3])],
                None,
                None,
            )
            .unwrap();
        assert_eq!((rows, total), (3, 3));
        assert!(st.has_pending());
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("pending rows present");
        assert_eq!(ids(&ov), vec![1, 2, 3]);
    }

    // The flush race: once the prefix is tagged flushed(S), a scan whose
    // metadata already contains S must NOT re-add those rows (the committed
    // scan has them) — but a scan whose metadata predates S MUST see them via
    // the flushed generation, so no row is ever lost mid-commit.
    #[test]
    fn flushed_generation_excluded_iff_metadata_sees_it() {
        let st = BufferState::default();
        let sch = schema();
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1, 2])],
            None,
            None,
        )
        .unwrap();
        let (_batches, n, _) = snap3(&st);
        assert_eq!(n, 1); // one batch
        let s: i64 = 4242;
        st.move_pending_to_flushed(&ident(), n, &[], s);
        // No pending rows left; the rows now live only in flushed(S).
        assert!(!st.has_pending());
        // Scan whose metadata already contains S: committed scan has the rows,
        // so the overlay must add NOTHING.
        assert!(st
            .overlay_with(&ident(), |c| *c == GenCommit::Snapshot(s))
            .unwrap()
            .is_none());
        // Scan whose metadata predates S: the committed scan lacks the rows,
        // so the overlay must supply them from the flushed generation.
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("unseen flushed gen");
        assert_eq!(ids(&ov), vec![1, 2]);
    }

    // A conflicted/failed post moves the flushed generation BACK to the FRONT
    // of pending, preserving insert order relative to rows appended meanwhile,
    // and never enters the catalog — so the rows stay readable throughout.
    #[test]
    fn conflict_restores_pending_order_at_front() {
        let st = BufferState::default();
        let sch = schema();
        // Buffer A=[1], B=[2] -> pending [A,B].
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1])],
            None,
            None,
        )
        .unwrap();
        st.append(&ident(), None, &[batch(&sch, &[2])], None, None)
            .unwrap();
        let (_b, n, _) = snap3(&st);
        assert_eq!(n, 2);
        let s: i64 = 99;
        st.move_pending_to_flushed(&ident(), n, &[], s);
        // A new insert C=[3] lands while the commit is "in flight".
        st.append(&ident(), None, &[batch(&sch, &[3])], None, None)
            .unwrap();
        // Commit conflicts: restore the flushed prefix to the front.
        st.move_flushed_back_to_pending(&ident(), s);
        // Row accounting and order: [1,2] restored ahead of [3].
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("rows present");
        assert_eq!(ids(&ov), vec![1, 2, 3]);
        // And with the (now-abandoned) S considered committed, the flushed gen
        // is gone from flushed (it was moved back), so all three are pending.
        let ov2 = st
            .overlay_with(&ident(), |c| *c == GenCommit::Snapshot(s))
            .unwrap()
            .expect("rows present");
        assert_eq!(ids(&ov2), vec![1, 2, 3]);
    }

    // Dropping the committed prefix (the zero-net-rows / success bookkeeping)
    // removes exactly those rows and their row count.
    #[test]
    fn drop_prefix_removes_committed_rows() {
        let st = BufferState::default();
        let sch = schema();
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1, 2, 3])],
            None,
            None,
        )
        .unwrap();
        let (_b, n, _) = snap3(&st);
        st.drop_pending_prefix(&ident(), n, &[]);
        assert!(!st.has_pending());
        assert!(st.overlay_with(&ident(), |_| false).unwrap().is_none());
    }

    // GC drops flushed generations by predicate (real code: older than
    // FLUSHED_GC). A kept generation still overlays for pre-S scans.
    #[test]
    fn retain_flushed_by_predicate() {
        let st = BufferState::default();
        let sch = schema();
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[7])],
            None,
            None,
        )
        .unwrap();
        let (_b, n, _) = snap3(&st);
        let s: i64 = 5;
        st.move_pending_to_flushed(&ident(), n, &[], s);
        // Keep-everything predicate: generation survives, still overlays.
        st.retain_flushed(|_| true);
        assert_eq!(
            ids(&st.overlay_with(&ident(), |_| false).unwrap().unwrap()),
            vec![7]
        );
        // Drop-everything predicate (stands in for "too old"): gone.
        st.retain_flushed(|_| false);
        assert!(st.overlay_with(&ident(), |_| false).unwrap().is_none());
    }

    // FIX (I1): a flushed generation may only be GC'd once covering
    // metadata was OBSERVED for it. Commit gen S, never observe post-S
    // metadata: even arbitrarily far past FLUSHED_GC (gc_age zero stands in
    // for "any age has elapsed") the generation is retained and the overlay
    // still supplies its rows — the stale-serve default may be serving
    // pre-S metadata through a catalog outage, and the committed rows must
    // not vanish mid-outage. Observing post-S metadata (a scan overlay that
    // excludes the generation) unblocks the GC.
    #[test]
    fn unobserved_flushed_gen_survives_gc_until_metadata_is_observed() {
        let st = BufferState::default();
        let sch = schema();
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1, 2])],
            None,
            None,
        )
        .unwrap();
        let (_b, n, _) = snap3(&st);
        let s: i64 = 11;
        st.move_pending_to_flushed(&ident(), n, &[], s);
        // Never observed: the production predicate must keep it at ANY age.
        st.retain_flushed(|g| !flushed_gen_expired(g, Duration::ZERO));
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("unobserved generation must still overlay");
        assert_eq!(ids(&ov), vec![1, 2]);
        // A scan whose metadata contains S excludes the generation AND
        // records the observation...
        assert!(st
            .overlay_with(&ident(), |c| *c == GenCommit::Snapshot(s))
            .unwrap()
            .is_none());
        // ...after which age alone may GC it.
        st.retain_flushed(|g| !flushed_gen_expired(g, Duration::ZERO));
        assert!(st.overlay_with(&ident(), |_| false).unwrap().is_none());
    }

    // FIX (I1): age stays the SECONDARY condition — an observed-but-young
    // generation is retained (pre-S scans mid-flight may still overlay it),
    // and note_observed (the flusher's fresh-load path) records the
    // observation without taking an overlay.
    #[test]
    fn observed_generation_still_respects_the_age_condition() {
        let st = BufferState::default();
        let sch = schema();
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[7])],
            None,
            None,
        )
        .unwrap();
        let (_b, n, _) = snap3(&st);
        let s: i64 = 12;
        st.move_pending_to_flushed(&ident(), n, &[], s);
        // The flusher's next-attempt load contains S: observed, no overlay
        // involved.
        st.note_observed(&ident(), |c| *c == GenCommit::Snapshot(s));
        // Observed but YOUNG (the real 30 s threshold): retained.
        st.retain_flushed(|g| !flushed_gen_expired(g, FLUSHED_GC));
        assert_eq!(
            ids(&st.overlay_with(&ident(), |_| false).unwrap().unwrap()),
            vec![7]
        );
        // Observed and past the age: GC'd.
        st.retain_flushed(|g| !flushed_gen_expired(g, Duration::ZERO));
        assert!(st.overlay_with(&ident(), |_| false).unwrap().is_none());
    }

    // pending_idents reports only tables with pending rows; moving to flushed
    // clears a table from the flush work list.
    #[test]
    fn pending_idents_tracks_flush_worklist() {
        let st = BufferState::default();
        let sch = schema();
        assert!(st.pending_idents().is_empty());
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1])],
            None,
            None,
        )
        .unwrap();
        assert_eq!(st.pending_idents(), vec![ident()]);
        let (_b, n, _) = snap3(&st);
        st.move_pending_to_flushed(&ident(), n, &[], 1);
        assert!(st.pending_idents().is_empty()); // pending drained into flushed
    }

    // -----------------------------------------------------------------------
    // Durable-tail wiring (mock TailStore): the insert path appends durably
    // BEFORE rows enter pending, the flush snapshot carries the exact
    // watermark, and a committed flush truncates at that watermark.
    // -----------------------------------------------------------------------

    #[derive(Default)]
    struct MockTail {
        next_seq: std::sync::atomic::AtomicU64,
        fail_appends: std::sync::atomic::AtomicBool,
        fail_watermarks: std::sync::atomic::AtomicBool,
        /// (table, seq, batch_count, total_rows) per STATEMENT append.
        appends: StdMutex<Vec<(TableIdent, u64, usize, usize)>>,
        /// Op kind per append, aligned with `appends`.
        kinds: StdMutex<Vec<TailOpKind>>,
        truncates: StdMutex<Vec<(TableIdent, u64)>>,
        watermarks: StdMutex<Vec<(TableIdent, u64)>>,
        /// Interleaved watermark/truncate call log (order assertions).
        calls: StdMutex<Vec<String>>,
    }

    impl TailStore for MockTail {
        fn append(
            &self,
            table: &TableIdent,
            kind: TailOpKind,
            batches: &[RecordBatch],
        ) -> Result<u64> {
            if self.fail_appends.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(anyhow!("mock tail: disk on fire"));
            }
            self.kinds.lock().unwrap().push(kind);
            let seq = self
                .next_seq
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            self.appends.lock().unwrap().push((
                table.clone(),
                seq,
                batches.len(),
                batches.iter().map(|b| b.num_rows()).sum(),
            ));
            Ok(seq)
        }

        fn replay(&self) -> Result<Vec<crate::tail::ReplayedTable>> {
            Ok(Vec::new())
        }

        fn truncate(&self, table: &TableIdent, upto_seq: u64) -> Result<()> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("truncate:{upto_seq}"));
            self.truncates
                .lock()
                .unwrap()
                .push((table.clone(), upto_seq));
            Ok(())
        }

        fn ensure_seq_floor(&self, _table: &TableIdent, floor: u64) -> Result<()> {
            let cur = self.next_seq.load(std::sync::atomic::Ordering::SeqCst);
            // next_seq holds "last handed out"; the floor is the NEXT seq.
            self.next_seq.store(
                cur.max(floor.saturating_sub(1)),
                std::sync::atomic::Ordering::SeqCst,
            );
            Ok(())
        }

        fn watermark_property(&self) -> &str {
            "icegres.tail-seq.mock-tail-id"
        }

        fn record_watermark(&self, table: &TableIdent, seq: u64) -> Result<()> {
            if self
                .fail_watermarks
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(anyhow!("mock tail: watermark store on fire"));
            }
            self.calls.lock().unwrap().push(format!("watermark:{seq}"));
            self.watermarks.lock().unwrap().push((table.clone(), seq));
            Ok(())
        }
    }

    // FIX (C1a): the covered-frame cleanup records the watermark BEFORE the
    // truncate — the ORDER is the contract, not just both calls happening.
    // The boot replay path now runs through this same helper, so a
    // boot-time truncate can never delete a table's only frames without a
    // watermark record retaining its trace (and with it the seq floor).
    #[test]
    fn covered_cleanup_records_watermark_before_truncate() {
        let tail = MockTail::default();
        tail_truncate_covered(Some(&tail), &ident(), Some(3));
        assert_eq!(
            *tail.calls.lock().unwrap(),
            vec!["watermark:3".to_string(), "truncate:3".to_string()]
        );
    }

    // Insert path: each STATEMENT is durably appended as one frame (all its
    // batches, one seq) before it becomes pending, and the snapshot's tail
    // mark is the exact highest seq.
    #[test]
    fn tail_appends_precede_pending_and_mark_is_exact() {
        let st = BufferState::default();
        let sch = schema();
        let tail = MockTail::default();
        // A 2-batch statement: ONE tail append covering both batches.
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1, 2]), batch(&sch, &[3])],
            Some(&tail),
            None,
        )
        .unwrap();
        st.append(&ident(), None, &[batch(&sch, &[4])], Some(&tail), None)
            .unwrap();
        assert_eq!(
            *tail.appends.lock().unwrap(),
            vec![(ident(), 1, 2, 3), (ident(), 2, 1, 1)]
        );
        let (_batches, n, mark) = snap3(&st);
        assert_eq!((n, mark), (3, Some(2)));
    }

    // A tail append failure is the statement's failure: nothing enters
    // pending, so nothing could be acked from memory alone.
    #[test]
    fn tail_failure_keeps_rows_out_of_pending() {
        let st = BufferState::default();
        let sch = schema();
        let tail = MockTail::default();
        tail.fail_appends
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let err = st
            .append(
                &ident(),
                Some(sch.clone()),
                &[batch(&sch, &[1])],
                Some(&tail),
                None,
            )
            .unwrap_err();
        assert!(err.to_string().contains("disk on fire"));
        assert!(!st.has_pending());
        assert!(tail.appends.lock().unwrap().is_empty());
        // The mark never moved either: no watermark could cover the failure.
        assert_eq!(snap3(&st).2, None);
    }

    // The flush success path truncates at exactly the generation's mark
    // (tail_truncate_covered is the function flush_table calls), and a
    // markless / tailless flush truncates nothing.
    #[test]
    fn flush_success_truncates_at_generation_mark() {
        let st = BufferState::default();
        let sch = schema();
        let tail = MockTail::default();
        // Two statements = two frames (seqs 1 and 2).
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1])],
            Some(&tail),
            None,
        )
        .unwrap();
        st.append(&ident(), None, &[batch(&sch, &[2])], Some(&tail), None)
            .unwrap();
        let (_batches, n, mark) = snap3(&st);
        assert_eq!((n, mark), (2, Some(2)));
        // ... prepare + post succeed (mocked away), then:
        st.move_pending_to_flushed(&ident(), n, &[], 7);
        tail_truncate_covered(Some(&tail), &ident(), mark);
        assert_eq!(*tail.truncates.lock().unwrap(), vec![(ident(), 2)]);
        // The covered watermark was recorded in the sidecar (second gate)
        // before the truncation.
        assert_eq!(*tail.watermarks.lock().unwrap(), vec![(ident(), 2)]);
        // No tail / no mark: no truncation attempted.
        tail_truncate_covered(None, &ident(), Some(9));
        tail_truncate_covered(Some(&tail), &ident(), None);
        assert_eq!(tail.truncates.lock().unwrap().len(), 1);
    }

    // FIX (phase1b-1): a FAILED watermark record must SKIP the truncate —
    // otherwise a table's first flush could delete its only frames while
    // leaving no watermark row, making the table vanish from the durable
    // store entirely (replay would never apply the property seq floor and
    // post-restart sequences would duck under the committed watermark).
    // Once the watermark records again, truncation proceeds normally.
    #[test]
    fn watermark_record_failure_skips_truncate() {
        let tail = MockTail::default();
        tail.fail_watermarks
            .store(true, std::sync::atomic::Ordering::SeqCst);
        tail_truncate_covered(Some(&tail), &ident(), Some(2));
        assert!(
            tail.truncates.lock().unwrap().is_empty(),
            "truncate must be skipped when the watermark record failed"
        );
        assert!(tail.watermarks.lock().unwrap().is_empty());
        // Recovery: the next covered flush records AND truncates.
        tail.fail_watermarks
            .store(false, std::sync::atomic::Ordering::SeqCst);
        tail_truncate_covered(Some(&tail), &ident(), Some(2));
        assert_eq!(*tail.watermarks.lock().unwrap(), vec![(ident(), 2)]);
        assert_eq!(*tail.truncates.lock().unwrap(), vec![(ident(), 2)]);
    }

    // Boot replay bookkeeping: recovered rows enter pending with no tail
    // re-append, and note_tail_high makes the next flush's watermark cover
    // their (already durable) sequences.
    #[test]
    fn replayed_rows_carry_their_recovered_sequences() {
        let st = BufferState::default();
        let sch = schema();
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[5])],
            None,
            None,
        )
        .unwrap();
        st.note_tail_high(&ident(), 41);
        let (_batches, n, mark) = snap3(&st);
        assert_eq!((n, mark), (1, Some(41)));
        // note_tail_high never regresses the mark.
        st.note_tail_high(&ident(), 12);
        assert_eq!(snap3(&st).2, Some(41));
    }

    // FIX (r3-1): a FRAMELESS tail dir whose table cannot load from the
    // catalog still floors the sequence from the sidecar alone — the next
    // append lands ABOVE the committed watermark, never under it (where
    // the next crash-replay would drop it as already covered).
    #[test]
    fn frameless_unloadable_table_floors_from_sidecar() {
        let sch = schema();
        let tail = MockTail::default();
        // Sidecar 7 → floor 8: the next handed-out seq clears the watermark.
        apply_sidecar_seq_floor(&tail, &ident(), Some(7)).unwrap();
        assert_eq!(
            tail.append(&ident(), TailOpKind::Append, &[batch(&sch, &[1])])
                .unwrap(),
            8
        );
        // No sidecar: nothing to floor from, and no error either.
        let bare = MockTail::default();
        apply_sidecar_seq_floor(&bare, &ident(), None).unwrap();
        assert_eq!(
            bare.append(&ident(), TailOpKind::Append, &[batch(&sch, &[1])])
                .unwrap(),
            1
        );
    }

    // FIX (r3-5): the prepare-time already-committed guard fires exactly
    // when the stamped watermark covers the generation's whole mark —
    // boundary: equality fires (all seqs covered), one below does not
    // (this generation holds at least one uncovered seq), and an absent
    // property never fires.
    #[test]
    fn already_committed_guard_boundary() {
        assert!(!generation_already_committed(None, 1));
        assert!(!generation_already_committed(Some(6), 7));
        assert!(generation_already_committed(Some(7), 7));
        assert!(generation_already_committed(Some(9), 7));
    }

    // Row-count accounting survives a move-out then move-back round trip.
    #[test]
    fn row_accounting_survives_roundtrip() {
        let st = BufferState::default();
        let sch = schema();
        let (_r, total0, _) = st
            .append(
                &ident(),
                Some(sch.clone()),
                &[batch(&sch, &[1, 2, 3])],
                None,
                None,
            )
            .unwrap();
        assert_eq!(total0, 3);
        let (_b, n, _) = snap3(&st);
        st.move_pending_to_flushed(&ident(), n, &[], 1);
        // Appending after the move must not corrupt the count.
        let (_r2, total1, _) = st
            .append(&ident(), None, &[batch(&sch, &[4])], None, None)
            .unwrap();
        assert_eq!(total1, 1); // only the new row is pending
        st.move_flushed_back_to_pending(&ident(), 1);
        // Back to 4 pending rows, in order.
        let ov = st.overlay_with(&ident(), |_| false).unwrap().unwrap();
        assert_eq!(ids(&ov), vec![1, 2, 3, 4]);
    }

    // -----------------------------------------------------------------------
    // PHASE 2 — keyed tail state: per-key last-writer-wins, layered overlay
    // suppression, stamp-exact snapshot drain/restore, replay rebuild.
    // -----------------------------------------------------------------------

    use arrow::array::StringArray;

    /// Two-column schema (id PK, val payload) for the keyed tests.
    fn kschema() -> ArrowSchemaRef {
        Arc::new(Schema::new(vec![
            field("id", DataType::Int64, false, 1),
            field("val", DataType::Utf8, true, 2),
        ]))
    }

    fn pk() -> Vec<String> {
        vec!["id".to_string()]
    }

    fn krow(id: i64, val: &str) -> RecordBatch {
        RecordBatch::try_new(
            kschema(),
            vec![
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(StringArray::from(vec![val])),
            ],
        )
        .unwrap()
    }

    fn kbatch(rows: &[(i64, &str)]) -> RecordBatch {
        RecordBatch::try_new(
            kschema(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    fn key_row(id: i64) -> RecordBatch {
        krow(id, "").project(&[0]).unwrap()
    }

    fn key_of(id: i64) -> Vec<u8> {
        keyed::encode_batch_keys(&key_row(id), &pk())
            .unwrap()
            .remove(0)
    }

    fn write_upsert(st: &BufferState, id: i64, val: &str, tail: Option<&dyn TailStore>) {
        st.keyed_write(
            &ident(),
            Some(kschema()),
            &pk(),
            key_of(id),
            KeyedOp {
                key_row: key_row(id),
                kind: KeyedKind::Upsert(krow(id, val)),
                seq: None,
                _reservation: None,
            },
            tail,
        )
        .unwrap();
    }

    fn write_delete(st: &BufferState, id: i64, tail: Option<&dyn TailStore>) {
        st.keyed_write(
            &ident(),
            Some(kschema()),
            &pk(),
            key_of(id),
            KeyedOp {
                key_row: key_row(id),
                kind: KeyedKind::Delete,
                seq: None,
                _reservation: None,
            },
            tail,
        )
        .unwrap();
    }

    fn upserted_val(st: &BufferState, id: i64) -> String {
        let row = st
            .keyed_lookup(&ident(), &key_of(id))
            .expect("entry present")
            .expect("entry is an upsert");
        row.column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .to_string()
    }

    fn vals(ov: &Overlay) -> Vec<(i64, String)> {
        let mut out = Vec::new();
        for b in &ov.batches {
            let row_ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let vs = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            for r in 0..b.num_rows() {
                out.push((row_ids.value(r), vs.value(r).to_string()));
            }
        }
        out.sort();
        out
    }

    // Keyed map LWW ordering: update-then-update keeps the second value,
    // update-then-delete deletes, delete-then-insert(=upsert) resurrects —
    // exactly what replay's in-seq-order rebuild produces too (boot replay
    // pushes keyed frames through this same keyed_write path in sequence
    // order).
    #[test]
    fn keyed_map_lww_ordering() {
        let st = BufferState::default();
        // update then update: second wins.
        write_upsert(&st, 1, "v1", None);
        write_upsert(&st, 1, "v2", None);
        assert_eq!(upserted_val(&st, 1), "v2");
        // update then delete: deleted.
        write_delete(&st, 1, None);
        assert!(st
            .keyed_lookup(&ident(), &key_of(1))
            .expect("entry present")
            .is_none());
        // delete then insert = upsert: the row is back.
        write_upsert(&st, 1, "v3", None);
        assert_eq!(upserted_val(&st, 1), "v3");
        // Unknown key: no entry.
        assert!(st.keyed_lookup(&ident(), &key_of(9)).is_none());
        // Keyed entries count as pending work.
        assert!(st.has_pending());
        assert_eq!(st.pending_idents(), vec![ident()]);
    }

    // Overlay suppression: a pending INSERT of a key that is then
    // keyed-deleted disappears from the overlay; a keyed upsert both adds
    // its new row AND suppresses the committed row (via `suppress`).
    #[test]
    fn overlay_suppresses_keyed_rows() {
        let st = BufferState::default();
        // Pending inserts id=1,2.
        st.append(
            &ident(),
            Some(kschema()),
            &[kbatch(&[(1, "x"), (2, "y")])],
            None,
            None,
        )
        .unwrap();
        // Keyed delete of 1 (and its committed twin), keyed update of 3.
        write_delete(&st, 1, None);
        write_upsert(&st, 3, "new", None);
        let ov = st.overlay_with(&ident(), |_| false).unwrap().unwrap();
        // Pending id=1 is hidden; id=2 survives; upsert row id=3 unions in.
        assert_eq!(
            vals(&ov),
            vec![(2, "y".to_string()), (3, "new".to_string())]
        );
        // The committed scan must suppress BOTH keyed keys.
        let sup = ov.suppress.expect("keyed suppression present");
        assert_eq!(sup.pk_cols, pk());
        assert!(sup.keys.contains(&key_of(1)));
        assert!(sup.keys.contains(&key_of(3)));
        assert!(!sup.keys.contains(&key_of(2)));
    }

    // A keyed flushed(S) generation overlays for scans whose metadata
    // predates S (rows + suppression) and vanishes once S is committed;
    // a NEWER pending keyed op suppresses the older generation's row.
    #[test]
    fn keyed_flushed_generation_layering() {
        let st = BufferState::default();
        write_upsert(&st, 1, "v1", None);
        let snap = st.snapshot_pending(&ident());
        assert_eq!(snap.keyed.len(), 1);
        let s: i64 = 77;
        st.move_pending_to_flushed(&ident(), 0, &snap.keyed, s);
        // Metadata predating S: the generation supplies row AND suppression.
        let ov = st.overlay_with(&ident(), |_| false).unwrap().unwrap();
        assert_eq!(vals(&ov), vec![(1, "v1".to_string())]);
        assert!(ov.suppress.unwrap().keys.contains(&key_of(1)));
        // Metadata containing S: nothing to add or suppress.
        assert!(st
            .overlay_with(&ident(), |c| *c == GenCommit::Snapshot(s))
            .unwrap()
            .is_none());
        // A newer pending upsert of the same key hides the gen's row.
        write_upsert(&st, 1, "v2", None);
        let ov = st.overlay_with(&ident(), |_| false).unwrap().unwrap();
        assert_eq!(vals(&ov), vec![(1, "v2".to_string())]);
    }

    // Stamp-exact drain: a key overwritten AFTER the flush snapshot keeps
    // its newer entry through the drain, and a conflict merge-back never
    // clobbers it; an un-overwritten key drains and restores cleanly.
    #[test]
    fn keyed_snapshot_drain_respects_later_writes() {
        let st = BufferState::default();
        write_upsert(&st, 1, "v1", None);
        let snap = st.snapshot_pending(&ident());
        // The key is overwritten while the commit is in flight.
        write_upsert(&st, 1, "v2", None);
        st.move_pending_to_flushed(&ident(), 0, &snap.keyed, 5);
        // The NEWER entry survived the drain.
        assert_eq!(upserted_val(&st, 1), "v2");
        // Conflict merge-back must NOT resurrect v1 over v2.
        st.move_flushed_back_to_pending(&ident(), 5);
        assert_eq!(upserted_val(&st, 1), "v2");
        // Contrast: an un-overwritten key drains away and restores on
        // conflict.
        let st2 = BufferState::default();
        write_delete(&st2, 4, None);
        let snap = st2.snapshot_pending(&ident());
        st2.move_pending_to_flushed(&ident(), 0, &snap.keyed, 6);
        assert!(st2.keyed_lookup(&ident(), &key_of(4)).is_none());
        st2.move_flushed_back_to_pending(&ident(), 6);
        assert!(st2
            .keyed_lookup(&ident(), &key_of(4))
            .expect("restored")
            .is_none());
    }

    // Keyed ops are durably appended to the tail (correct op kinds) BEFORE
    // entering the map, and share the table's tail mark with inserts.
    #[test]
    fn keyed_tail_frames_precede_map() {
        let st = BufferState::default();
        let tail = MockTail::default();
        st.append(
            &ident(),
            Some(kschema()),
            &[kbatch(&[(1, "x")])],
            Some(&tail),
            None,
        )
        .unwrap();
        write_upsert(&st, 2, "u", Some(&tail));
        write_delete(&st, 3, Some(&tail));
        assert_eq!(
            *tail.kinds.lock().unwrap(),
            vec![TailOpKind::Append, TailOpKind::Upsert, TailOpKind::Delete]
        );
        // One shared per-table mark covering all three statements.
        assert_eq!(st.snapshot_pending(&ident()).tail_mark, Some(3));
        // A failing tail keeps the op OUT of the map (nothing acked from
        // memory alone).
        tail.fail_appends
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let err = st
            .keyed_write(
                &ident(),
                Some(kschema()),
                &pk(),
                key_of(9),
                KeyedOp {
                    key_row: key_row(9),
                    kind: KeyedKind::Delete,
                    seq: None,
                    _reservation: None,
                },
                Some(&tail),
            )
            .unwrap_err();
        assert!(err.to_string().contains("disk on fire"));
        assert!(st.keyed_lookup(&ident(), &key_of(9)).is_none());
    }

    // Composite keys flow through the same map/overlay machinery.
    #[test]
    fn composite_keys_roundtrip_through_state() {
        let comp_schema: ArrowSchemaRef = Arc::new(Schema::new(vec![
            field("a", DataType::Int64, false, 1),
            field("b", DataType::Utf8, false, 2),
            field("val", DataType::Utf8, true, 2),
        ]));
        let comp_pk = vec!["a".to_string(), "b".to_string()];
        let row = RecordBatch::try_new(
            comp_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["eu"])),
                Arc::new(StringArray::from(vec!["v"])),
            ],
        )
        .unwrap();
        let key_row = row.project(&[0, 1]).unwrap();
        let key = keyed::encode_batch_keys(&key_row, &comp_pk)
            .unwrap()
            .remove(0);
        let st = BufferState::default();
        st.keyed_write(
            &ident(),
            Some(comp_schema),
            &comp_pk,
            key.clone(),
            KeyedOp {
                key_row,
                kind: KeyedKind::Upsert(row),
                seq: None,
                _reservation: None,
            },
            None,
        )
        .unwrap();
        assert!(st
            .keyed_lookup(&ident(), &key)
            .expect("entry present")
            .is_some());
        let ov = st.overlay_with(&ident(), |_| false).unwrap().unwrap();
        assert_eq!(ov.batches.len(), 1);
        let sup = ov.suppress.unwrap();
        assert_eq!(sup.pk_cols, comp_pk);
        assert!(sup.keys.contains(&key));
        // A different composite value does not collide.
        let other = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                field("a", DataType::Int64, false, 1),
                field("b", DataType::Utf8, false, 2),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["us"])),
            ],
        )
        .unwrap();
        let other_key = keyed::encode_batch_keys(&other, &comp_pk)
            .unwrap()
            .remove(0);
        assert!(!sup.keys.contains(&other_key));
    }

    // -----------------------------------------------------------------------
    // FIX (L2): seq order is the total order for keyed keys — a plain
    // INSERT of a key with a live keyed-map entry routes into a NEWER
    // upsert entry instead of a pending append the older keyed op would
    // fold away.
    // -----------------------------------------------------------------------

    // delete-then-insert of one key in one window: the row is PRESENT with
    // the inserted values; a multi-row insert splits (map-hit rows become
    // upserts, the rest stay plain appends); the tail frame stays a plain
    // Append (replay re-routes through the same code).
    #[test]
    fn insert_after_keyed_delete_resurrects_key() {
        let st = BufferState::default();
        let tail = MockTail::default();
        write_delete(&st, 1, Some(&tail));
        // Mid-window the key is deleted.
        assert!(st
            .keyed_lookup(&ident(), &key_of(1))
            .expect("entry present")
            .is_none());
        // Plain INSERT of keys 1 (map hit -> upsert) and 2 (plain append).
        st.append(
            &ident(),
            Some(kschema()),
            &[kbatch(&[(1, "back"), (2, "new")])],
            Some(&tail),
            None,
        )
        .unwrap();
        // The statement's tail frame is a plain Append — replay routes it
        // through the same code path.
        assert_eq!(
            *tail.kinds.lock().unwrap(),
            vec![TailOpKind::Delete, TailOpKind::Append]
        );
        // The key's entry is now the newer upsert (LWW by arrival order).
        assert_eq!(upserted_val(&st, 1), "back");
        // Overlay: both rows visible, key 1 via the upsert side.
        let ov = st.overlay_with(&ident(), |_| false).unwrap().unwrap();
        assert_eq!(
            vals(&ov),
            vec![(1, "back".to_string()), (2, "new".to_string())]
        );
        // Row 2 went to pending (exactly one plain pending row).
        let snap = st.snapshot_pending(&ident());
        let pending_rows: usize = snap.batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(pending_rows, 1);
        assert_eq!(snap.keyed.len(), 1);
    }

    // insert-then-delete of one key in one window: the row is ABSENT (the
    // append is OLDER than the keyed op, so folding it away is correct).
    #[test]
    fn insert_then_keyed_delete_removes_row() {
        let st = BufferState::default();
        st.append(
            &ident(),
            Some(kschema()),
            &[kbatch(&[(1, "x")])],
            None,
            None,
        )
        .unwrap();
        write_delete(&st, 1, None);
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("suppression still present");
        assert!(vals(&ov).is_empty(), "the inserted row must be hidden");
        assert!(ov.suppress.expect("suppression").keys.contains(&key_of(1)));
    }

    // Replay rebuilds the identical state: pushing the same frames in
    // sequence order through the SAME entry points (keyed_write for keyed
    // frames, append for Append frames — exactly what replay_tail does)
    // yields the same overlay and the same keyed map as the live path.
    #[test]
    fn replay_routing_rebuilds_identical_state() {
        let build = |st: &BufferState| {
            write_upsert(st, 3, "u3", None);
            write_delete(st, 1, None);
            st.append(
                &ident(),
                Some(kschema()),
                &[kbatch(&[(1, "back"), (2, "plain")])],
                None,
                None,
            )
            .unwrap();
        };
        let live = BufferState::default();
        build(&live);
        let replayed = BufferState::default();
        build(&replayed);
        let ov_live = live.overlay_with(&ident(), |_| false).unwrap().unwrap();
        let ov_replay = replayed.overlay_with(&ident(), |_| false).unwrap().unwrap();
        assert_eq!(vals(&ov_live), vals(&ov_replay));
        assert_eq!(
            vals(&ov_live),
            vec![
                (1, "back".to_string()),
                (2, "plain".to_string()),
                (3, "u3".to_string())
            ]
        );
        let sup_live = ov_live.suppress.expect("suppression");
        let sup_replay = ov_replay.suppress.expect("suppression");
        assert_eq!(*sup_live.keys, *sup_replay.keys);
        assert_eq!(upserted_val(&live, 1), upserted_val(&replayed, 1));
    }

    // -----------------------------------------------------------------------
    // FIX (S3): a pk_cols mismatch is fatal only while old-key state is
    // buffered; with an empty map (and no keyed flushed generations) the
    // declaration refreshes and keyed ops keep working.
    // -----------------------------------------------------------------------
    #[test]
    fn pk_change_refreshes_when_no_keyed_state_buffered() {
        let st = BufferState::default();
        // With a live entry, a changed PK declaration fails loudly.
        write_upsert(&st, 1, "v1", None);
        let err = st
            .keyed_write(
                &ident(),
                Some(kschema()),
                &["val".to_string()],
                key_of(9),
                KeyedOp {
                    key_row: key_row(9),
                    kind: KeyedKind::Delete,
                    seq: None,
                    _reservation: None,
                },
                None,
            )
            .unwrap_err();
        assert!(err.to_string().contains("primary key"));
        // Drain the window (flush success bookkeeping): entries empty, but
        // the flushed generation still holds old-key ops — still fatal.
        let snap = st.snapshot_pending(&ident());
        st.move_pending_to_flushed(&ident(), 0, &snap.keyed, 5);
        let err = st
            .keyed_write(
                &ident(),
                Some(kschema()),
                &["val".to_string()],
                key_of(9),
                KeyedOp {
                    key_row: key_row(9),
                    kind: KeyedKind::Delete,
                    seq: None,
                    _reservation: None,
                },
                None,
            )
            .unwrap_err();
        assert!(err.to_string().contains("primary key"));
        // GC the generation: now the change is safe — pk_cols refresh and
        // the op lands under the new declaration.
        st.retain_flushed(|_| false);
        let new_pk = vec!["val".to_string()];
        let row = krow(7, "k");
        let key_row_new = row.project(&[1]).unwrap();
        let new_key = keyed::encode_batch_keys(&key_row_new, &new_pk)
            .unwrap()
            .remove(0);
        st.keyed_write(
            &ident(),
            Some(kschema()),
            &new_pk,
            new_key.clone(),
            KeyedOp {
                key_row: key_row_new,
                kind: KeyedKind::Upsert(row),
                seq: None,
                _reservation: None,
            },
            None,
        )
        .unwrap();
        assert!(st
            .keyed_lookup(&ident(), &new_key)
            .expect("entry present")
            .is_some());
        // Suppression now encodes under the NEW declaration.
        let ov = st.overlay_with(&ident(), |_| false).unwrap().unwrap();
        assert_eq!(ov.suppress.unwrap().pk_cols, new_pk);
    }

    // -----------------------------------------------------------------------
    // FIX (L3): a generation parked by the prepare-time already-committed
    // guard is tagged with the covering WATERMARK, and the overlay excludes
    // it exactly when the scan metadata's own tail watermark covers the
    // mark — no snapshot-id guess.
    // -----------------------------------------------------------------------
    #[test]
    fn covered_generation_excluded_exactly_by_watermark() {
        let st = BufferState::default();
        let sch = schema();
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1, 2])],
            None,
            None,
        )
        .unwrap();
        let (_b, n, _) = snap3(&st);
        st.move_pending_to_flushed_covered(&ident(), n, &[], 7);
        assert!(!st.has_pending());
        let with_mark = |scan_mark: Option<u64>| {
            st.overlay_with(&ident(), |c| match c {
                GenCommit::Snapshot(_) => false,
                GenCommit::CoveredByWatermark(mark) => scan_mark.is_some_and(|w| w >= *mark),
            })
            .unwrap()
        };
        // A scan whose metadata carries NO watermark (or one below the
        // mark) predates the commit: the overlay must supply the rows.
        assert_eq!(ids(&with_mark(None).expect("rows")), vec![1, 2]);
        assert_eq!(ids(&with_mark(Some(6)).expect("rows")), vec![1, 2]);
        // At or past the mark the committed scan has the rows: excluded.
        assert!(with_mark(Some(7)).is_none());
        assert!(with_mark(Some(9)).is_none());
        // Snapshot-membership never excludes a watermark-tagged generation.
        assert_eq!(
            ids(&st
                .overlay_with(&ident(), |c| matches!(c, GenCommit::Snapshot(_)))
                .unwrap()
                .expect("rows")),
            vec![1, 2]
        );
    }

    // -----------------------------------------------------------------------
    // FIX (L1): the per-table keyed-serial lock makes a keyed
    // read-modify-write and a fenced synchronous write on the same key
    // mutually exclusive — the fenced write's effect always survives (the
    // RMW either sees it or blocks until it is visible). Modeled with the
    // real lock structure and BufferState; the "lake" is a mock cell.
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn keyed_serial_lock_serializes_rmw_against_fenced_write() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let serial = KeyedSerial::default();
        // Same table -> same lock; different table -> different lock.
        let l1 = serial.lock_for(&ident());
        let l2 = serial.lock_for(&ident());
        assert!(Arc::ptr_eq(&l1, &l2));
        let other = TableIdent::from_strs(["demo", "other"]).unwrap();
        assert!(!Arc::ptr_eq(&l1, &serial.lock_for(&other)));

        // The interleaving the lock forbids: RMW reads the committed value,
        // a fenced write commits, the RMW then frames its (now stale) full
        // row. With both critical sections under the table's lock, they
        // cannot overlap and the fenced increment always survives.
        let st = Arc::new(BufferState::default());
        let committed = Arc::new(StdMutex::new(10i64)); // the "lake" row
        let in_critical = Arc::new(AtomicBool::new(false));
        let overlapped = Arc::new(AtomicBool::new(false));

        // RMW task (try_keyed_dml's shape): lock; read; dawdle; write the
        // full-row image derived from the read into the keyed map.
        let rmw = {
            let (lock, st, committed) = (l1.clone(), st.clone(), committed.clone());
            let (in_critical, overlapped) = (in_critical.clone(), overlapped.clone());
            tokio::spawn(async move {
                let _g = lock.lock().await;
                if in_critical.swap(true, Ordering::SeqCst) {
                    overlapped.store(true, Ordering::SeqCst);
                }
                let seen = *committed.lock().unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                write_upsert(&st, 1, &format!("v{}", seen + 100), None);
                in_critical.store(false, Ordering::SeqCst);
            })
        };
        // Give the RMW time to enter its critical section first.
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        // Fenced-sync task (try_serialized_sync_dml's shape): lock; "fence
        // flush" the keyed map into the lake; apply the sync increment.
        let fenced = {
            let (lock, st, committed) = (l1.clone(), st.clone(), committed.clone());
            let (in_critical, overlapped) = (in_critical.clone(), overlapped.clone());
            tokio::spawn(async move {
                let _g = lock.lock().await;
                if in_critical.swap(true, Ordering::SeqCst) {
                    overlapped.store(true, Ordering::SeqCst);
                }
                // Fence: drain the keyed map into the committed cell (what
                // flush_now does), THEN apply the synchronous write on top.
                let snap = st.snapshot_pending(&ident());
                if let Some((_, _, op)) = snap.keyed.first() {
                    if let KeyedKind::Upsert(row) = &op.kind {
                        let v = row
                            .column(1)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap()
                            .value(0)
                            .trim_start_matches('v')
                            .parse::<i64>()
                            .unwrap();
                        *committed.lock().unwrap() = v;
                    }
                    st.drop_pending_prefix(&ident(), 0, &snap.keyed);
                }
                *committed.lock().unwrap() += 1;
                in_critical.store(false, Ordering::SeqCst);
            })
        };
        rmw.await.unwrap();
        fenced.await.unwrap();
        assert!(
            !overlapped.load(Ordering::SeqCst),
            "critical sections must never overlap"
        );
        // RMW entered first: it framed 10+100=110, the fence flushed it,
        // and the sync increment applied ON TOP — the fenced write's effect
        // survives (committed 111, keyed map drained).
        assert_eq!(*committed.lock().unwrap(), 111);
        assert!(st.keyed_lookup(&ident(), &key_of(1)).is_none());
    }

    // -----------------------------------------------------------------------
    // F2 — wait-failure unroute: an errored statement's rows must not
    // silently commit. Staging succeeds, the durability WAIT fails; the
    // statement's routed state must be removed exactly — unless a flush
    // snapshot claimed it first (then the disclosed ambiguity stands).
    // -----------------------------------------------------------------------

    use crate::tail::StagedAppend;

    /// The SQLSTATE a buffered statement's error reaches the client with
    /// (through the same context wrapping the INSERT hook adds).
    fn client_sqlstate(err: anyhow::Error) -> String {
        match buffer_error(&err.context("buffered INSERT")) {
            PgWireError::UserError(info) => info.code,
            other => panic!("expected a user error, got {other:?}"),
        }
    }

    /// A tail whose staging succeeds but whose durability WAIT fails —
    /// the F2 shape (a dying disk detected at the group fsync).
    #[derive(Default)]
    struct FailWaitTail {
        next_seq: std::sync::atomic::AtomicU64,
    }

    impl TailStore for FailWaitTail {
        fn append(
            &self,
            _table: &TableIdent,
            _kind: TailOpKind,
            _batches: &[RecordBatch],
        ) -> Result<u64> {
            unreachable!("buffered paths stage; they never call append directly")
        }

        fn append_staged(
            &self,
            _table: &TableIdent,
            _kind: TailOpKind,
            _batches: &[RecordBatch],
        ) -> Result<StagedAppend> {
            let seq = self
                .next_seq
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            Ok(StagedAppend::with_waiter(
                seq,
                Box::new(|| Err(anyhow!("mock tail: fsync wait failed"))),
            ))
        }

        fn replay(&self) -> Result<Vec<crate::tail::ReplayedTable>> {
            Ok(Vec::new())
        }

        fn truncate(&self, _table: &TableIdent, _upto_seq: u64) -> Result<()> {
            Ok(())
        }

        fn ensure_seq_floor(&self, _table: &TableIdent, _floor: u64) -> Result<()> {
            Ok(())
        }

        fn watermark_property(&self) -> &str {
            "icegres.tail-seq.mock-tail-id"
        }
    }

    /// A tail whose WAIT stage first lets a flush CLAIM + drain the window
    /// (snapshot + move to flushed, exactly what flush_table does between
    /// prepare and post) and then fails — the narrow window where the
    /// unroute must stand down and keep the disclosed ambiguity.
    struct ClaimingTail {
        st: Arc<BufferState>,
        next_seq: std::sync::atomic::AtomicU64,
    }

    impl TailStore for ClaimingTail {
        fn append(
            &self,
            _table: &TableIdent,
            _kind: TailOpKind,
            _batches: &[RecordBatch],
        ) -> Result<u64> {
            unreachable!("buffered paths stage; they never call append directly")
        }

        fn append_staged(
            &self,
            table: &TableIdent,
            _kind: TailOpKind,
            _batches: &[RecordBatch],
        ) -> Result<StagedAppend> {
            let seq = self
                .next_seq
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            let st = self.st.clone();
            let ident = table.clone();
            Ok(StagedAppend::with_waiter(
                seq,
                Box::new(move || {
                    // The waiter runs AFTER the buffer lock drops — the
                    // exact interleaving where a flush can claim the rows
                    // before the wait resolves.
                    let snap = st.snapshot_pending(&ident);
                    st.move_pending_to_flushed(&ident, snap.n_batches, &snap.keyed, 42);
                    Err(anyhow!("mock tail: died after a flush claimed the rows"))
                }),
            ))
        }

        fn replay(&self) -> Result<Vec<crate::tail::ReplayedTable>> {
            Ok(Vec::new())
        }

        fn truncate(&self, _table: &TableIdent, _upto_seq: u64) -> Result<()> {
            Ok(())
        }

        fn ensure_seq_floor(&self, _table: &TableIdent, _floor: u64) -> Result<()> {
            Ok(())
        }

        fn watermark_property(&self) -> &str {
            "icegres.tail-seq.mock-tail-id"
        }
    }

    /// A tail whose durability WAIT blocks until the test releases it —
    /// the injectable stand-in for a slow quorum round trip (I2). The
    /// waiter signals `entered` first, so the test can order itself after
    /// the buffer lock has provably been dropped.
    struct BlockingWaitTail {
        next_seq: std::sync::atomic::AtomicU64,
        /// Taken by the (single) staged append of the test.
        hooks: StdMutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    }

    impl TailStore for BlockingWaitTail {
        fn append(
            &self,
            _table: &TableIdent,
            _kind: TailOpKind,
            _batches: &[RecordBatch],
        ) -> Result<u64> {
            unreachable!("buffered paths stage; they never call append directly")
        }

        fn append_staged(
            &self,
            _table: &TableIdent,
            _kind: TailOpKind,
            _batches: &[RecordBatch],
        ) -> Result<StagedAppend> {
            let seq = self
                .next_seq
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            let (entered_tx, release_rx) = self
                .hooks
                .lock()
                .unwrap()
                .take()
                .expect("exactly one staged append in this test");
            Ok(StagedAppend::with_waiter(
                seq,
                Box::new(move || {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv(); // block until released
                    Ok(())
                }),
            ))
        }

        fn replay(&self) -> Result<Vec<crate::tail::ReplayedTable>> {
            Ok(Vec::new())
        }

        fn truncate(&self, _table: &TableIdent, _upto_seq: u64) -> Result<()> {
            Ok(())
        }

        fn ensure_seq_floor(&self, _table: &TableIdent, _floor: u64) -> Result<()> {
            Ok(())
        }

        fn watermark_property(&self) -> &str {
            "icegres.tail-seq.mock-tail-id"
        }
    }

    // FIX (I2, buffer side of the contract): a scan's overlay take is NOT
    // blocked while a statement's durability wait is in flight — the wait
    // runs after the buffer lock drops (the property QuorumTail's
    // append_staged now upholds like the other backends). If the wait held
    // the tables mutex, the overlay_with below would deadlock (the waiter
    // returns only after the overlay completed and released it).
    #[test]
    fn scan_is_not_blocked_by_an_in_flight_durability_wait() {
        let st = Arc::new(BufferState::default());
        let sch = schema();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let tail = Arc::new(BlockingWaitTail {
            next_seq: Default::default(),
            hooks: StdMutex::new(Some((entered_tx, release_rx))),
        });
        let writer = {
            let st = st.clone();
            let sch = sch.clone();
            let tail = tail.clone();
            std::thread::spawn(move || {
                st.append(
                    &ident(),
                    Some(sch.clone()),
                    &[batch(&sch, &[1])],
                    Some(tail.as_ref()),
                    None,
                )
                .unwrap();
            })
        };
        // The waiter has entered: staging is done, the buffer lock dropped.
        entered_rx.recv().expect("the durability wait started");
        // While the append is in flight, the union read completes and the
        // staged rows are already visible (buffered mode's documented
        // transient visibility).
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("staged rows visible during the in-flight wait");
        assert_eq!(ids(&ov), vec![1]);
        release_tx
            .send(())
            .expect("waiter is blocked on the release");
        writer.join().expect("the staged append acks after release");
    }

    // F2: a plain INSERT whose durability wait fails is removed from
    // `pending` exactly — earlier acked rows stay, the failed rows are gone
    // from the overlay, the snapshot, and the row accounting.
    #[test]
    fn wait_failure_unroutes_pending_rows_exactly() {
        let st = BufferState::default();
        let sch = schema();
        // An earlier acked statement (survives).
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1])],
            None,
            None,
        )
        .unwrap();
        let tail = FailWaitTail::default();
        let err = st
            .append(&ident(), None, &[batch(&sch, &[2, 3])], Some(&tail), None)
            .unwrap_err();
        assert!(err.to_string().contains("fsync wait failed"));
        // Exact failure (nothing will commit): NOT an unknown outcome.
        assert!(err.downcast_ref::<CommitUnknown>().is_none());
        // Exactly the acked row remains.
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("acked row still pending");
        assert_eq!(ids(&ov), vec![1]);
        let (_batches, n, _mark) = snap3(&st);
        assert_eq!(n, 1, "the failed statement's batch is gone");
        // pending_rows accounting shrank with it: only rows 1 and 4 count.
        let (_, total, _) = st
            .append(&ident(), None, &[batch(&sch, &[4])], None, None)
            .unwrap();
        assert_eq!(total, 2);
    }

    // F2: a keyed op whose durability wait fails is removed from the live
    // map, RESTORING the earlier acked entry it displaced (that entry must
    // still flush); a failed op on a fresh key leaves no entry at all —
    // and keyed_current never serves the failed value.
    #[test]
    fn wait_failure_unroutes_keyed_entry_and_restores_displaced() {
        let st = BufferState::default();
        write_upsert(&st, 1, "v10", None); // acked, must survive
        let tail = FailWaitTail::default();
        let err = st
            .keyed_write(
                &ident(),
                Some(kschema()),
                &pk(),
                key_of(1),
                KeyedOp {
                    key_row: key_row(1),
                    kind: KeyedKind::Upsert(krow(1, "v20")),
                    seq: None,
                    _reservation: None,
                },
                Some(&tail),
            )
            .unwrap_err();
        assert!(err.to_string().contains("fsync wait failed"));
        // Exact failure (nothing will commit): NOT an unknown outcome.
        assert!(err.downcast_ref::<CommitUnknown>().is_none());
        assert_eq!(
            upserted_val(&st, 1),
            "v10",
            "displaced acked entry restored"
        );
        let cur = st
            .keyed_current(&ident(), &key_of(1), &pk())
            .expect("entry present")
            .expect("upsert");
        assert_eq!(
            cur.column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "v10",
            "keyed_current must not serve the failed value"
        );
        // Fresh key: the failed op leaves no trace.
        let err = st
            .keyed_write(
                &ident(),
                None,
                &pk(),
                key_of(2),
                KeyedOp {
                    key_row: key_row(2),
                    kind: KeyedKind::Delete,
                    seq: None,
                    _reservation: None,
                },
                Some(&tail),
            )
            .unwrap_err();
        assert!(err.to_string().contains("fsync wait failed"));
        assert!(st.keyed_lookup(&ident(), &key_of(2)).is_none());
        assert!(st.keyed_current(&ident(), &key_of(2), &pk()).is_none());
    }

    // F2: an INSERT that route_appends split (one row into an upsert entry
    // displacing an acked keyed op, one row into pending) unroutes BOTH
    // halves on wait failure — the acked keyed op is restored, the pending
    // half is gone.
    #[test]
    fn wait_failure_unroutes_routed_insert_upserts() {
        let st = BufferState::default();
        write_upsert(&st, 1, "old", None); // acked, must survive
        let tail = FailWaitTail::default();
        let err = st
            .append(
                &ident(),
                Some(kschema()),
                &[kbatch(&[(1, "new"), (2, "plain")])],
                Some(&tail),
                None,
            )
            .unwrap_err();
        assert!(err.to_string().contains("fsync wait failed"));
        assert_eq!(
            upserted_val(&st, 1),
            "old",
            "displaced acked entry restored"
        );
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("the acked upsert still overlays");
        assert_eq!(vals(&ov), vec![(1, "old".to_string())]);
    }

    // F2 narrow window: when a flush snapshot claimed (and drained) the
    // rows BEFORE the wait failed, the unroute stands down — the rows stay
    // in their flushed generation (they may genuinely commit; removing
    // them would corrupt the flush accounting), union reads still serve
    // them, and the generation excludes itself once metadata contains it.
    #[test]
    fn wait_failure_after_flush_claim_keeps_disclosed_ambiguity() {
        let st = Arc::new(BufferState::default());
        let sch = schema();
        let tail = ClaimingTail {
            st: st.clone(),
            next_seq: Default::default(),
        };
        let err = st
            .append(
                &ident(),
                Some(sch.clone()),
                &[batch(&sch, &[1, 2])],
                Some(&tail),
                None,
            )
            .unwrap_err();
        assert!(err.to_string().contains("died after a flush claimed"));
        // The rows may still commit: the client must see 40003
        // (statement_completion_unknown), never a plain XX000 it would
        // retry into duplicates.
        assert!(err.downcast_ref::<CommitUnknown>().is_some());
        assert_eq!(client_sqlstate(err), "40003");
        // Drained into flushed(42), NOT removed.
        let (_batches, n, _mark) = snap3(&st);
        assert_eq!(n, 0, "pending was drained by the claiming flush");
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("rows still readable through the flushed generation");
        assert_eq!(ids(&ov), vec![1, 2]);
        assert!(
            st.overlay_with(&ident(), |c| *c == GenCommit::Snapshot(42))
                .unwrap()
                .is_none(),
            "once committed metadata contains the snapshot, the rows drop out"
        );
    }

    // F2 narrow window, keyed shape: a keyed entry claimed + drained by a
    // flush before the wait failure stays with its generation (disclosed
    // ambiguity) — never resurrected into the live map, never removed from
    // the generation.
    #[test]
    fn keyed_wait_failure_after_claim_keeps_disclosed_ambiguity() {
        let st = Arc::new(BufferState::default());
        let tail = ClaimingTail {
            st: st.clone(),
            next_seq: Default::default(),
        };
        let err = st
            .keyed_write(
                &ident(),
                Some(kschema()),
                &pk(),
                key_of(1),
                KeyedOp {
                    key_row: key_row(1),
                    kind: KeyedKind::Upsert(krow(1, "v1")),
                    seq: None,
                    _reservation: None,
                },
                Some(&tail),
            )
            .unwrap_err();
        assert!(err.to_string().contains("died after a flush claimed"));
        // The rows may still commit: the client must see 40003
        // (statement_completion_unknown), never a plain XX000 it would
        // retry into duplicates.
        assert!(err.downcast_ref::<CommitUnknown>().is_some());
        assert_eq!(client_sqlstate(err), "40003");
        assert!(
            st.keyed_lookup(&ident(), &key_of(1)).is_none(),
            "the live map entry was drained into the generation"
        );
        let ov = st
            .overlay_with(&ident(), |_| false)
            .unwrap()
            .expect("the generation still overlays the op");
        assert_eq!(vals(&ov), vec![(1, "v1".to_string())]);
    }

    // ------------------------------------------------------------------
    // Open tail API (P1): per-op seq retention + tail_snapshot.
    // ------------------------------------------------------------------

    // Every window op — pending appends, live keyed ops, AND retained
    // flushed generations — appears in the snapshot with its exact tail
    // sequence, sorted, and `high` is the window head.
    #[test]
    fn tail_snapshot_carries_seqs_across_pending_flushed_and_keyed() {
        let st = BufferState::default();
        let tail = MockTail::default();
        // seq 1: append of two rows; seq 2: keyed upsert; seq 3: append.
        st.append(
            &ident(),
            Some(kschema()),
            &[kbatch(&[(1, "a"), (2, "b")])],
            Some(&tail),
            None,
        )
        .unwrap();
        write_upsert(&st, 5, "u5", Some(&tail));
        st.append(&ident(), None, &[kbatch(&[(3, "c")])], Some(&tail), None)
            .unwrap();
        // Move the whole window into a flushed generation (uncommitted from
        // the scan's point of view) and add one more pending append (seq 4)
        // plus one live keyed delete (seq 5).
        let snap = st.snapshot_pending(&ident());
        st.move_pending_to_flushed(&ident(), snap.n_batches, &snap.keyed, 42);
        st.append(&ident(), None, &[kbatch(&[(4, "d")])], Some(&tail), None)
            .unwrap();
        write_delete(&st, 2, Some(&tail));

        let ts = st.tail_snapshot(&ident()).unwrap().expect("window present");
        assert_eq!(ts.high, 5, "high = the newest staged seq");
        assert_eq!(ts.pk_cols, pk());
        let got: Vec<(u64, TailEventKind, usize)> = ts
            .items
            .iter()
            .map(|i| (i.seq, i.kind, i.batch.num_rows()))
            .collect();
        assert_eq!(
            got,
            vec![
                (1, TailEventKind::Append, 2),
                (2, TailEventKind::Upsert, 1),
                (3, TailEventKind::Append, 1),
                (4, TailEventKind::Append, 1),
                (5, TailEventKind::Delete, 1),
            ]
        );
    }

    // A snapshot's `high` covers every item (the TailSubscribe cursor
    // contract): nothing in the window carries a seq above `high`.
    #[test]
    fn tail_snapshot_high_covers_every_item() {
        let st = BufferState::default();
        let tail = MockTail::default();
        for i in 0..5 {
            st.append(
                &ident(),
                (i == 0).then(kschema),
                &[kbatch(&[(i as i64, "x")])],
                Some(&tail),
                None,
            )
            .unwrap();
        }
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        assert!(ts.items.iter().all(|i| i.seq <= ts.high));
        assert_eq!(ts.items.len(), 5);
    }

    // Replay threads REAL frame seqs (no tail attached), so a snapshot after
    // boot replay still serves exact per-op sequences.
    #[test]
    fn replayed_rows_keep_their_frame_seqs() {
        let st = BufferState::default();
        st.append(
            &ident(),
            Some(kschema()),
            &[kbatch(&[(1, "a")])],
            None,
            Some(17),
        )
        .unwrap();
        st.note_tail_high(&ident(), 17);
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        assert_eq!(ts.items[0].seq, 17);
        assert_eq!(ts.high, 17);
    }

    // Without any seq source (pure in-memory buffering) the snapshot fails
    // loudly instead of serving rows the exclusion rule cannot place.
    #[test]
    fn tail_snapshot_refuses_seqless_rows() {
        let st = BufferState::default();
        st.append(
            &ident(),
            Some(kschema()),
            &[kbatch(&[(1, "a")])],
            None,
            None,
        )
        .unwrap();
        assert!(st
            .tail_snapshot(&ident())
            .unwrap_err()
            .to_string()
            .contains("no tail sequence"));
    }

    // F1: the wire header's pk-cols is the table's DECLARED primary key —
    // present even when no keyed op landed this boot (the clean-shutdown
    // replay shape where `entry.keyed` is None), so a consumer never
    // installs an empty-pk mirror that would silently drop later
    // upserts/deletes. Buffered keyed state (whose keys were encoded under
    // its own declaration) still wins when present.
    #[test]
    fn tail_snapshot_serves_the_declared_pk_without_keyed_state() {
        let st = BufferState::default();
        let tail = MockTail::default();
        st.append(
            &ident(),
            Some(kschema()),
            &[kbatch(&[(1, "a")])],
            Some(&tail),
            None,
        )
        .unwrap();
        // No declaration recorded (a truly PK-less table): empty header.
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        assert!(ts.pk_cols.is_empty());
        // Declared PK recorded from metadata (note_activation's path): the
        // header carries it although `entry.keyed` is still None.
        st.note_declared_pk(&ident(), Some(pk()));
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        assert_eq!(ts.pk_cols, pk(), "declared PK served with no keyed state");
        // Live keyed state agrees (and would win on any divergence).
        write_upsert(&st, 2, "u", Some(&tail));
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        assert_eq!(ts.pk_cols, pk());
        // A dropped declaration clears the cached entry.
        st.note_declared_pk(&ident(), None);
        assert!(st.declared_pks.lock().unwrap().get(&ident()).is_none());
    }

    // F4: a staged statement is INVISIBLE to tail snapshots while its
    // durability wait is in flight — `high` stays below its seq so the
    // post-wait broadcast still reaches a subscriber — and becomes
    // servable the moment the wait succeeds.
    #[test]
    fn tail_snapshot_hides_in_flight_waits_until_durable() {
        let st = Arc::new(BufferState::default());
        let sch = schema();
        // Seq 1: already durable (boot-replay shape).
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1])],
            None,
            Some(1),
        )
        .unwrap();
        st.note_tail_high(&ident(), 1);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let tail = Arc::new(BlockingWaitTail {
            next_seq: std::sync::atomic::AtomicU64::new(1), // hands out seq 2
            hooks: StdMutex::new(Some((entered_tx, release_rx))),
        });
        let writer = {
            let st = st.clone();
            let sch = sch.clone();
            let tail = tail.clone();
            std::thread::spawn(move || {
                st.append(
                    &ident(),
                    None,
                    &[batch(&sch, &[2])],
                    Some(tail.as_ref()),
                    None,
                )
                .unwrap();
            })
        };
        entered_rx.recv().expect("the durability wait started");
        // Mid-wait: the union view serves the staged row (same-server
        // transient visibility), but the tail API must NOT.
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        let seqs: Vec<u64> = ts.items.iter().map(|i| i.seq).collect();
        assert_eq!(seqs, vec![1], "in-flight wait: seq 2 is not served");
        assert_eq!(ts.high, 1, "high stays below the in-flight seq");
        release_tx.send(()).expect("waiter blocked on release");
        writer.join().expect("append acks after release");
        // Durable: served, and high advances to the window head.
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        let seqs: Vec<u64> = ts.items.iter().map(|i| i.seq).collect();
        assert_eq!(seqs, vec![1, 2]);
        assert_eq!(ts.high, 2);
    }

    // F4: a FAILED durability wait is never served by the tail API — the
    // exact-unroute path removes the rows and the burned seq entirely
    // (append and keyed shapes).
    #[test]
    fn tail_snapshot_never_serves_a_failed_wait() {
        let st = BufferState::default();
        let tail = FailWaitTail::default();
        st.append(
            &ident(),
            Some(kschema()),
            &[kbatch(&[(1, "a")])],
            Some(&tail),
            None,
        )
        .unwrap_err();
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        assert!(ts.items.is_empty(), "the failed append is not served");
        st.keyed_write(
            &ident(),
            None,
            &pk(),
            key_of(2),
            KeyedOp {
                key_row: key_row(2),
                kind: KeyedKind::Upsert(krow(2, "x")),
                seq: None,
                _reservation: None,
            },
            Some(&tail),
        )
        .unwrap_err();
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        assert!(ts.items.is_empty(), "the failed keyed op is not served");
    }

    // F4 narrow window: a wait failure AFTER a flush claimed the rows keeps
    // them in the window (disclosed ambiguity — they may commit), but the
    // tail API still never serves them: consumers pick them up from the
    // committed data once the covering flush lands.
    #[test]
    fn tail_snapshot_excludes_ambiguous_claimed_failures() {
        let st = Arc::new(BufferState::default());
        let sch = schema();
        let tail = ClaimingTail {
            st: st.clone(),
            next_seq: Default::default(),
        };
        st.append(
            &ident(),
            Some(sch.clone()),
            &[batch(&sch, &[1, 2])],
            Some(&tail),
            None,
        )
        .unwrap_err();
        // Union reads still serve the claimed generation ...
        assert!(st.overlay_with(&ident(), |_| false).unwrap().is_some());
        // ... but the tail API does not.
        let ts = st.tail_snapshot(&ident()).unwrap().unwrap();
        assert!(ts.items.is_empty());
    }

    // F15: the concurrent TailSubscribe budget — 64 streams live, the 65th
    // is refused, and a finished stream returns its slot.
    #[test]
    fn tail_subscriber_cap_bounds_concurrent_streams() {
        let subs = TailSubscribers::default();
        let mut permits: Vec<_> = (0..TAIL_MAX_SUBSCRIBERS)
            .map(|i| {
                subs.try_acquire()
                    .unwrap_or_else(|| panic!("stream {i} fits the cap"))
            })
            .collect();
        assert!(
            subs.try_acquire().is_none(),
            "stream {} exceeds the cap and is refused",
            TAIL_MAX_SUBSCRIBERS + 1
        );
        permits.pop();
        assert!(
            subs.try_acquire().is_some(),
            "a finished stream frees its slot"
        );
    }
}

#[cfg(test)]
#[path = "buffer_settle_tests.rs"]
mod settle_tests;
