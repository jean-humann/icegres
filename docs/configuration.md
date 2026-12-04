# Configuration reference

Every operator-facing knob of icegres, in one place. This is the authoritative
list; the crate READMEs and deployment guides link here rather than restating
defaults.

**Scope.** This reference covers server and daemon configuration (`icegres
serve` / `flight-serve`, `icegresd`, `icekeeperd`) plus the recurring
maintenance tuning knobs. One-shot action parameters of the other subcommands
(`verify`, `branch`, `seed`, `sql`) are documented by their `--help` and the
crate README — they are deliberate per-invocation arguments, not standing
configuration. One deliberate exception to note: `icegres verify` **ignores**
the `ICEGRES_TAIL_*` env vars (its tail flags are flag-only), so a
production tail configuration can never leak into a verification run.

**How settings resolve.** Every setting has a working default for the local dev
stack. Precedence is **CLI flag → environment variable → built-in default**: a
flag overrides its `ICEGRES_*` env var, which overrides the default. Flags that
carry no default are `Option`al — unset means the feature is off (or the
property is simply not sent). Boolean env toggles parse lowercase `1`, `true`,
`on`, `yes` as true — use lowercase; any other set value counts as false.
Secrets (catalog tokens/credentials, S3 keys) are redacted in logs.

**Two servers, distinct endpoints.** `icegres serve` (pgwire) and `icegres
flight-serve` (Arrow Flight SQL) use **separate** host/port/TLS env vars
(`ICEGRES_HOST`/`ICEGRES_PORT`/`ICEGRES_TLS_CERT` vs.
`ICEGRES_FLIGHT_HOST`/`ICEGRES_FLIGHT_PORT`/`ICEGRES_FLIGHT_TLS_CERT`) so a
co-located process can bind each independently. Catalog/S3, auth, freshness, and
the caches are shared.

---

## Catalog & storage

Accepted by every subcommand (`serve`, `flight-serve`, `maintain`, `verify`,
`sql`, …) — they all talk to the same catalog and object store.

| Env var · flag | Default | Meaning |
|---|---|---|
| `ICEGRES_CATALOG_URI` · `--catalog-uri` | `http://127.0.0.1:8181/catalog` | Iceberg REST catalog base URI (Lakekeeper serves it under `/catalog`). |
| `ICEGRES_WAREHOUSE` · `--warehouse` | `lakehouse` | Warehouse name registered in the REST catalog. |
| `ICEGRES_S3_ENDPOINT` · `--s3-endpoint` | `http://127.0.0.1:9000` | S3-compatible endpoint holding the table data (path-style is forced). |
| `ICEGRES_S3_ACCESS_KEY` · `--s3-access-key` | `rustfsadmin` | S3 access key id. |
| `ICEGRES_S3_SECRET_KEY` · `--s3-secret-key` | `rustfssecret` | S3 secret access key. |
| `ICEGRES_S3_REGION` · `--s3-region` | `us-east-1` | S3 region. |
| `ICEGRES_CATALOG_TOKEN` · `--catalog-token` | none | Pre-minted OAuth2 bearer token sent verbatim on every catalog request (never refreshed). Also used by the copy-on-write DML commit client. **Secret.** |
| `ICEGRES_CATALOG_CREDENTIAL` · `--catalog-credential` | none | OAuth2 `client_id:client_secret` for the client-credentials grant (auto-refreshed). **Secret.** |
| `ICEGRES_CATALOG_OAUTH2_URI` · `--catalog-oauth2-uri` | none → `{catalog-uri}/v1/oauth/tokens` | OAuth2 token endpoint for the client-credentials grant. |
| `ICEGRES_CATALOG_SCOPE` · `--catalog-scope` | none → `catalog` | OAuth2 scope requested during the grant. |
| `ICEGRES_CATALOG_TIMEOUT_MS` | `5000` (`0` = no timeout) | Per-attempt timeout for a catalog `load_table`. |
| `ICEGRES_CATALOG_WRITE_TIMEOUT_MS` | `10000` | Positive total HTTP deadline for custom catalog writes and metadata/config requests. A timed-out commit can have an unknown outcome, reported as `40003` unless reconciled. |
| `ICEGRES_CATALOG_CONNECT_TIMEOUT_MS` | `3000` | Positive connection-establishment deadline for the custom catalog client. |
| `ICEGRES_CATALOG_RETRIES` | `2` | Retries after the first failed `load_table`, with exponential backoff (50 ms · 2^attempt). |

See [`catalog-support.md`](catalog-support.md) for the catalog compatibility matrix.

## Serving — pgwire (`icegres serve`)

| Env var · flag | Default | Meaning |
|---|---|---|
| `ICEGRES_HOST` · `--host` | `0.0.0.0` | Bind address for the pgwire listener. |
| `ICEGRES_PORT` · `--port` | `5439` | Bind port for the pgwire listener. |
| `ICEGRES_READ_ONLY` · `--read-only` | off | Reject write-capable statements before pgwire hooks or planning. Required by the built-in read replicas; incompatible with writer-tail configuration. |
| `ICEGRES_MAX_CONNECTIONS` | `512` (`0` disables the cap) | Concurrent-connection cap on the accept loop (excess connections wait rather than spawning unbounded tasks). |
| `ICEGRES_IDLE_SHUTDOWN_SECS` · `--idle-shutdown-secs` | off | Scale-to-zero: exit cleanly (code 0) after N consecutive seconds with no client connections (countdown also starts at boot). Run under a socket-activating supervisor for scale-from-zero. |
| `ICEGRES_HEALTH_PORT` · `--health-port` | off | Serve a minimal HTTP `200 OK` liveness endpoint (and `/metrics`) on this port. |
| `ICEGRES_BRANCH` · `--branch` | `main` | Serve a zero-copy branch: reads pin to the branch head, writes commit to the branch ref with `assert-ref-snapshot-id`. |
| `ICEGRES_ENFORCE_PK` · `--enforce-pk` | off | Enforce `icegres.primary-key` table properties: NOT NULL (23502) + uniqueness (23505) on INSERT and PK-assigning UPDATE, anchored to the commit snapshot. Also honored by `icegres sql` and `flight-serve`. |
| `ICEGRES_TXN_STRICT` | off | Refuse a multi-table `COMMIT` up front with `0A000` when the catalog cannot apply it atomically (only bites on catalogs lacking the multi-table transactions endpoint; with it — e.g. Lakekeeper — COMMITs are always atomic and this never triggers). |
| `ICEGRES_TXN_MAX_BYTES` | `268435456` (256 MiB) | Conservative retained Arrow limit per explicit transaction, including buffered INSERT rows, materialized DML state, and eager SELECT results. Positive byte count; exhaustion aborts the statement with `53200` and requires rollback. |
| `ICEGRES_TXN_TOTAL_MAX_BYTES` | `1073741824` (1 GiB) | Shared retained Arrow limit across explicit transactions and their outstanding result streams. Reservations survive COMMIT/ROLLBACK until a result stream releases its data. Positive byte count; malformed or zero values fail startup. |
| `ICEGRES_STATEMENT_TIMEOUT_MS` | `0` (no limit) | Default deadline of every pgwire statement, in ms (PostgreSQL units such as `30s` or `2min` are also accepted). See [Statement deadline and cancellation](#statement-deadline-and-cancellation). An unparsable value fails startup. |

### Statement deadline and cancellation

A pgwire statement is bounded as a whole: planning, execution and the
streaming of every row to the client. When its deadline passes, the server
stops the stream, drops the plan (its memory goes back to the pool) and
answers SQLSTATE `57014` `canceling statement due to statement timeout`.
The session stays usable; an open transaction is marked failed, as in
PostgreSQL.

* **Default**: `ICEGRES_STATEMENT_TIMEOUT_MS` (`0` = no limit).
* **Per session**: `SET statement_timeout = 200` (bare numbers are ms;
  `us`, `ms`, `s`, `min`, `h` and `d` units are accepted, e.g.
  `SET statement_timeout = '5s'`). `0` disables the limit for the session,
  even when the server default is set. `SET statement_timeout TO DEFAULT`
  and `RESET statement_timeout` return to the server default.
  `SHOW statement_timeout` reports the value in effect. The session setting
  is not transactional: a `ROLLBACK` does not undo it.
* **Per transaction**: `SET LOCAL statement_timeout = …` applies until the
  transaction ends (`COMMIT` or `ROLLBACK`), then the session value applies
  again. A plain `SET` inside the transaction replaces it. Outside a
  transaction block it lasts to the end of its simple-query string (an
  implicit transaction in PostgreSQL); sent alone, it has no effect.
* `RESET ALL` and `DISCARD ALL` reset `statement_timeout` (both the session
  and the `SET LOCAL` value), then fail with SQLSTATE `0A000`: other
  settings, prepared statements and portals are kept. Inside a transaction
  block they are refused before anything is reset. `RESET` is recognized
  for `statement_timeout` and `ALL` only, sent as a statement on its own.

**What one deadline covers.**

* Each statement gets its own deadline, which starts when that statement
  starts. In a simple-query string holding several statements, each
  statement restarts the clock, and the setting is re-read for each one: a
  `SET statement_timeout` (or `SET LOCAL`) in the string applies to the
  statements after it. Result rows of a string are streamed to the client
  after its last statement has started, so all of that streaming counts
  against the last statement's deadline.
* On the extended protocol, each Parse and each Execute gets one deadline;
  Describe is not bounded. A portal suspended by a row limit keeps its
  stream between Executes, and each later Execute gets a fresh deadline for
  the rows it fetches.

**Cancellation.** Each connection receives a random backend key (pid and
secret, from the OS CSPRNG) in its BackendKeyData. A `CancelRequest` that
carries a connection's exact key cancels the statement running on it with
SQLSTATE `57014` `canceling statement due to user request` (libpq
`PQcancel`, JDBC `Statement.cancel()`, tokio-postgres `cancel_token()`).
Any other `CancelRequest` (unknown pid, wrong secret, idle connection) is
ignored without a reply, as PostgreSQL does.

**Writes.** A write is interrupted only before it starts to commit:

| Interrupted while… | Outcome |
|---|---|
| planning, reading, computing or writing data files (INSERT … SELECT, UPDATE, DELETE, the statements of an open transaction) | `57014`; nothing is committed. Data files already written stay unreferenced until `maintain remove-orphans`. |
| waiting for the write-buffer flush lock | `57014`; the rows stay buffered for the next flush. |
| sending a catalog commit (autocommit INSERT/UPDATE/DELETE, `COMMIT`, DDL) or flushing the write buffer | not interrupted: a commit, once started, runs to its end. Its result (success or error) is reported, unless a later statement of the same simple-query string fails or is interrupted: then the earlier statement's command tag may not be sent although its commit stands, and drivers report the whole string as failed. datafusion-postgres usually hands over the replies of a string only once all of its statements have run, and an error part-way through drops them; an interrupt that fires while rows stream comes after the earlier tags were sent. |

The protection lasts as long as the commit itself, not the rest of the
statement. A statement that flushed the write buffer first (a fence before
`COPY`, DDL, `UPDATE` or `DELETE`) keeps its deadline once the flush is
durable; the flushed rows stay committed. A commit the catalog refuses (a
`409` conflict, another definite `4xx`) was not applied, so the statement
is interruptible again, including the reload and retry after a conflict. A
commit whose outcome is unknown (a lost response) keeps running until it is
reconciled.

A statement interrupted inside a transaction block fails the transaction,
as any error does: the connection reports the failed state, every later
statement answers `25P02` and writes nothing, and `ROLLBACK` ends it. This
holds when the `BEGIN` is in the same simple-query string as the
interrupted statement too.

A `COMMIT` interrupted before its catalog commit is sent discards the
transaction (nothing is applied) and reports `57014`. `COPY … FROM STDIN` is
not supported; `COPY … TO STDOUT` is a read and is cancellable throughout.
Interruption is cooperative: it takes effect the next time the statement
waits (a batch boundary, I/O, a lock), which in practice is within
milliseconds.

## Serving — Arrow Flight SQL (`icegres flight-serve`)

The ADBC / Arrow Flight SQL entry point. Uses **distinct** host/port/TLS vars
from pgwire (so both can run in one process), but shares auth/freshness.

| Env var · flag | Default | Meaning |
|---|---|---|
| `ICEGRES_FLIGHT_HOST` · `--host` | `0.0.0.0` | Bind address for the Flight SQL gRPC listener (separate from `ICEGRES_HOST`). |
| `ICEGRES_FLIGHT_PORT` · `--port` | `50051` | Bind port for the Flight SQL gRPC listener (separate from `ICEGRES_PORT`). |
| `ICEGRES_FLIGHT_TLS_CERT` · `--tls-cert` | none | PEM certificate (chain) enabling in-process TLS on the Flight listener (advertises the `h2` ALPN; `grpc+tls://` clients connect directly, no front proxy). Requires the key; any TLS setup error aborts startup. |
| `ICEGRES_FLIGHT_TLS_KEY` · `--tls-key` | none | PEM private key (PKCS#8/RSA/SEC1) for `--tls-cert`. Must be supplied together with the cert. |
| `ICEGRES_GRPC_WEB` · `--grpc-web` | off | Also answer gRPC-web on the same port so browsers run Flight SQL directly (`@icegres/flight-web`, [frontend-dashboards.md](frontend-dashboards.md)); native gRPC clients are unaffected. Auth over gRPC-web is a per-RPC `authorization: Basic …` header verified against `--auth-file` (the Handshake RPC does not exist in that protocol; verified credentials are cached server-side so the SCRAM KDF is off the hot path, and failed attempts pay the same per-source-IP backoff as pgwire SASL). Startup WARNs if auth is on without TLS — the password would cross the wire per-RPC in cleartext. With TLS, the listener additionally advertises `http/1.1` ALPN. |
| `ICEGRES_CORS_ORIGIN` · `--cors-origin` | `*` | Origin allowed on gRPC-web CORS preflights/responses. Pin to the dashboard origin whenever `--auth-file` is set. |
| `ICEGRES_RESULT_COMPRESSION` · `--result-compression` | `zstd` | Flight result-batch compression at the Arrow IPC buffer level. `zstd` is the measured ~5× wire reduction; `none` serves uncompressed batches for clients whose arrow build lacks the zstd feature (e.g. `@lakehouse-rs/flight-sql-client` 0.0.10). |
| `ICEGRES_FLIGHT_STATEMENT_TIMEOUT_MS` · `--flight-statement-timeout-ms` | `0` (unbounded) | Absolute deadline for read-only SQL, metadata, and safe parameter-binding RPCs, captured at SQL handler entry before admission. Includes queue wait, authentication, planning, execution, encoding, and result streaming. Writes use it only while waiting for admission; see cancellation scope below. |
| `ICEGRES_FLIGHT_MAX_RESULT_BYTES` · `--flight-max-result-bytes` | `0` (unbounded) | Complete encoded `FlightData` byte limit for finite DoGet results, including metadata messages and schema headers. Exceeding it returns `RESOURCE_EXHAUSTED`. This is a response-volume limit, not an allocation limit. |
| `ICEGRES_FLIGHT_MAX_CONCURRENT_RPCS` · `--flight-max-concurrent-rpcs` | `0` (uncapped) | Active SQL/metadata handler cap, including schema planning, prepared statements, UPDATE/DELETE, INSERT, and ingest. A stream keeps its permit through consumption or read deadline. External cancellation ends the handler permit; it does not prove remote writes stopped. |
| `ICEGRES_FLIGHT_MAX_QUEUED_RPCS` · `--flight-max-queued-rpcs` | `64` | Maximum requests waiting for an active permit. A full queue rejects with `RESOURCE_EXHAUSTED`; zero rejects overload immediately. Ignored when active admission is uncapped. |
| `ICEGRES_FLIGHT_PREPARED_IDLE_TTL_SECS` · `--flight-prepared-idle-ttl-secs` | `900` | A prepared statement unused (no bind, execute or schema request) for this long is dropped; its handle then answers `NOT_FOUND`. At least 1. Also read by the `serve --tail-api-port` listener. |
| `ICEGRES_FLIGHT_MAX_PREPARED_PER_PRINCIPAL` · `--flight-max-prepared-per-principal` | `256` | Prepared statements one principal may hold. Creating one more evicts that principal's least recently used statement, never another principal's. At least 1, and at most `--flight-max-prepared`. |
| `ICEGRES_FLIGHT_MAX_PREPARED` · `--flight-max-prepared` | `4096` | Prepared statements the listener holds in total. When full after dropping idle ones, creating a statement fails with `RESOURCE_EXHAUSTED`. Every prepared statement is bound to the principal that created it: any other caller gets `NOT_FOUND`, exactly as for an unknown handle, and cannot bind, execute, update or close it. |
| `ICEGRES_FLIGHT_MAX_SUBSCRIPTIONS` | `64` | Separate positive active limit for long-lived tail subscriptions. No waiting queue. Subscriptions have no server statement deadline or total result-byte cap; initial authentication and lookup have the request deadline. |
| `ICEGRES_HEALTH_PORT` · `--health-port` (flight-serve) | off | Serve `/health`, `/ready`, and `/metrics` on this port for a **standalone** flight-serve (the Flight per-RPC metrics — `icegres_flight_*` — render here). Shared env var with `serve`; each process binds its own. |
| `ICEGRES_FLIGHT_READ_ONLY` · `--read-only` (flight-serve) | off | Reject every write on the listener — INSERT/UPDATE/DELETE/DROP (query flow, prepared statements, and bulk ingest) return `PERMISSION_DENIED` before execution. Statement-form based (reuses the authz analyzer), independent of `--authz-file`. The posture for a browser SQL explorer. |

The embedded tail listener reads the same Flight limit environment variables.
Tail table discovery and snapshots use ordinary query limits; subscriptions use
their separate cap. Authentication handshakes and prepared-statement close are
control operations outside the SQL admission cap.

Each GetFlightInfo/CreatePreparedStatement RPC and its later DoGet has its own
budget. A prepared handle does not keep a permit between calls. The earlier of
the server read deadline and a valid client `grpc-timeout` applies to reads.
Streaming uses a one-item output channel; producer errors release execution and
admission without waiting for a stalled consumer. Flight diagnostic timing no
longer collects the full result first. Tokio deadlines cannot preempt a
non-yielding CPU or blocking library call; a result that finishes after its
deadline is rejected when control returns.

Write execution deliberately has no new server statement timer. Dropping a
publication future could discard the catalog's answer after it committed.
Tonic still honors client deadlines and disconnects, which can cancel mutation
handlers. A transport timeout or cancellation therefore means the write may
have committed; it is not proof of rollback and must not trigger blind replay.
This change does not supervise write completion after external cancellation.
The existing engine's finite HTTP deadlines and exact-snapshot reconciliation
remain separate from the read-query deadline.

Transaction limits count retained Arrow allocations conservatively and may count
shared buffers more than once. They cover explicit transaction INSERT inputs,
SELECT results, and UPDATE/DELETE materialization and rewritten output. During a
rewrite, old and new state both count until validation succeeds. Temporary batch
allocation, all metadata, autocommit materialization, and COMMIT-time file/key
assembly are not included in those counters. Participating transaction DML and
PK operators share the listener's RuntimeEnv; configure its operator pool as
well. These limits are not a total-process RSS ceiling. Pgwire custom-hook and
stream deadline coverage remains separate work. Shared SessionContext setting
isolation is also unchanged; request budgets do not establish PostgreSQL session parity.

With `ICEGRES_ENFORCE_PK=1` or `--enforce-pk`, standalone Flight SQL checks
ordinary INSERT and UPDATE/DELETE through the same write engine as pgwire.
Bulk ingest into a constrained table is rejected before accepting its data;
use checked SQL inserts until streaming uniqueness validation is supported.
The setting does not constrain independent foreign Iceberg writers.

## TLS & auth

| Env var · flag | Default | Meaning |
|---|---|---|
| `ICEGRES_TLS_CERT` · `--tls-cert` (serve) | none | PEM cert enabling TLS on the pgwire listener (requires key). Plaintext startup is still accepted — clients opt in with `sslmode=require`/`verify-full`. |
| `ICEGRES_TLS_KEY` · `--tls-key` (serve) | none | PEM private key for the pgwire `--tls-cert`. |
| `ICEGRES_AUTH_FILE` · `--auth-file` (serve & flight-serve) | off (permissive, WARN) | Require SCRAM-SHA-256 (pgwire) / basic-auth (Flight) against this `user:password` file. A per-source-IP failed-auth backoff slows brute-forcing (failures decay after 60 s). |
| `ICEGRES_AUTHZ_FILE` · `--authz-file` (serve & flight-serve) | off (open — any authenticated user, all tables) | Enforce Lakekeeper-style ReBAC from this policy file; a denied statement returns SQLSTATE 42501. Over Flight SQL, metadata (`GetCatalogs`, `GetDbSchemas`, `GetTables` and the table schemas it returns) and queries on `information_schema` list only the tables the caller may read; `pg_catalog` is refused, and so is a write that reads `information_schema`. Over pgwire, `pg_catalog` and `information_schema` are not filtered: any authenticated user can list every table's name and columns (never its rows). Requires `--auth-file` on every listener: `serve`, `flight-serve` and `icegresd` (through the computes' environment) refuse to start with authorization but no authentication. |
| `ICEGRES_INSECURE` · `--insecure` (serve & flight-serve) | off | Acknowledge an unauthenticated listener on a non-loopback interface. Without it, binding a public address while `--auth-file` is unset is refused at startup (secure-by-default guard). |

See [`deployment.md`](deployment.md) for auth/authz file formats and rollout.

## Freshness & caches

| Env var · flag | Default | Meaning |
|---|---|---|
| `ICEGRES_FRESHNESS_MS` · `--freshness-ms` (serve & flight-serve) | `0` (exact freshness) | Bounded-staleness reads: scans serve the cached snapshot with no per-scan catalog round trip; one background task polls the catalog every N ms and swaps changed snapshots. Own writes stay read-your-own-writes exact; foreign visibility depends on the full pass and catalog availability; N is a polling target, not a maximum stale age. Also activates the physical-plan cache (and, with `ICEGRES_RESULT_CACHE_BYTES` set, the result cache). |
| `ICEGRES_STALE_READ_ON_CATALOG_ERROR` | mode-dependent (exact mode fails loud; freshness mode serves the last snapshot) | On a catalog `load_table` failure, whether to serve the last cached snapshot (`1`) or error (`0`). Overrides the mode default either way. |
| `ICEGRES_PLAN_CACHE_ENTRIES` | `256` (`0` disables) | LRU capacity of the physical-plan cache (active only with `--freshness-ms > 0`). |
| `ICEGRES_RESULT_CACHE_BYTES` | `0` (disabled) | Total decoded-byte budget for the **result** cache: a repeated identical query at an unchanged snapshot is served straight from cached result batches (no planning, execution, or IO). A single result larger than budget/4 is never cached. Active only with `--freshness-ms > 0`. Invalidated by the same version machinery as the plan cache. See [`cqrs-topology.md`](cqrs-topology.md). |
| `ICEGRES_MEMORY_LIMIT_MB` | 70% of the smaller host/cgroup memory limit (`0` = unbounded) | DataFusion operator memory pool with disk spill. Linux cgroup v1/v2 ancestor limits are honored. If host memory is unavailable, use a 1 GiB assumption before applying any cgroup cap. Invalid or overflowing values fail startup. This does not bound all process allocations. |
| `ICEGRES_DF_OPTS` | none | `;`-separated `datafusion.<section>.<key>=<value>` pairs applied on top of icegres's tuned DataFusion `SessionConfig`. An invalid entry (bad shape or unknown key) fails startup loudly. An escape hatch for tuning execution options without a rebuild. |

## Scan & query tuning

| Env var | Default | Meaning |
|---|---|---|
| `ICEGRES_SCAN_CONCURRENCY` | `32` (`0` disables the wrapper) | IO concurrency for Iceberg scans — manifest files, manifest entries, and data files fetched in parallel. Tuned against local RustFS on a 4-core box; raise it for higher-latency object stores, lower it to cap concurrent S3 requests. |
| `ICEGRES_SCAN_BATCH_SIZE` | `8192` (`0` = the reader's 1024 default) | Parquet reader batch size; matching DataFusion's execution batch size cuts per-batch overhead on large scans. |
| `ICEGRES_SCAN_ROW_SELECTION` | off | When enabled, the Parquet reader consults the page (column) index to skip non-matching data pages inside surviving row groups. **Off by default** because iceberg-rust's own writer emits no page index, so enabling it makes the reader error on icegres-written files — only enable it for external datasets whose files carry a page index. |
| `ICEGRES_TABLE_STATS` | on (`0`/`false`/`off`/`no` disables) | Feed each scanned snapshot's live row count to the DataFusion optimizer so hash joins pick the smaller build side. The count comes from the manifest *list* (one small object GET per snapshot, cached per `(table, snapshot)`); tables with delete manifests or missing counts honestly report no statistics. Deliberately advisory-only (reported inexact): statistics can never answer a query — `COUNT(*)` always executes the real scan, so results never depend on metadata. |

## Write buffer & durable tail (`icegres serve`)

`ICEGRES_WRITE_BUFFER_MAX_BYTES` defaults to 268435456 bytes, or 256 MiB.
Pending writes reserve bytes before durable staging and acknowledgment.
Reservations follow in-flight flushes and retained generations. Committed
generations stay charged for at least 30 seconds while readers can still
reference them, so sustained admission also depends on that retention window.
Overload returns a resource error instead of waiting while holding the buffer lock.
The row threshold remains a flush trigger. Replay refuses to discard
acknowledged data when the budget is too small; increase the budget to recover
the retained backlog. This limit does not cover every query, peer mirror,
decode temporary, or tail-backend disk allocation.


Opt-in. The tail options require `--write-buffer-ms > 0` and are mutually
exclusive with each other. See [`limitations.md`](limitations.md) for the
durability/loss model and [`open-tail-protocol.md`](open-tail-protocol.md) for
the tail read API.

| Env var · flag | Default | Meaning |
|---|---|---|
| `ICEGRES_WRITE_BUFFER_MS` · `--write-buffer-ms` | `0` (fully synchronous) | Buffered writes: INSERTs ack after an in-memory append, group-committed every N ms. An unclean kill loses ≤ N ms of acked writes (WARN on enable). |
| `ICEGRES_WRITE_BUFFER_MAX_ROWS` | `50000` (`0`/invalid → the default) | Row threshold that forces an early flush before the time interval elapses. |
| `ICEGRES_TAIL_DIR` · `--tail-dir` | off | Durable local fsync'd per-table WAL written before each buffered ack, replayed on boot. Single-node durability (losing the node/disk still loses the un-flushed tail). |
| `ICEGRES_TAIL_URL` · `--tail-url` | off | Durable Postgres-backed tail (mutually exclusive with `--tail-dir`); survives losing the compute node. An unreachable tail database blocks buffered writes (errors, never silent loss). |
| `ICEGRES_TAIL_QUORUM` · `--tail-quorum` | off | Three `host:port` `icekeeperd` acceptors; each buffered write is fsynced by 2 of 3 before ack — survives losing any single node incl. this one. |
| `ICEGRES_TAIL_API_PORT` · `--tail-api-port` | off | Serve the open tail read API (TailSnapshot/TailSubscribe over Arrow Flight); requires buffered mode + a durable tail. Auth rides `--auth-file`. |

## HA & fleet

| Env var · flag | Default | Meaning |
|---|---|---|
| `ICEGRES_TAIL_QUORUM_TIMEOUT_MS` | `10000` (floor `1000`) | How long a quorum append waits for a quorum of flush acks before one internal re-election, then poisoning the tail. |
| `ICEGRES_PEER_TAILS` · `--peer-tail` | off | Comma-separated tail APIs of buffering peer computes to mirror into this reader's scans (fleet overlays; a dead/silent peer falls back to commit cadence with one WARN). |
| `ICEGRES_PEER_TAIL_USER` | none (connect without credentials) | Single basic-auth username the `--peer-tail` subscriber presents to authed peers. |
| `ICEGRES_PEER_TAIL_PASSWORD` | empty (when user is set) | Password paired with `ICEGRES_PEER_TAIL_USER`. |

## Observability

| Env var | Default | Meaning |
|---|---|---|
| `RUST_LOG` | `info` | Standard `tracing` `EnvFilter` log-level filter (all three binaries). Each connection runs in a correlation span (`conn` id + peer). |
| `ICEGRES_LOG_FORMAT` | human-readable (`json` = structured lines) | Log output format for the `icegres` binary; `json` for log shippers (`icegresd`/`icekeeperd` log human-readable only). |
| `ICEGRES_SLOW_QUERY_MS` | `1000` (`0` disables) | Threshold above which a query logs a slow-query WARN and increments `icegres_queries_slow_total`. |
| `ICEGRES_QUERY_TIMING` | off | Emit per-stage timing diagnostic lines for reads and writes (parse/plan/execute, commit stages). Reads are buffered rather than streamed while enabled — diagnostics only, never in production. |

Metrics are exported in Prometheus format on `--health-port` at `/metrics`
(queries, connections, commit conflicts, freshness age, plan/result-cache
hits/misses, peer-tail ages).

## Maintenance tuning (`icegres maintain`)

Recurring knobs an operator running maintenance on a schedule will tune
(flag-only, no env bindings; all support `--execute` vs dry-run — see the crate
README's maintenance section for the workflow):

| Flag | Default | Meaning |
|---|---|---|
| `maintain compact --target-file-mb` | `128` | Target output data-file size for bin-pack compaction. |
| `maintain compact --min-input-files` | `2` | Minimum small files in a group before it is worth rewriting. |
| `maintain expire-snapshots --keep` | `10` | Newest snapshots to keep by commit time (branch/tag heads are kept regardless of age). |
| `maintain remove-orphans --older-than-hours` | `72` | Only delete unreferenced files older than this (the grace window that keeps in-flight commits safe). |

---

## Control plane daemon — `icegresd`

The optional wake-on-connect / scale-to-zero / branch-routing proxy. All knobs
are `ICEGRESD_*` (note the `D`). See [`p3-ha-scope.md`](p3-ha-scope.md) and
[`deployment.md`](deployment.md).

| Env var · flag | Default | Meaning |
|---|---|---|
| `ICEGRESD_HOST` · `--host` | `0.0.0.0` | Public listener bind address. |
| `ICEGRESD_PORT` · `--port` | `5432` | Public port clients connect to. |
| `ICEGRESD_MAX_CONNECTIONS` · `--max-connections` | `512` (`0` = unlimited) | Concurrent client connections. A client beyond the cap gets SQLSTATE 53300 `too_many_connections` after its startup packet, and the connection is closed. A client that has not authenticated holds its place for at most 15 s. |
| `ICEGRESD_MAX_COMPUTES` · `--max-computes` | `32` (`0` = unlimited) | Branch and read-replica computes running or starting at once. A connection that would spawn one more gets 53300; the main compute is never refused. Keep it at or above `--read-replicas-max` plus the branches you expect to be awake. |
| `ICEGRESD_MAX_SPAWNS_PER_WINDOW` · `--max-spawns-per-window` | `30` (`0` = unlimited) | Branch and read-replica compute spawns admitted per `--spawn-window-secs` (sliding window). Spawns beyond it get 53300. Supervised restarts of a crashed compute are not counted. |
| `ICEGRESD_SPAWN_WINDOW_SECS` · `--spawn-window-secs` | `60` | Length of the spawn-rate window. Must be > 0 when the spawn cap is on. |
| `ICEGRESD_ICEGRES_BIN` · `--icegres-bin` | sibling `icegres`, else PATH | Path to the `icegres` binary to spawn. |
| `ICEGRESD_COMPUTE_HOST` · `--compute-host` | `127.0.0.1` | Host computes bind/are dialed on (plain TCP; keep local). |
| `ICEGRESD_MAIN_PORT` · `--main-port` | `5439` | Fixed port of the main compute. |
| `ICEGRESD_IDLE_SHUTDOWN_SECS` · `--idle-shutdown-secs` | `300` | `--idle-shutdown-secs` passed to every spawned compute. |
| `ICEGRESD_WAKE_TIMEOUT_MS` · `--wake-timeout-ms` | `10000` | Budget for a spawned/scaled compute to accept TCP. |
| `ICEGRESD_STATUS_FILE` · `--status-file` | `<tmpdir>/icegresd-status.json` | JSON status file rewritten on every state change (also read by `icegresd status`). |
| `ICEGRESD_POOL_SIZE` · `--pool-size` | `8` (`0` disables pooling) | Warm pre-handshaked backend connections kept per compute. Silently forced off (with a boot WARN) when `ICEGRES_AUTH_FILE` is set in icegresd's environment — SCRAM sessions cannot be pre-authenticated, so all sessions go direct. |
| `ICEGRESD_POOL_USER` · `--pool-user` | `postgres` | `user` startup param the pool warms sessions with (mismatch → direct connect). |
| `ICEGRESD_POOL_IDLE_SECS` · `--pool-idle-secs` | `60` | Drain the warm pool after this many zero-client-session seconds. |
| `ICEGRESD_HEALTH_CHECK_MS` · `--health-check-ms` | `0` (off) | Process mode only: poll each compute's `/health` every N ms; 3 consecutive failures trigger supervised replacement. Auto-defaults to `1000` when `--lease-quorum` is set together with `ICEGRES_TAIL_QUORUM` (process mode). In k8s mode setting it is **refused at boot** — the kubelet liveness probe owns compute health there. |
| `ICEGRESD_LEASE_QUORUM` · `--lease-quorum` | none (single-instance mode) | Three `icekeeperd` acceptors forming a leader-lease log for icegresd redundancy. |
| `ICEGRESD_LEASE_TTL_MS` · `--lease-ttl-ms` | `6000` (floor `1000`) | Lease TTL; leader renews every TTL/3, standbys take over after ≥ TTL frozen. |
| `ICEGRESD_LEASE_HOLDER_ID` · `--lease-holder-id` | `icegresd-<pid>@<host>:<port>` | Diagnostic holder id written into lease records. |
| `ICEGRESD_READ_REPLICAS_MAX` · `--read-replicas-max` | `0` (off) | Max stateless read computes for `<db>:ro` autoscaling-lite. |
| `ICEGRESD_READ_REPLICA_SESSIONS` · `--read-replica-sessions` | `4` | Active-session threshold per replica before spawning another. |
| `ICEGRESD_REPLICA_PEER_TAIL` · `--replica-peer-tail` | none | `--peer-tail` address passed to every read replica. |
| `ICEGRESD_REPLICA_FRESHNESS_MS` · `--replica-freshness-ms` | none | `--freshness-ms` passed to every read replica. |
| `ICEGRESD_K8S_COMPUTE` · `--k8s-compute` | off | Kubernetes mode: the main compute is a remote pod (never forked/supervised). |
| `ICEGRESD_K8S_SCALE` · `--k8s-scale` | none | apps/v1 scale target (`deployments/<name>` or `statefulsets/<name>`) for wake-on-connect + idle scale-to-zero (implies `--k8s-compute`). |

**Admission.** When `ICEGRES_AUTH_FILE` is set in icegresd's own environment,
clients authenticate (SCRAM-SHA-256) against icegresd **before** any compute
is spawned or woken; a failed password or an unknown user gets 28P01 and
wakes nothing. Failures back off per client IP, as on `icegres serve`: each
recent failure adds 250 ms before that IP's next exchange (at most 5 s), and
failures decay after 60 s. A client has 15 s from connecting to a verified
exchange. icegresd then authenticates to the compute as that user, so the
computes must use the same auth file (in process mode they inherit it; in
Kubernetes mode give the icegresd pod and the compute pods the same file).
Without it, icegresd forwards the session and authentication, if any, runs
between the client and the compute, after the wake. The database name must
match `[A-Za-z0-9][A-Za-z0-9_.-]{0,62}` and a branch `[A-Za-z0-9][A-Za-z0-9_-]{0,62}`
(`<db>`, `<db>@<branch>` or `<db>:ro`); anything else gets 3D000 before a
compute is touched.

icegresd routes `CancelRequest`: it records the backend key each spliced
session received from its compute and forwards a cancel only to the compute
holding the session with that exact pid and secret. Any other cancel is
dropped without a reply. Keys pass through unchanged, so a client can only
cancel a statement whose secret it holds. A cancel is not authenticated, as
in PostgreSQL: with an auth file it is relayed before any SCRAM exchange,
never counts toward the per-IP backoff, and gets the same 15 s. A session
icegresd authenticated to the compute is routable like any other, and a
cancel that arrives over `--max-connections` is still relayed, with no 53300
reply. In Kubernetes mode the
recorded address is the compute Service; with more than one compute replica
behind that Service, a cancel can reach a pod that does not hold the session
and is then ignored there.

## Quorum acceptor daemon — `icekeeperd serve`

The consensus acceptor for `--tail-quorum` / `--lease-quorum`. Plain TCP, no
TLS/auth — deploy on a trusted/loopback network. See
[`p1-open-tail-scope.md`](p1-open-tail-scope.md).

| Env var · flag | Default | Meaning |
|---|---|---|
| `ICEKEEPER_HOST` · `--host` | `127.0.0.1` | Bind address. |
| `ICEKEEPER_PORT` · `--port` | **required** | Bind port. |
| `ICEKEEPER_DATA_DIR` · `--data-dir` | **required** | Data directory (control file + log segments), exclusively `flock`ed. |
| `ICEKEEPER_NODE_ID` · `--node-id` | `0` | Diagnostic node id, pinned into the data dir on first start. |
| `ICEKEEPER_MAX_CONNECTIONS` | `64` | Concurrent accepted sockets; excess connections wait in the OS backlog. |
| `ICEKEEPER_MAX_REQUESTS` | `16` | Concurrent decoded/processing requests. |
| `ICEKEEPER_REQUEST_BYTES` | `67108864` | Aggregate request allocation charge, reserved before body allocation. |
| `ICEKEEPER_RESPONSE_BYTES` | `67108864` | Aggregate response allocation charge, reserved before WAL reads or state mutation. |
| `ICEKEEPER_MAX_READ_BYTES` | `8388608` | Largest requested recovery range; larger ranges are rejected before reading WAL. |
| `ICEKEEPER_IO_TIMEOUT_MS` | `30000` | Deadline for each message read (from its first byte), state-lock wait, and response write. Does not cancel a started fsync. |
| `ICEKEEPER_IDLE_TIMEOUT_MS` | `900000` | How long a connection may wait between messages before the acceptor closes it. Must be at least `ICEKEEPER_IO_TIMEOUT_MS`. Peers that vanish without closing are detected sooner by TCP keepalive (30 s idle, then 3 probes 10 s apart). |

These limits are positive and finite; malformed/overflowing values fail startup.
Request admission charges eight times the wire body plus 32 times the JSON header,
covering retained/decoded copies and parser/record workspace conservatively. With
the default 64 MiB request budget, one atomic append must be smaller than 8 MiB,
and concurrent requests reduce that headroom. Raise the budget on every acceptor
and size pod memory accordingly for larger statements. Admission failures close
the connection before this request mutates the log; an earlier timed-out request
can still have completed, so retain the normal unknown-outcome recovery rules.

Responses reserve twice their read payload plus 2 MiB of header workspace. The
response budget must hold at least one maximum read with that workspace. The
wire-message ceiling remains 256 MiB, while JSON headers have a 64 KiB ceiling;
exceptionally long term histories can therefore require operational intervention
(see [Term histories and upgrades](#term-histories-and-upgrades)).
These are transport allocation limits, not a total RSS, WAL-disk, or proposer
recovery-memory budget. Helm's lease trio uses a 16 MiB request budget, an 8 MiB
response budget and 1 MiB read ranges; the keeper uses the standalone defaults.

One blocking worker at a time processes each acceptor's state. Votes and appends
still become durable before their ACK. Disconnecting or canceling a response waiter
does not cancel started disk work or release its admission charge prematurely. A
stuck filesystem operation can still delay shutdown; the network timeout cannot
interrupt an fsync safely.

### Term histories and upgrades

Every election appends a term to the term history that votes and `Elected`
messages carry. Proposers keep it bounded: terms that wrote nothing are
collapsed and terms that end below the quorum-held horizon (what every voter
has already seen covered) are pruned, so the history stays a few entries long
however many elections a tail goes through. Bounding never changes where an
acceptor joins: either it joins at the same point as with the full history, or
it is refused. An acceptor whose log shares no term with the elected history and
is not empty refuses to join (the proposer treats it as behind); re-seed it by
stopping it, moving its data dir aside and starting it empty, and it rejoins
from the quorum.

Acceptors advertise in their vote that they understand bounded histories. A
proposer bounds only when every acceptor that granted its vote advertises it;
otherwise it sends the full history, as older proposers do, so a half-upgraded
trio keeps working.

- **Upgrade order: every `icekeeperd` first, then the computes**
  (`icegres` with `--tail-quorum`, `icegresd` with `--lease-quorum`). Old
  computes send full histories, which upgraded acceptors accept. In the other
  order, a new compute bounds as soon as two upgraded acceptors elect it, and
  the third, still old, acceptor may be unable to join that election: the tail
  can run on two acceptors, with no failure margin, until the third is upgraded.
- **Rolling back below this version is unsupported once any election has
  bounded a history**, for the computes and the acceptors alike. An old
  proposer matches histories by position. Re-seeding does not make a rollback
  safe: a re-seeded acceptor adopts the elected history, which is already
  bounded, so old proposers and old acceptors would still match bounded
  histories by position and can accept a wrong start. There is no in-place
  rollback path.
- **An acceptor downgraded alone** (an old `icekeeperd` on a data dir that
  stores a bounded history) keeps refusing the full history new proposers send
  it, and the refusals look transient. Re-seed it.
- An acceptor refuses a vote or `Elected` message whose term history is
  invalid (terms or start LSNs out of order) and logs that history at error
  level.
- An acceptor whose stored history is too large for a vote response (more than
  the 64 KiB header can carry, from a build before bounding) bounds it at its
  own horizon on start and logs a warning. If it still cannot vote, it logs an
  error asking to re-seed it.


---

## Test / internal only — not operator knobs

These exist for the test suite, CI, or build and are **not** meant to be set in
production: `ICEGRES_DML_INJECT_CONFLICT`, `ICEGRES_MERGE_INJECT_CONFLICT`,
`ICEGRES_COMPACT_INJECT_CONFLICT` (409-retry fault injection),
`ICEGRES_TXN_DISABLE_ATOMIC`, `ICEGRES_LIVE_TESTS`, `ICEGRES_TEST_PG_URL`,
`ICEGRESD_K8S_SA_DIR` / `ICEGRESD_K8S_API_URL` (test service-account overrides;
real deployments use the injected `KUBERNETES_SERVICE_HOST`/`_PORT`),
`ICEGRES_HELM_BIN` / `ICEGRES_KUBECONFORM_BIN` / `ICEGRES_K8S_SCHEMA_DIR`
(tool paths for the `tests/helm.sh` chart gate), and the build-time
`ICEGRES_LONG_VERSION`.
