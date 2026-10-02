# Mixed workload validation evidence

Validation completed on 2026-10-02. The records below identify the tested sources, executed commands, frozen binaries and the limits of each result.

The baseline is PR22 at `714cbb2109bcf33e18595ab32ac8ace7a4b01ed7`. The candidate is the five-PR stack at `257faf3c2d8aae892c5308c0522e7da8a7d8d205`. The baseline already contains the authorization, write-safety, SQLAlchemy, reader-notification and catalog-drop fixes. Comparing these builds measures the combined changes after that corrected baseline on the specified workload. It does not isolate individual PRs, compare Icegres with Lakebase or measure the entire stack against the original repository baseline. This evidence commit adds documentation and retained artifacts after the candidate build.

## Contents

- `manifests/baseline.json` and `manifests/candidate.json` record each frozen source, source tree, lockfile and three binary hashes.
- `manifests/host.json` records the host, container runtime and local fixture image IDs.
- [verification.json](verification.json) records each completed gate's command, working directory, exit code, log and checksum. `commands/root-executions.json` preserves the root's original execution record; separately owned commands are identified in the verification record.
- `commands/secure_orm_runner.py` preserves the exact secure-client orchestration. It generates fixture credentials and certificates; original absolute paths need adjustment when rerunning elsewhere.
- `logs/` preserves the command output. Logs can contain the original absolute workspace paths and ANSI color sequences.
- [benchmarks/abba/report.md](benchmarks/abba/report.md) contains all four final fixture-v2 runs and both pair verdicts. The directory preserves each raw artifact, progress sidecar, runner/server log, process snapshot and checksum manifest.

For publication, local home-directory paths were replaced by `$WORKTREE`, `$HOME`, `$XDG_CACHE_HOME` and `$CODEX_HOME`, and process snapshots keep only the CPU share and the names of the benchmark's own processes (`other` for the rest). Both checksum manifests and the checksums in `verification.json` were recomputed after that redaction; measured values are unchanged.
- [benchmarks/independent-audit.json](benchmarks/independent-audit.json) records a second calculation of every raw count, percentile, maximum and throughput. Run `python3 commands/audit_samples.py` from this directory to reproduce it without importing the benchmark implementation.

## Completed baseline checks

The strict-live release suite passed 477 test invocations: 384 for icegres, 55 for icegresd and 38 for icekeeperd, with no failures or ignored tests. These are invocations across binaries, not a claim of 477 unique test cases. The separate live safety suite passed nine tests. The full installed-client e2e script passed 295 assertions.

The secure SQLAlchemy and driver probe passed 14 checks, recorded two specific expected failures, and skipped none. The additional certificate check passed with TLS verify-full. SQLAlchemy 2.1.2 reflection ran through psycopg2 2.9.13 and pg8000 1.31.5, with pandas 3.0.6 on Python 3.14.7. The two expected failures are named server-side cursors and a bound extended-protocol SELECT inside an explicit transaction. Neither capability is claimed supported.

The e2e invocation itself did not set the secure A8 variables, so its two secure skips are covered by the separate zero-skip secure probe. ODBC and .NET were absent and remain untested. Its ADBC PostgreSQL ingest lane stops during column discovery, so the COPY rejection path remains unvalidated. Expected failures and unavailable optional drivers are not passing feature coverage. The successful Flight bulk-ingest checks remain separate evidence.

## Completed candidate checks

The combined stack passed 523 strict-live release Rust test invocations: 412 for icegres, 64 for icegresd and 47 for icekeeperd, with no failures or ignored tests. Formatting, the default release build and strict all-targets release clippy passed. Clippy passed both managed and no-default-features configurations. The frozen candidate also passed nine live safety tests, 295 end-to-end assertions and 71 tail-durability assertions. The browser gate passed 14 JavaScript tests with no failures or skips, plus the real Chrome smoke across all four data lanes. The final Helm invocation passed 184 assertions, including strict schemas for Kubernetes 1.31.0 and 1.34.0 across seven profiles. ServiceMonitor was excluded from standard schema validation.

These full baseline and candidate suites validate the two named sources. They are not separate full-suite executions at each intermediate PR head. The command record also retains eight benchmark gate regressions, three browser-gate regressions, three A8 matcher regressions and the history check.

## Controlled mixed measurements

All four runs completed 300 transactions, verified every final row and reached cleanup with no errors. Their order was baseline 1, candidate 1, candidate 2, baseline 2. The fixture used 20,000 rows in ten initial files, one writer, continuous aggregate and point readers, and independent replica visibility probes. Each server had a configured 1,024 MiB DataFusion pool. The host was a shared macOS workstation with local Lakekeeper and RustFS services; builds and other owned live gates were stopped during timing. Opt-in primary-key enforcement was off. Synchronous commits do not exercise quorum acceptors or buffered outage admission.

| Metric | Baseline 1 | Candidate 1 | Candidate 2 | Baseline 2 |
| --- | ---: | ---: | ---: | ---: |
| Transactions/s | 7.860 | 9.056 | 9.188 | 7.934 |
| Transaction p95, ms | 138.0370 | 117.6468 | 108.2475 | 126.0133 |
| Mixed operations/s | 200.230 | 196.664 | 200.454 | 196.197 |
| Sampled writer + replica peak RSS, MiB | 326.484 | 313.250 | 339.766 | 334.516 |

Transaction throughput increased 15.21% and 15.81%; transaction p95 decreased 14.77% and 14.10% in the two pairs. Both gates passed unchanged limits of at most 20% higher latency p50/p95/p99, 10% lower throughput and 25% higher sampled peak RSS. Reader latency, visibility, total operations/s and RSS varied in direction. Pair 2's analytical-read, point-read and visibility maxima increased. There is no consistent reader or memory improvement claim.

The [complete measurement report](benchmarks/abba/report.md) retains every sample count and latency summary. Independent arithmetic reproduced each count, nearest-rank percentile, maximum and throughput exactly. It also verified all 30 original payload hashes and the complete progress checkpoints. The RSS time series was not retained, so only the reported sampled peak can be checked. Four short runs do not establish statistical confidence for a production SLO. Transaction throughput includes time spent on serialized visibility probes, and readers stop when the writer finishes. No raw samples were pooled or runs selected by speed.

## Client expected failures and uncovered paths

| Client case | Actual evidence | Required follow-up |
| --- | --- | --- |
| psycopg2 named cursor | `0A000` with `statement is not supported inside a transaction block: this statement type`; A8 requires both code and message. | Implement and test cursor lifetime, FETCH, CLOSE and transaction behavior before claiming support. |
| pg8000 bound transaction SELECT | `0A000` with `SELECT inside an explicit transaction is supported on the simple query protocol only`; A8 requires both code and message. | Preserve portal result formats while executing transaction reads before lifting this limit. |
| JDBC transaction SELECT | `org.postgresql.util.PSQLException` with the same simple-query-only message. The probe checks `getSQLState()` equals `0A000`. | Test actual extended transaction reads and binary/text result formats after implementation. |
| ADBC PostgreSQL transaction SELECT | `ProgrammingError: INVALID_ARGUMENT: [libpq] Failed to execute prepared statement: PGRES_FATAL_ERROR ERROR: SELECT inside an explicit transaction is supported on the simple query protocol only`. The rendered log truncates the rest. | The same transaction-format limit applies. This probe's XFAIL matcher is broader than A8's; retain the actual result rather than treating every exception as proof of the named limitation. |
| ADBC PostgreSQL bulk ingest | `ProgrammingError: INVALID_ARGUMENT: [libpq] Column "trip_id" does not exist in target table "demo" . "adbc_ingest"`. No COPY request is established by this output. | Fix or validate the driver's metadata preflight, then demonstrate either a specific unsupported-COPY rejection or correct binary COPY ingestion. This run does neither. |

ADBC Flight SQL appended 5,000 rows and separately verified that a 100-row bulk ingest created one Iceberg commit. Those checks do not establish PostgreSQL COPY support or a sustained ingestion capacity.

The baseline clippy command ran at HEAD `7567c48` with the final cache source edits still unstaged. The executing owner confirmed those exact Rust bytes became commits `8803ae6` and `714cbb2`. This mapping is recorded separately from the clean tracked-source build manifest.

The baseline version strings include `-dirty`. Its frozen manifest records clean tracked source and three untracked review documents/patches. Preserve that distinction alongside the source-tree and binary hashes rather than stripping the label.

## Regression controls

Five new catalog-registration and insert-planning tests failed when their guards were disabled, then passed with the restored implementation. Three Iceberg notification tests timed out with the original ordering and passed with the correction. The intentionally failing logs are stored under `logs/controls/`; exit101 is the expected negative-control outcome, not a failed final gate. These controls establish the specific races the tests exercise. They do not conclusively attribute the earlier aggregate stall.

## Bounds on interpretation

Helm render assertions and strict Kubernetes schemas do not demonstrate actual multi-zone availability. Local durability/failover tests do not establish a production RPO/RTO.

A successful local mixed fixture does not establish remote-storage capacity, sustained buffered throughput, database-wide snapshot isolation or a vendor performance ranking. RSS covers compute only and can miss short peaks; catalog/object storage, disk/network traffic and durable backlog were not measured.

The earlier 294-assertion diagnostic run excluded SQLAlchemy A8 and is not included as a full release gate. Earlier fixture-v1 measurements are not valid comparison partners for fixture v2.
