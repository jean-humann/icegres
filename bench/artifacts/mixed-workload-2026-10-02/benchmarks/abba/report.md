Four controlled fixture-version-2 runs completed with correct final data and no errors, hangs or query retries. Both predefined regression comparisons passed. On this fixture, the combined candidate increased transaction throughput by 15.2% and 15.8% in the two pairs and reduced transaction p50 by 14.3% and 14.7%. Read latency, replica visibility delay, overall mixed-operation throughput and sampled memory did not show a consistent improvement across both pairs.

Execution order was baseline-1, candidate-1, candidate-2, baseline-2. Each run used 20,000 rows in ten initial files, 300 synchronous single-row update transactions, one continuous analytical reader, one continuous point reader, and a separate replica revision probe after each commit. Two server processes each had a 1,024 MiB DataFusion memory pool. The whole-run timeout was 300 seconds. Compilation and other owned live gates were stopped before the first run; ordinary user/system processes were left running. Process-name/CPU snapshots are retained, so this should be described as a controlled local run on a shared workstation, not an isolated benchmark machine.

Baseline source was `714cbb2109bcf33e18595ab32ac8ace7a4b01ed7`, binary SHA256 `f73d1ec11f533a1901036770b6b1101cf14ef4201167991aa952bc9a5d659888`. Candidate source was `257faf3c2d8aae892c5308c0522e7da8a7d8d205`, binary SHA256 `3bd5e2d08b49e8c1dad7aaefdca488f20da1aae71aaf25db39c222d540ded46f`. Both frozen binaries and all four artifact hashes were checked. Their application lockfile hashes match. The baseline version text includes `-dirty`; its build manifest records a clean tracked tree and three untracked review documents. This qualifier is retained in the provenance rather than removed.

Host: Apple Mac15,6, arm64, 11 logical CPUs, 36 GiB physical RAM, macOS 27.2. Local OrbStack services were Lakekeeper 0.12.0, PostgreSQL 16-alpine and RustFS 1.0.0-alpha.91; exact image IDs and VM resources are in [host.json](host.json). Compiler, build command, complete source IDs, runner/checker hashes and binary manifests are in [comparison-manifest.json](comparison-manifest.json).

| Metric | Baseline 1 | Candidate 1 | Candidate 2 | Baseline 2 |
|---|---:|---:|---:|---:|
| Workload seconds | 38.166 | 33.127 | 32.651 | 37.814 |
| Transactions/s | 7.860 | 9.056 | 9.188 | 7.934 |
| Mixed operations/s | 200.230 | 196.664 | 200.454 | 196.197 |
| Writer + replica peak RSS, MiB | 326.484 | 313.250 | 339.766 | 334.516 |

All latency values below are milliseconds. Each summary count, nearest-rank p50/p95/p99, maximum and both throughput calculations were independently recomputed from the retained raw samples. All matched exactly, including four-decimal percentile rounding. Peak RSS is the runner’s sampled observation; it cannot be independently recomputed because the raw RSS series is not retained.

| Run | Measurement | n | p50 | p95 | p99 | Max |
|---|---|---:|---:|---:|---:|---:|
| baseline-1 | Transaction | 300 | 111.7814 | 138.0370 | 181.9831 | 258.1707 |
| baseline-1 | Analytical read | 3536 | 10.6012 | 14.6980 | 18.0121 | 45.8434 |
| baseline-1 | Point read | 3806 | 9.8739 | 14.2393 | 17.8234 | 44.9240 |
| baseline-1 | Replica visibility | 300 | 12.3342 | 16.5922 | 18.7352 | 25.2813 |
| candidate-1 | Transaction | 300 | 95.8104 | 117.6468 | 137.2403 | 174.3692 |
| candidate-1 | Analytical read | 3010 | 10.8361 | 15.1795 | 18.2482 | 37.5460 |
| candidate-1 | Point read | 3205 | 10.1715 | 14.7607 | 17.7733 | 37.0622 |
| candidate-1 | Replica visibility | 300 | 12.4578 | 16.7108 | 18.9634 | 20.9629 |
| candidate-2 | Transaction | 300 | 95.8772 | 108.2475 | 126.4673 | 148.8682 |
| candidate-2 | Analytical read | 3011 | 10.7412 | 14.5345 | 16.9176 | 33.5602 |
| candidate-2 | Point read | 3234 | 9.9665 | 14.1368 | 16.8578 | 34.6429 |
| candidate-2 | Replica visibility | 300 | 12.2225 | 16.0352 | 17.4113 | 27.6544 |
| baseline-2 | Transaction | 300 | 112.4244 | 126.0133 | 137.8173 | 183.4575 |
| baseline-2 | Analytical read | 3444 | 10.9386 | 14.5955 | 17.0208 | 27.2697 |
| baseline-2 | Point read | 3675 | 10.2828 | 14.1506 | 16.8816 | 26.6779 |
| baseline-2 | Replica visibility | 300 | 12.2190 | 16.4901 | 18.4611 | 20.6928 |

Pair 1 compares baseline 1 with candidate 1; pair 2 compares baseline 2 with candidate 2. The gate rejects any latency p50/p95/p99 increase over 20%, either throughput decrease over 10%, or peak RSS increase over 25%. Both pairs passed without threshold changes. Pair results are preserved separately in [pair-1.gate.log](pair-1.gate.log) and [pair-2.gate.log](pair-2.gate.log); detailed deltas and repeat ranges are in [analysis.json](analysis.json).

| Candidate change relative to paired baseline | Pair 1 | Pair 2 |
|---|---:|---:|
| Transaction p50 | -14.29% | -14.72% |
| Transaction p95 | -14.77% | -14.10% |
| Transaction p99 | -24.59% | -8.24% |
| Transactions/s | +15.21% | +15.81% |
| Analytical-read p95 | +3.28% | -0.42% |
| Point-read p95 | +3.66% | -0.10% |
| Replica-visibility p99 | +1.22% | -5.69% |
| Mixed operations/s | -1.78% | +2.17% |
| Peak RSS | -4.05% | +1.57% |

Transaction medians were stable across repeats: baseline 111.78 to 112.42 ms and candidate 95.81 to 95.88 ms. Tail estimates varied more: baseline transaction p99 was 137.82 to 181.98 ms, versus 126.47 to 137.24 ms for the candidate. With 300 transactions, p99 reflects only a few observations. Candidate RSS varied from 313.25 to 339.77 MiB; paired changes were -4.05% and +1.57%, so there is no demonstrated memory reduction. Analytical and point-read medians were a few percent worse in pair 1 and a few percent better in pair 2. In pair 2, individual maxima increased for analytical reads, point reads and visibility despite passing the percentile gate. Those maxima remain visible above and should not be described as across-the-board tail improvement.

The transaction improvement is consistent in these two pairs, while the sample is too small to establish a production SLO or capacity claim. Total operations/s combines three kinds of work, and readers issue different counts because they stop after the writer finishes. Transaction throughput also includes the serialized visibility probes between transactions. Visibility latency includes the replica query round trip. RSS covers the writer and replica only, sampled about every 50 ms; it excludes catalog/object storage and can miss brief peaks. No disk/network I/O or tail backlog measurement was recorded.

All four namespaces reached the cleanup-complete checkpoint. Each final PyIceberg verification checked every row’s balance, revision, bucket, uniqueness and total count. The timing script returned exit 0. Raw artifacts, operation checkpoints and server logs are retained under this directory. No failed v1 artifact was combined with these results, and no query was retried to conceal a stall.

This comparison isolates the final fixed first PR from the combined stacked implementation on this small local fixture. It does not benchmark Lakebase, production-sized tables, remote object-store latency, quorum durability/failover, multi-zone placement, buffered admission under outages or PostgreSQL isolation parity. The synchronous runner does not exercise the new quorum acceptor path. All four corrected runs completing is useful workload evidence; attribution of the earlier sampled stall specifically to the notification race remains an inference supported separately by the deterministic failing/passing dependency tests.
