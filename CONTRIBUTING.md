# Contributing to icegres

The operating contract for changes — branch discipline, commit format, and the
pre-merge gates — lives in [`CLAUDE.md`](CLAUDE.md). It is written for both
human and AI contributors and is enforced by `scripts/verify-history.sh`;
everything below is a human-friendly summary, and `CLAUDE.md` wins on detail.

## The short version

1. **Branch**: develop on a feature branch, never on `main`. Keep history
   linear (rebase, don't merge); one concern per commit.
2. **Commits**: Conventional Commits with a body —
   `type(scope): summary` (≤ 72 chars, imperative), then a short paragraph on
   *what* and *why*. Run `bash scripts/verify-history.sh` before pushing; it
   enforces the full rules (including required trailers) and must exit 0.
3. **Gates** (all must be green before merge):
   - `cargo fmt --check`
   - `cargo clippy --release --all-targets -- -D warnings`
   - `cargo test --release` against the live local stack
     (`bash infra/scripts/up.sh` brings it up)
   - `icegres/tests/e2e.sh`, `icegres/tests/tail_durability.sh`, and
     `tests/helm.sh` where the change touches those areas
   - `cargo deny check`
4. **Review**: a fresh-eyes review (independent of the implementer) must be
   clean before merge. On any regression: fix or revert — never merge over a
   known break.
5. **Do not bump the pinned dependency matrix** (`iceberg-rust` / DataFusion /
   arrow / `rust-toolchain.toml`) as a side effect — it is deliberately pinned
   and moves only as a coordinated change.

## Getting a dev environment

```bash
bash infra/scripts/up.sh        # Lakekeeper + RustFS + Postgres, local
cargo build --release --bins    # in icegres/
icegres seed && icegres serve   # demo data + pgwire on :5439
```

See [`icegres/README.md`](icegres/README.md) for the full tour,
[`docs/configuration.md`](docs/configuration.md) for every knob, and
[`docs/limitations.md`](docs/limitations.md) before filing behavior issues —
many deliberate non-goals are documented there with their rationale.

### Reusing a live test stack

`ICEGRES_E2E_EXTERNAL_STACK=1 bash icegres/tests/e2e.sh` uses an already running
local stack without starting or stopping its containers. Use an isolated test
warehouse and database. The suite creates fixtures and exercises crashes.

By default, the suite builds all three release binaries. To test a fixed build,
set `ICEGRES_E2E_BIN_DIR` to a directory containing executable `icegres`,
`icegresd` and `icekeeperd` binaries. The suite checks all three before running.

The SQLAlchemy 2 ORM probe and the Flight SQL DB-API probe can require different
Python dependencies. In particular, `flightsql-dbapi` can constrain SQLAlchemy
to version 1.4. Keep the ORM probe's SQLAlchemy 2 and pandas environment on
`PATH`, and set `ICEGRES_FLIGHT_DBAPI_PYTHON` to the Python executable in a
separate environment containing `flightsql-dbapi`, its SQLAlchemy dependency
and pandas. Both probes run when their dependencies are installed.

## CI

GitHub Actions runs two workflows. Every action is pinned by commit SHA, and
the jobs get a read-only token.

**`.github/workflows/ci.yml`** runs on every pull request and on every push to
`main`. A new push to a PR cancels that PR's previous run. Each job must pass
before a merge:

| Job | What it runs (in `icegres/` unless noted) |
|---|---|
| rustfmt | `cargo fmt --all -- --check` |
| clippy | `cargo clippy --release --locked --all-targets -- -D warnings`, with default features and again with `--no-default-features` |
| cargo test | `cargo test --release --locked` (the live tests skip themselves: no stack here) |
| vendored crate tests | `cargo test --release --locked --manifest-path vendor/<crate>/Cargo.toml --lib` for each crate under `icegres/vendor/` |
| cargo deny | `cargo deny --locked check bans licenses sources` gates the merge. `cargo deny --locked check advisories` runs too and shows red on a finding, but does not block, because the RustSec database changes independently of the PR |
| helm lint + kubeconform | `ICEGRES_HELM_REQUIRE=1 bash tests/helm.sh` from the repo root; a tool bootstrap failure fails the job instead of skipping |
| docker build | `docker build .` with no push, a `--version` smoke test of the three binaries, and an SPDX SBOM plus provenance uploaded as the `icegres-image-attestations` artifact |

To run the same checks locally, use the commands in the table. Two of them need
extra tools. `tests/helm.sh` needs Go 1.24 or later the first time, to build
its pinned helm and kubeconform. For the SBOM you need a BuildKit builder that
keeps attestations:

```bash
docker buildx create --use --name icegres-sbom
docker buildx build --sbom=true --provenance=mode=max \
  --output type=local,dest=out .   # out/sbom.spdx.json, out/provenance.json
```

**`.github/workflows/e2e.yml`** runs the live-stack suites against Postgres,
RustFS and Lakekeeper, from the pinned containers in `infra/compose.yaml`. It
runs nightly and on demand (Actions → E2E → Run workflow). It also runs on pull
requests that change the stack plumbing. It never gates a merge. It runs:

- `icegres/tests/e2e.sh`;
- the stack-gated cargo tests (`ICEGRES_TEST_PG_URL`, `ICEGRES_LIVE_TESTS=1`);
- `icegres/tests/tail_durability.sh`;
- `icegres/tests/pinned_bound.sh`.

To run them locally on Linux with Docker:

```bash
export ICEGRES_STACK=compose
bash infra/scripts/up.sh              # or let e2e.sh start it
bash icegres/tests/e2e.sh
bash infra/scripts/down.sh            # stops the containers, drops the state
```

Without `ICEGRES_STACK=compose`, the scripts use the source-built stack
described in `infra/README.md`.

## Security issues

Never report suspected vulnerabilities in public issues — see
[`SECURITY.md`](SECURITY.md).
