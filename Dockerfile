#
# Multi-stage build for the icegres GA image.
#
#   docker build -t icegres:local .
#   docker run --rm -p 5439:5439 -p 8080:8080 \
#     -e ICEGRES_CATALOG_URI=https://catalog.example.com/catalog \
#     -e ICEGRES_WAREHOUSE=prod \
#     -e ICEGRES_S3_ENDPOINT=https://s3.example.com \
#     -e ICEGRES_S3_ACCESS_KEY=... -e ICEGRES_S3_SECRET_KEY=... \
#     icegres:local serve --host 0.0.0.0 --health-port 8080 \
#       --auth-file /etc/icegres/users --insecure=false
#
# The runtime stage is a slim Debian with a non-root user and CA certificates
# only — no compiler, no shell tooling beyond the base. See docs/deployment.md.
#
# The binaries are built with cargo-auditable, so the SBOM lists the Rust
# crates they actually contain. SBOM and provenance need a BuildKit builder
# that keeps attestations (e.g.
# `docker buildx create --use`); CI does the same (.github/workflows/ci.yml):
#   docker buildx build --sbom=true --provenance=mode=max \
#     --output type=local,dest=out .     # writes out/sbom.spdx.json

# Base images are pinned by digest, not only by tag, so a rebuild of the same
# commit starts from the same bytes; the tag stays for humans. The apt packages
# of the runtime stage are not pinned: they come from the current Debian
# archive at build time. Read a new digest with
# `docker buildx imagetools inspect <image:tag>`. The builder matches
# rust-toolchain.toml; TLS is rustls (pure Rust), so no system OpenSSL.
ARG RUST_IMAGE=docker.io/library/rust:1.96.1-bookworm@sha256:a339861ae23e9abb272cea45dfafde21760d2ce6577a70f8a926153677902663
ARG RUNTIME_IMAGE=docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e

# ---- dependency inputs -----------------------------------------------------
# What Cargo needs to resolve and compile the dependency graph, and nothing
# else: the manifest, the lockfile, and the path crates the manifest points at
# (vendor/, used by [patch.crates-io] overrides). This stage reruns on every
# source change, but it only deletes files: the builder copies its result,
# whose content changes only when the manifests or vendored crates do.
FROM ${RUST_IMAGE} AS dep-inputs
WORKDIR /build
COPY icegres ./icegres
RUN find icegres -mindepth 1 -maxdepth 1 \
      ! -name Cargo.toml ! -name Cargo.lock ! -name vendor \
      -exec rm -rf {} +

# ---- builder ---------------------------------------------------------------
FROM ${RUST_IMAGE} AS builder
WORKDIR /build

# cargo-auditable embeds the exact dependency list in each binary (a small
# linker section that survives strip), which the SBOM scanner reads: without
# it the stripped binaries yield an SBOM with no Rust crates at all.
RUN cargo install cargo-auditable --version 0.7.7 --locked

# Warm the dependency layer first: stub the crate's own targets so
# `cargo build` compiles the huge pinned dependency graph (datafusion /
# arrow / iceberg / tonic) into a cached layer that only busts when the
# manifests or vendored crates change. --locked: the image builds exactly the
# reviewed Cargo.lock, never a re-resolved one.
COPY --from=dep-inputs /build/icegres ./icegres
RUN mkdir -p icegres/src/bin \
 && echo 'fn main() {}' > icegres/src/main.rs \
 && echo 'fn main() {}' > icegres/src/bin/icegresd.rs \
 && echo 'fn main() {}' > icegres/src/bin/icekeeperd.rs \
 && printf 'fn main() {}\n' > icegres/build.rs \
 && cargo auditable build --release --locked --manifest-path icegres/Cargo.toml \
 && rm -rf icegres/src icegres/build.rs

# Now the real sources. `.git` is copied (see .dockerignore) so build.rs can
# stamp the commit SHA into `icegres --version`; without it the stamp is
# "unknown" and the build still succeeds. Only icegres/ is copied, so every
# other tracked file is absent here: mark those skip-worktree, or build.rs's
# `git status` would see them as deleted and stamp a clean commit "-dirty".
COPY .git ./.git
COPY icegres ./icegres
# Touch so cargo rebuilds the crate (not the cached deps) with real sources.
RUN git ls-files -z -- ':(exclude)icegres' | xargs -0 -r git update-index --skip-worktree \
 && touch icegres/src/main.rs icegres/src/bin/icegresd.rs \
          icegres/src/bin/icekeeperd.rs icegres/build.rs \
 && cargo auditable build --release --locked --manifest-path icegres/Cargo.toml \
 && cp icegres/target/release/icegres    /usr/local/bin/icegres \
 && cp icegres/target/release/icegresd   /usr/local/bin/icegresd \
 && cp icegres/target/release/icekeeperd /usr/local/bin/icekeeperd

# ---- runtime ---------------------------------------------------------------
FROM ${RUNTIME_IMAGE} AS runtime

# ca-certificates: rustls verifies the REST catalog / S3 TLS chains against the
# system trust store. tini: PID 1 signal forwarding so SIGTERM reaches icegres
# and triggers the graceful drain (R14) instead of being swallowed.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tini \
 && rm -rf /var/lib/apt/lists/*

# Non-root, no home, no shell login. UID/GID fixed so volume ownership is
# predictable across hosts.
RUN groupadd --gid 10001 icegres \
 && useradd  --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin icegres

COPY --from=builder /usr/local/bin/icegres    /usr/local/bin/icegres
COPY --from=builder /usr/local/bin/icegresd   /usr/local/bin/icegresd
COPY --from=builder /usr/local/bin/icekeeperd /usr/local/bin/icekeeperd

USER 10001:10001

# pgwire (5439), Arrow Flight SQL (50051), health/metrics (8080 by convention;
# enable with --health-port 8080). Documentation only — publish with -p.
EXPOSE 5439 50051 8080

# No Docker HEALTHCHECK by design: this service's health is served on
# --health-port (liveness `/health`, catalog-aware readiness `/ready`,
# `/metrics`) for orchestrators to probe — the correct split for k8s/Nomad
# (see docs/deployment.md). A Docker HEALTHCHECK that connects to the catalog
# would conflate a catalog outage with an unhealthy container; a pure-TCP one
# would need extra tooling in this minimal image. Enable the port with
# `serve --health-port 8080` and point your platform's probes at it.

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/icegres"]
CMD ["serve", "--host", "0.0.0.0"]
