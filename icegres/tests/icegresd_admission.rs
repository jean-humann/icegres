//! icegresd admission, exercised against the real binary: nothing is spawned
//! for a client that fails authentication or names an invalid endpoint, the
//! connection and compute caps answer 53300 too_many_connections, and a
//! CancelRequest, which is never authenticated, reaches the session it names
//! with or without an auth file.
//!
//! The `--icegres-bin` is a shell script that records which compute was
//! spawned (a marker file per branch, holding its pid) and then sleeps
//! without binding its port, so a spawn is observable and never becomes
//! ready. The cancel tests run icegresd in `--k8s-compute` mode against an
//! in-process fake compute instead (see [`FakeCompute`]).

use std::net::TcpListener as StdListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use tokio_postgres::error::SqlState;

const FAKE_COMPUTE: &str = r#"#!/bin/sh
b=main
while [ $# -gt 0 ]; do
  if [ "$1" = "--branch" ]; then b="$2"; fi
  shift
done
echo $$ > "$ICEGRESD_TEST_MARKERS/spawned-$b"
exec sleep 60
"#;

fn scratch(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("icegresd-admission-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("markers")).expect("create the scratch directory");
    dir
}

fn free_port() -> u16 {
    StdListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .expect("allocate a free port")
}

/// A running icegresd, killed on drop.
struct Icegresd {
    child: Child,
    port: u16,
    dir: PathBuf,
}

impl Icegresd {
    fn start(dir: &Path, extra: &[&str], auth_file: Option<&Path>) -> Self {
        Self::start_with(dir, free_port(), 0, extra, auth_file)
    }

    /// `start` with the main compute's port and the pool size chosen.
    fn start_with(
        dir: &Path,
        main_port: u16,
        pool_size: usize,
        extra: &[&str],
        auth_file: Option<&Path>,
    ) -> Self {
        use std::os::unix::fs::PermissionsExt as _;
        let fake = dir.join("fake-icegres.sh");
        std::fs::write(&fake, FAKE_COMPUTE).expect("write the fake compute");
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755))
            .expect("make the fake compute executable");
        let port = free_port();
        let main_port = main_port.to_string();
        let pool_size = pool_size.to_string();
        let port_s = port.to_string();
        let status = dir.join("status.json");
        let log = std::fs::File::create(dir.join("icegresd.log")).expect("create the log");
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_icegresd"));
        cmd.args([
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            &port_s,
            "--main-port",
            &main_port,
            "--pool-size",
            &pool_size,
            "--icegres-bin",
            fake.to_str().expect("utf-8 path"),
            "--status-file",
            status.to_str().expect("utf-8 path"),
        ])
        .args(extra)
        .env_remove("ICEGRES_AUTH_FILE")
        .env_remove("ICEGRES_AUTHZ_FILE")
        .env("ICEGRESD_TEST_MARKERS", dir.join("markers"))
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(log.try_clone().expect("clone the log handle"))
        .stderr(log);
        if let Some(file) = auth_file {
            cmd.env("ICEGRES_AUTH_FILE", file);
        }
        let child = cmd.spawn().expect("spawn icegresd");
        let daemon = Icegresd {
            child,
            port,
            dir: dir.to_path_buf(),
        };
        // Wait for the listening line rather than probing the port: a probe
        // is a client too and would hold a --max-connections permit.
        let deadline = Instant::now() + Duration::from_secs(30);
        while !daemon.log().contains("control plane listening") {
            assert!(
                Instant::now() < deadline,
                "icegresd did not listen; log:\n{}",
                daemon.log()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        daemon
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("icegresd.log")).unwrap_or_default()
    }

    fn spawned(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(self.dir.join("markers"))
            .expect("read the markers")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    async fn wait_spawned(&self, marker: &str) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while !self.spawned().iter().any(|m| m == marker) {
            assert!(
                Instant::now() < deadline,
                "{marker} never appeared; log:\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn connect(
        &self,
        user: &str,
        password: &str,
        db: &str,
    ) -> Result<(), tokio_postgres::Error> {
        let (client, conn) = tokio_postgres::Config::new()
            .host("127.0.0.1")
            .port(self.port)
            .user(user)
            .password(password)
            .dbname(db)
            .connect_timeout(Duration::from_secs(30))
            .connect(tokio_postgres::NoTls)
            .await?;
        drop(client);
        drop(conn);
        Ok(())
    }

    async fn refused(&self, user: &str, password: &str, db: &str) -> tokio_postgres::Error {
        match self.connect(user, password, db).await {
            Ok(()) => panic!("{user}@{db} connected; log:\n{}", self.log()),
            Err(e) => e,
        }
    }
}

impl Drop for Icegresd {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // Reap the fake computes: SIGKILL above skips icegresd's own clean
        // shutdown of its children. Each marker holds its compute's pid
        // (the script execs `sleep`, which keeps the pid).
        for marker in self.spawned() {
            let pid =
                std::fs::read_to_string(self.dir.join("markers").join(marker)).unwrap_or_default();
            let pid = pid.trim();
            if !pid.is_empty() {
                let _ = Command::new("kill")
                    .args(["-9", pid])
                    .stderr(Stdio::null())
                    .status();
            }
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn code(e: &tokio_postgres::Error) -> Option<&SqlState> {
    e.code()
}

/// The server's message (`Display` on the error says only "db error").
fn message(e: &tokio_postgres::Error) -> String {
    e.as_db_error()
        .map_or_else(|| e.to_string(), |db| db.message().to_string())
}

#[tokio::test]
async fn a_client_that_fails_authentication_never_spawns_a_compute() {
    let dir = scratch("auth");
    let auth = dir.join("auth.conf");
    std::fs::write(&auth, "alice:s3cret\n").expect("write the auth file");
    let d = Icegresd::start(&dir, &["--wake-timeout-ms", "1500"], Some(&auth));

    for (user, password, db) in [
        ("alice", "wrong", "icegres@dev"),
        ("alice", "wrong", "icegres"),
        ("mallory", "s3cret", "icegres@dev"),
    ] {
        let e = d.refused(user, password, db).await;
        assert_eq!(
            code(&e),
            Some(&SqlState::INVALID_PASSWORD),
            "{user}/{db}: {e}"
        );
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(d.spawned(), Vec::<String>::new(), "log:\n{}", d.log());

    // The right password gets past icegresd and wakes the compute (which
    // never becomes ready here, so the session itself fails with 57P03).
    let e = d.refused("alice", "s3cret", "icegres@dev").await;
    assert_eq!(code(&e), Some(&SqlState::CANNOT_CONNECT_NOW), "{e}");
    d.wait_spawned("spawned-dev").await;
}

#[tokio::test]
async fn an_invalid_database_or_branch_is_refused_before_spawning() {
    let dir = scratch("names");
    let d = Icegresd::start(&dir, &[], None);
    let long_branch = format!("icegres@{}", "b".repeat(64));
    for db in [
        "icegres@-x",
        "icegres@a b",
        "icegres@../../etc",
        "icegres@dot.ted",
        "bad name@dev",
        "-icegres",
        long_branch.as_str(),
    ] {
        let e = d.refused("alice", "any", db).await;
        assert_eq!(code(&e), Some(&SqlState::INVALID_CATALOG_NAME), "{db}: {e}");
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(d.spawned(), Vec::<String>::new(), "log:\n{}", d.log());
}

#[tokio::test]
async fn the_compute_cap_answers_too_many_connections() {
    let dir = scratch("computes");
    let d = Icegresd::start(
        &dir,
        &["--max-computes", "1", "--wake-timeout-ms", "20000"],
        None,
    );
    // Branch a takes the only place while it starts.
    let port = d.port;
    let first = tokio::spawn(async move {
        let _ = tokio_postgres::Config::new()
            .host("127.0.0.1")
            .port(port)
            .user("alice")
            .dbname("icegres@a")
            .connect(tokio_postgres::NoTls)
            .await;
    });
    d.wait_spawned("spawned-a").await;

    let e = d.refused("alice", "any", "icegres@b").await;
    assert_eq!(code(&e), Some(&SqlState::TOO_MANY_CONNECTIONS), "{e}");
    assert!(message(&e).contains("--max-computes"), "{}", message(&e));
    assert!(!d.spawned().iter().any(|m| m == "spawned-b"));

    // The main compute is never refused by the cap.
    let main = tokio::spawn({
        let db = "icegres";
        async move {
            let _ = tokio_postgres::Config::new()
                .host("127.0.0.1")
                .port(port)
                .user("alice")
                .dbname(db)
                .connect(tokio_postgres::NoTls)
                .await;
        }
    });
    d.wait_spawned("spawned-main").await;
    first.abort();
    main.abort();
}

#[tokio::test]
async fn the_spawn_rate_cap_answers_too_many_connections() {
    let dir = scratch("rate");
    let d = Icegresd::start(
        &dir,
        &[
            "--max-spawns-per-window",
            "1",
            "--spawn-window-secs",
            "600",
            "--wake-timeout-ms",
            "300",
        ],
        None,
    );
    // The first spawn is admitted (and fails readiness: 57P03).
    let e = d.refused("alice", "any", "icegres@a").await;
    assert_eq!(code(&e), Some(&SqlState::CANNOT_CONNECT_NOW), "{e}");
    d.wait_spawned("spawned-a").await;
    // The window is spent: neither a new branch nor a retry of a spawns.
    for db in ["icegres@b", "icegres@a"] {
        let e = d.refused("alice", "any", db).await;
        assert_eq!(code(&e), Some(&SqlState::TOO_MANY_CONNECTIONS), "{db}: {e}");
        assert!(
            message(&e).contains("--max-spawns-per-window"),
            "{}",
            message(&e)
        );
    }
    assert_eq!(d.spawned(), vec!["spawned-a".to_string()]);
}

#[tokio::test]
async fn the_connection_cap_answers_too_many_connections() {
    let dir = scratch("conns");
    let d = Icegresd::start(&dir, &["--max-connections", "1"], None);
    // A client that has not sent its startup packet yet holds the slot.
    let _held = tokio::net::TcpStream::connect(("127.0.0.1", d.port))
        .await
        .expect("connect");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let e = d.refused("alice", "any", "icegres").await;
    assert_eq!(code(&e), Some(&SqlState::TOO_MANY_CONNECTIONS), "{e}");
    assert!(d.spawned().is_empty());
}

#[tokio::test]
async fn failed_authentications_back_off_and_the_right_password_still_gets_in() {
    let dir = scratch("throttle");
    let auth = dir.join("auth.conf");
    std::fs::write(&auth, "alice:s3cret\n").expect("write the auth file");
    let d = Icegresd::start(&dir, &["--wake-timeout-ms", "300"], Some(&auth));

    // Each failure from this IP adds 250 ms before its next exchange.
    let mut last = Duration::ZERO;
    for _ in 0..5 {
        let t0 = Instant::now();
        let e = d.refused("alice", "wrong", "icegres").await;
        assert_eq!(code(&e), Some(&SqlState::INVALID_PASSWORD), "{e}");
        last = t0.elapsed();
    }
    // The fifth attempt waited for four failures: 1 s.
    assert!(
        last >= Duration::from_millis(950),
        "the fifth failed attempt was not slowed ({last:?}); log:\n{}",
        d.log()
    );
    assert!(
        d.log().contains("throttling this peer"),
        "log:\n{}",
        d.log()
    );

    // After the backoff (5 failures: 1.25 s) the right password passes
    // icegresd and wakes the compute, which never gets ready here: 57P03.
    let t0 = Instant::now();
    let e = d.refused("alice", "s3cret", "icegres@dev").await;
    assert_eq!(code(&e), Some(&SqlState::CANNOT_CONNECT_NOW), "{e}");
    assert!(
        t0.elapsed() >= Duration::from_millis(1200),
        "the backoff was skipped"
    );
    d.wait_spawned("spawned-dev").await;
}

#[tokio::test]
async fn the_compute_cap_admits_exactly_its_number_of_computes() {
    let dir = scratch("cap3");
    let d = Icegresd::start(
        &dir,
        &["--max-computes", "3", "--wake-timeout-ms", "20000"],
        None,
    );
    let port = d.port;
    // Ten cold branches at once: three spawn, the others get 53300.
    let clients: Vec<_> = (0..10)
        .map(|i| {
            tokio::spawn(async move {
                tokio_postgres::Config::new()
                    .host("127.0.0.1")
                    .port(port)
                    .user("alice")
                    .dbname(format!("icegres@b{i}"))
                    .connect(tokio_postgres::NoTls)
                    .await
                    .err()
                    .and_then(|e| e.code().cloned())
            })
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(15);
    while d.spawned().len() < 3 {
        assert!(
            Instant::now() < deadline,
            "only {:?} spawned under --max-computes 3; log:\n{}",
            d.spawned(),
            d.log()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The refused ones answer at once; the admitted three are still waiting
    // for their computes.
    let mut refused = 0;
    for c in clients {
        if let Ok(Ok(Some(code))) = tokio::time::timeout(Duration::from_secs(2), c).await {
            assert_eq!(code, SqlState::TOO_MANY_CONNECTIONS);
            refused += 1;
        }
    }
    assert_eq!(refused, 7, "log:\n{}", d.log());
    assert_eq!(d.spawned().len(), 3, "{:?}", d.spawned());
}

// -------- CancelRequest through icegresd --------

const CANCEL_REQUEST: u32 = 80_877_102;

/// The fake compute's per-session secret: derived from the pid, so a test
/// can predict the key a session got.
fn secret_of(pid: i32) -> [u8; 4] {
    (pid as u32).wrapping_mul(2_654_435_761).to_be_bytes()
}

fn cancel_packet(pid: i32, secret: &[u8]) -> Vec<u8> {
    let mut p = ((12 + secret.len()) as u32).to_be_bytes().to_vec();
    p.extend_from_slice(&CANCEL_REQUEST.to_be_bytes());
    p.extend_from_slice(&pid.to_be_bytes());
    p.extend_from_slice(secret);
    p
}

fn backend_msg(ty: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![ty];
    m.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    m.extend_from_slice(body);
    m
}

/// A stand-in for a remote (`--k8s-compute`) compute that asks no password:
/// each session gets AuthenticationOk, a BackendKeyData with the next pid
/// (1001, 1002, ...) and ReadyForQuery, then is held open. Every
/// CancelRequest it receives is recorded verbatim; connections that send
/// nothing (icegresd's readiness probes) are ignored.
struct FakeCompute {
    port: u16,
    sessions: Arc<AtomicI32>,
    cancels: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl FakeCompute {
    async fn start() -> Self {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the fake compute");
        let port = l.local_addr().expect("fake compute address").port();
        let sessions = Arc::new(AtomicI32::new(0));
        let cancels = Arc::new(Mutex::new(Vec::new()));
        let (s, c) = (sessions.clone(), cancels.clone());
        tokio::spawn(async move {
            while let Ok((conn, _)) = l.accept().await {
                tokio::spawn(Self::serve(conn, s.clone(), c.clone()));
            }
        });
        FakeCompute {
            port,
            sessions,
            cancels,
        }
    }

    async fn serve(
        mut conn: tokio::net::TcpStream,
        sessions: Arc<AtomicI32>,
        cancels: Arc<Mutex<Vec<Vec<u8>>>>,
    ) {
        let mut len = [0u8; 4];
        if conn.read_exact(&mut len).await.is_err() {
            return; // a readiness probe
        }
        let n = u32::from_be_bytes(len) as usize;
        if !(8..=64 * 1024).contains(&n) {
            return;
        }
        let mut payload = vec![0u8; n - 4];
        if conn.read_exact(&mut payload).await.is_err() {
            return;
        }
        let code = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
        if code == CANCEL_REQUEST {
            let mut raw = len.to_vec();
            raw.extend_from_slice(&payload);
            cancels.lock().expect("cancels lock").push(raw);
            return;
        }
        if code >> 16 != 3 {
            return;
        }
        let pid = 1000 + sessions.fetch_add(1, Ordering::SeqCst) + 1;
        let mut key = pid.to_be_bytes().to_vec();
        key.extend_from_slice(&secret_of(pid));
        let mut greeting = backend_msg(b'R', &0u32.to_be_bytes());
        greeting.extend(backend_msg(b'S', b"server_version\x0017.0\x00"));
        greeting.extend(backend_msg(b'K', &key));
        greeting.extend(backend_msg(b'Z', b"I"));
        if conn.write_all(&greeting).await.is_err() {
            return;
        }
        let mut sink = Vec::new();
        let _ = conn.read_to_end(&mut sink).await;
    }

    /// The cancels received so far, once at least `n` arrived.
    async fn wait_cancels(&self, n: usize) -> Vec<Vec<u8>> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let got = self.cancels.lock().expect("cancels lock").clone();
            if got.len() >= n {
                return got;
            }
            assert!(
                Instant::now() < deadline,
                "only {} cancel(s) arrived",
                got.len()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Open a session through icegresd; the connection task runs until the
/// client is dropped.
async fn session(port: u16, user: &str, password: &str) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .user(user)
        .password(password)
        .dbname("icegres")
        .connect_timeout(Duration::from_secs(30))
        .connect(tokio_postgres::NoTls)
        .await
        .expect("a session through icegresd");
    tokio::spawn(conn);
    client
}

/// Send a raw CancelRequest to icegresd and return whatever it answered
/// before closing (PostgreSQL answers nothing).
async fn raw_cancel(port: u16, pid: i32, secret: &[u8]) -> Vec<u8> {
    let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect to icegresd");
    s.write_all(&cancel_packet(pid, secret))
        .await
        .expect("send the cancel request");
    let mut reply = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), s.read_to_end(&mut reply))
        .await
        .expect("icegresd closes a cancel connection")
        .expect("read the cancel connection");
    reply
}

/// With an auth file, a session authenticates (SCRAM) at icegresd and
/// icegresd authenticates to the compute for it; the compute's
/// BackendKeyData arrives after that exchange. A CancelRequest carries no
/// credentials but the key: it must be relayed to the compute without a
/// SCRAM exchange or any reply, and only on the exact key.
#[tokio::test]
async fn a_cancel_reaches_its_session_through_icegresd_with_an_auth_file() {
    let dir = scratch("cancel-auth");
    let auth = dir.join("auth.conf");
    std::fs::write(&auth, "alice:s3cret\n").expect("write the auth file");
    let compute = FakeCompute::start().await;
    let d = Icegresd::start_with(&dir, compute.port, 0, &["--k8s-compute"], Some(&auth));

    let client = session(d.port, "alice", "s3cret").await;
    let pid = 1001;
    assert_eq!(compute.sessions.load(Ordering::SeqCst), 1);

    // Wrong secret, wrong pid: no reply (not even a SCRAM request) and
    // nothing reaches the compute.
    assert_eq!(raw_cancel(d.port, pid, b"nope").await, Vec::<u8>::new());
    assert_eq!(
        raw_cancel(d.port, pid + 1, &secret_of(pid)).await,
        Vec::<u8>::new()
    );
    // The exact key, raw: no reply either, and forwarded verbatim.
    assert_eq!(
        raw_cancel(d.port, pid, &secret_of(pid)).await,
        Vec::<u8>::new()
    );
    assert_eq!(
        compute.wait_cancels(1).await,
        vec![cancel_packet(pid, &secret_of(pid))]
    );
    // libpq-style, from the client's own cancel token.
    client
        .cancel_token()
        .cancel_query(tokio_postgres::NoTls)
        .await
        .expect("the cancel request is accepted");
    assert_eq!(
        compute.wait_cancels(2).await[1],
        cancel_packet(pid, &secret_of(pid)),
        "log:\n{}",
        d.log()
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        compute.cancels.lock().unwrap().len(),
        2,
        "wrong keys were relayed"
    );
    // Cancels never count as failed authentications.
    assert!(
        !d.log().contains("throttling this peer"),
        "log:\n{}",
        d.log()
    );

    // The route ends with the session.
    drop(client);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        raw_cancel(d.port, pid, &secret_of(pid)).await,
        Vec::<u8>::new()
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        compute.cancels.lock().unwrap().len(),
        2,
        "a closed session was routed"
    );
}

/// The main compute's pool counters in icegresd's status file: (warm spares,
/// pooled sessions, direct sessions), once `done` holds for them.
async fn wait_pool(dir: &Path, done: impl Fn((u64, u64, u64)) -> bool) -> (u64, u64, u64) {
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut last = None;
    loop {
        let counts = std::fs::read(dir.join("status.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .and_then(|v| {
                let pool = &v["computes"][0]["pool"];
                Some((
                    pool["warm"].as_u64()?,
                    pool["pooled_sessions"].as_u64()?,
                    pool["direct_sessions"].as_u64()?,
                ))
            });
        if let Some(c) = counts {
            if done(c) {
                return c;
            }
        }
        last = counts.or(last);
        assert!(
            Instant::now() < deadline,
            "the pool never got there; last (warm, pooled, direct): {last:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Without an auth file: a direct session's key is read from the startup
/// replies as they are relayed, and a warm pooled session's from the
/// greeting cached when the pool warmed it.
#[tokio::test]
async fn a_cancel_reaches_direct_and_warm_sessions_without_an_auth_file() {
    let dir = scratch("cancel-pool");
    let compute = FakeCompute::start().await;
    let d = Icegresd::start_with(&dir, compute.port, 1, &["--k8s-compute"], None);

    // The pool starts empty: the first session goes direct, and the pool
    // warms one spare beside it, which the next session gets. Which of the
    // two backend connections the compute opened first is a race, so the
    // pids are not known in advance: each cancel must name one of them, and
    // not the other session's.
    let direct = session(d.port, "postgres", "").await;
    wait_pool(&dir, |(spares, _, direct_n)| spares == 1 && direct_n == 1).await;
    let warm = session(d.port, "postgres", "").await;
    wait_pool(&dir, |(_, pooled_n, direct_n)| {
        pooled_n == 1 && direct_n == 1
    })
    .await;
    let issued = [1001, 1002].map(|pid| cancel_packet(pid, &secret_of(pid)));

    warm.cancel_token()
        .cancel_query(tokio_postgres::NoTls)
        .await
        .expect("the cancel request is accepted");
    let first = compute.wait_cancels(1).await[0].clone();
    assert!(
        issued.contains(&first),
        "the warm session's cancel names a session: {first:?}; log:\n{}",
        d.log()
    );
    direct
        .cancel_token()
        .cancel_query(tokio_postgres::NoTls)
        .await
        .expect("the cancel request is accepted");
    let second = compute.wait_cancels(2).await[1].clone();
    assert!(
        issued.contains(&second) && second != first,
        "the direct session's cancel names the other session: {second:?}; log:\n{}",
        d.log()
    );
}
