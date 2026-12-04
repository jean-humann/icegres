//! icegresd admission, exercised against the real binary: nothing is spawned
//! for a client that fails authentication or names an invalid endpoint, and
//! the connection and compute caps answer 53300 too_many_connections.
//!
//! The `--icegres-bin` is a shell script that records which compute was
//! spawned (a marker file per branch, holding its pid) and then sleeps
//! without binding its port, so a spawn is observable and never becomes
//! ready.

use std::net::TcpListener as StdListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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
        use std::os::unix::fs::PermissionsExt as _;
        let fake = dir.join("fake-icegres.sh");
        std::fs::write(&fake, FAKE_COMPUTE).expect("write the fake compute");
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755))
            .expect("make the fake compute executable");
        let port = free_port();
        let main_port = free_port().to_string();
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
            "0",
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
