//! Startup guards of the shipped binaries, exercised as real processes.
//!
//! Authorization without authentication must refuse to start on every
//! listener: the principal would be whatever user name the client asserts.
//! The catalog points at a closed port, so a binary that got past the guard
//! would fail later with a catalog error instead — the assertions pin the
//! guard's own message, not just a non-zero exit.

use std::path::PathBuf;
use std::process::{Command, Output};
use std::time::Duration;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "icegres-startup-guards-{}-{name}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create the scratch directory");
    dir
}

/// Run `icegres <args>` with every auth/authz variable scrubbed from the
/// inherited environment (a developer shell must not flip the outcome),
/// killing it after 30 s so a regression hangs the test, not the suite.
fn run_icegres(args: &[&str], envs: &[(&str, &str)]) -> Output {
    run_bin(env!("CARGO_BIN_EXE_icegres"), args, envs)
}

fn run_bin(bin: &str, args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(bin);
    cmd.args(args)
        .env_remove("ICEGRES_AUTH_FILE")
        .env_remove("ICEGRES_AUTHZ_FILE")
        .env_remove("ICEGRES_INSECURE")
        .env("ICEGRES_CATALOG_URI", "http://127.0.0.1:1/catalog")
        .env("ICEGRES_S3_ENDPOINT", "http://127.0.0.1:1")
        .env("RUST_LOG", "error");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let child = cmd
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn the binary under test");
    let pid = child.id();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(child.wait_with_output());
    });
    match rx.recv_timeout(Duration::from_secs(30)) {
        Ok(out) => out.expect("collect the binary's output"),
        Err(_) => {
            let _ = Command::new("kill").arg("-9").arg(pid.to_string()).status();
            panic!("{bin} {args:?} did not exit within 30 s");
        }
    }
}

fn assert_refused(out: &Output, what: &str) {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "{what}: expected a non-zero exit, got {:?}; stderr:\n{stderr}",
        out.status
    );
    assert!(
        stderr.contains("requires --auth-file / ICEGRES_AUTH_FILE")
            && stderr.contains("refusing to start"),
        "{what}: expected the authz-without-auth refusal; stderr:\n{stderr}"
    );
}

#[test]
fn authz_without_auth_refuses_to_start_on_every_listener() {
    let dir = scratch("authz");
    let policy = dir.join("policy.toml");
    std::fs::write(&policy, "").unwrap();
    let policy = policy.to_str().unwrap();

    // pgwire listener, flag form.
    let out = run_icegres(
        &[
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--authz-file",
            policy,
        ],
        &[],
    );
    assert_refused(&out, "serve --authz-file");

    // pgwire listener, environment form (what Helm and icegresd computes use).
    let out = run_icegres(
        &["serve", "--host", "127.0.0.1", "--port", "0"],
        &[("ICEGRES_AUTHZ_FILE", policy)],
    );
    assert_refused(&out, "serve with ICEGRES_AUTHZ_FILE");

    // pgwire listener plus its Flight tail API.
    let out = run_icegres(
        &[
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--tail-api-port",
            "0",
            "--authz-file",
            policy,
        ],
        &[],
    );
    assert_refused(&out, "serve --tail-api-port --authz-file");

    // The Flight-only listener, also with --insecure (which waives the
    // public-bind guard but must never waive this one).
    let out = run_icegres(
        &[
            "flight-serve",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--authz-file",
            policy,
        ],
        &[],
    );
    assert_refused(&out, "flight-serve --authz-file");
    let out = run_icegres(
        &[
            "flight-serve",
            "--host",
            "0.0.0.0",
            "--port",
            "0",
            "--insecure",
            "--authz-file",
            policy,
        ],
        &[],
    );
    assert_refused(&out, "flight-serve --insecure --authz-file");

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn icegresd_refuses_authz_without_auth_in_the_compute_environment() {
    let dir = scratch("icegresd-authz");
    let policy = dir.join("policy.toml");
    std::fs::write(&policy, "").unwrap();
    let status = dir.join("status.json");
    let out = run_bin(
        env!("CARGO_BIN_EXE_icegresd"),
        &[
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--status-file",
            status.to_str().unwrap(),
        ],
        &[("ICEGRES_AUTHZ_FILE", policy.to_str().unwrap())],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "icegresd started: {stderr}");
    assert!(
        stderr.contains("ICEGRES_AUTHZ_FILE requires ICEGRES_AUTH_FILE"),
        "unexpected stderr:\n{stderr}"
    );
    std::fs::remove_dir_all(&dir).ok();
}
