//! Per-peer failed-authentication throttle, shared by every listener that
//! checks credentials: the pgwire SCRAM startup and the Flight basic-auth
//! paths of `icegres serve` (ops.rs, flight.rs), and icegresd's front SCRAM
//! exchange (bin/icegresd.rs includes this file with `#[path]`). Keeping one
//! copy keeps one policy: every credential-guessing surface backs off alike.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tracing::warn;

/// Per-peer failed-authentication throttle (production-readiness audit #4):
/// a brute-forcer opening connection after connection to guess passwords is
/// slowed by an escalating delay applied BEFORE each SASL exchange, keyed by
/// source IP. Only consulted when `--auth-file` is set (no auth ⇒ no failures).
/// Failures older than `AUTH_WINDOW` decay. Shared seam: the Flight listener
/// applies the SAME throttle to its basic-auth handshake and per-RPC `Basic`
/// headers (flight.rs), and icegresd to its front SCRAM exchange, so every
/// credential-guessing surface backs off alike.
#[derive(Default)]
pub(crate) struct AuthThrottle {
    peers: Mutex<HashMap<IpAddr, (u32, Instant)>>,
}

/// Failures older than this decay to zero (a legitimate user who once mistyped
/// is not penalized forever).
const AUTH_WINDOW: Duration = Duration::from_secs(60);
/// Per-failure backoff step and its cap.
const AUTH_STEP: Duration = Duration::from_millis(250);
const AUTH_MAX_DELAY: Duration = Duration::from_secs(5);

impl AuthThrottle {
    /// Backoff to apply before this peer's next auth attempt, if any.
    pub(crate) fn penalty(&self, ip: IpAddr) -> Option<Duration> {
        let peers = self.peers.lock().expect("auth throttle lock poisoned");
        let (count, last) = peers.get(&ip)?;
        if *count == 0 || last.elapsed() >= AUTH_WINDOW {
            return None;
        }
        Some(AUTH_STEP.saturating_mul(*count).min(AUTH_MAX_DELAY))
    }

    /// Record a failed auth from `ip` (escalates its backoff).
    pub(crate) fn record_failure(&self, ip: IpAddr) {
        let mut peers = self.peers.lock().expect("auth throttle lock poisoned");
        // Bound memory under a many-IP flood: drop peers whose last failure has
        // decayed out of the window before inserting.
        peers.retain(|_, (_, last)| last.elapsed() < AUTH_WINDOW);
        let entry = peers.entry(ip).or_insert((0, Instant::now()));
        if entry.1.elapsed() >= AUTH_WINDOW {
            entry.0 = 0;
        }
        entry.0 = entry.0.saturating_add(1);
        entry.1 = Instant::now();
        warn!(%ip, failures = entry.0, "failed authentication; throttling this peer");
    }
}
