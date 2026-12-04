//! The `user:password` auth file format shared by `icegres serve` (the
//! SCRAM verifier in pgauth.rs) and `icegresd` (which authenticates clients
//! before it wakes a compute — src/proxy_auth.rs). Plain std + anyhow so
//! icegresd can include it without the query stack. Format: see pgauth.rs.

use anyhow::{bail, Result};

/// Parse `user:password` lines; `#` comments and blank lines are skipped.
pub fn parse_auth_file(content: &str) -> Result<Vec<(String, String)>> {
    let mut out: Vec<(String, String)> = Vec::new();
    for (idx, raw) in content.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((user, password)) = line.split_once(':') else {
            bail!("line {}: expected 'user:password'", idx + 1);
        };
        if user.is_empty() {
            bail!("line {}: empty username", idx + 1);
        }
        if password.is_empty() {
            bail!("line {}: empty password for user '{user}'", idx + 1);
        }
        if out.iter().any(|(u, _)| u == user) {
            bail!("line {}: duplicate user '{user}'", idx + 1);
        }
        out.push((user.to_string(), password.to_string()));
    }
    Ok(out)
}
