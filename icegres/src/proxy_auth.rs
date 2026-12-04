//! icegresd front authentication: verify a client's SCRAM-SHA-256 exchange
//! against the `ICEGRES_AUTH_FILE` users BEFORE any compute is spawned or
//! woken, then authenticate to the compute on the client's behalf.
//!
//! Without this, the compute was the first thing to check a password — so
//! any client that could reach icegresd could make it fork computes (one per
//! `<db>@<branch>` name) with no credentials at all.
//!
//! # Shape of a session
//!
//! ```text
//! client                 icegresd                         compute
//!   | StartupMessage ->    |                                 |
//!   | <- R10 SASL          |                                 |
//!   | SASLInitialResp ->   |  verify (pgwire ScramServerAuth)|
//!   | <- R11 / SASLResp -> |                                 |
//!   | <- R12 (verified)    |  -- wake / spawn --             |
//!   |                      | StartupMessage, SCRAM client -> |
//!   |                      |  (postgres-protocol ScramSha256)|
//!   | <================= splice from AuthenticationOk on ====>|
//! ```
//!
//! The server half reuses pgwire's `ScramServerAuth`, the same code the
//! computes run, and the client half postgres-protocol's `ScramSha256`; both
//! crates are already in the dependency graph. icegresd must hold the
//! cleartext passwords to act as a SCRAM client (each compute draws its own
//! random salt per boot); the auth file already holds them in cleartext and
//! icegresd already passes it to every compute, so this widens nothing.
//! Unknown users run the same exchange against a per-boot mock verifier
//! (PostgreSQL's behavior), so the reply does not reveal which users exist.

use std::collections::HashMap;
use std::fmt;
use std::io::Read as _;
use std::path::Path;

use anyhow::{bail, Context as _, Result};
use datafusion_postgres::pgwire::api::auth::sasl::scram::{gen_salted_password, ScramServerAuth};
use datafusion_postgres::pgwire::api::auth::Password;
use postgres_protocol::authentication::sasl::{ChannelBinding, ScramSha256, SCRAM_SHA_256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Must match what pgwire's `ScramServerAuth` advertises (its default).
const SCRAM_ITERATIONS: usize = 4096;
const SALT_LEN: usize = 16;
/// SASL messages are a few hundred bytes; anything larger is not SCRAM.
const MAX_AUTH_MESSAGE: usize = 16 * 1024;

#[cfg(test)]
const AUTH_OK: i32 = 0;
const AUTH_SASL: i32 = 10;
const AUTH_SASL_CONTINUE: i32 = 11;
const AUTH_SASL_FINAL: i32 = 12;

struct User {
    password: String,
    salt: Vec<u8>,
    salted_password: Vec<u8>,
}

/// The users icegresd admits, loaded once at boot.
pub struct ProxyAuth {
    users: HashMap<String, User>,
    /// Per-boot secret the mock salt of an unknown user is derived from, so
    /// the same unknown name always sees the same salt (as a real one would).
    mock_key: Vec<u8>,
    /// A verifier no password matches.
    mock_salted_password: Vec<u8>,
}

// Never print passwords, salts or hashes.
impl fmt::Debug for ProxyAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyAuth")
            .field("users", &self.users.len())
            .finish()
    }
}

/// Why a client was not admitted.
#[derive(Debug, PartialEq)]
pub enum Rejection {
    /// Wrong password or unknown user: 28P01, never says which.
    Password,
    /// Not a SCRAM-SHA-256 exchange: 08P01.
    Protocol(String),
}

impl ProxyAuth {
    /// Load the auth file. Errors are fatal at boot, like `icegres serve`.
    pub fn load(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read auth file {}", path.display()))?;
        let pairs = crate::authfile::parse_auth_file(&content)
            .with_context(|| format!("invalid auth file {}", path.display()))?;
        if pairs.is_empty() {
            bail!("auth file {} contains no credentials", path.display());
        }
        Self::from_pairs(pairs)
    }

    pub fn from_pairs(pairs: Vec<(String, String)>) -> Result<Self> {
        let mut users = HashMap::with_capacity(pairs.len());
        for (user, password) in pairs {
            let salt = random_bytes::<SALT_LEN>()?.to_vec();
            let salted_password = gen_salted_password(&password, &salt, SCRAM_ITERATIONS);
            users.insert(
                user,
                User {
                    password,
                    salt,
                    salted_password,
                },
            );
        }
        Ok(ProxyAuth {
            users,
            mock_key: random_bytes::<32>()?.to_vec(),
            mock_salted_password: random_bytes::<32>()?.to_vec(),
        })
    }

    pub fn user_count(&self) -> usize {
        self.users.len()
    }

    /// The cleartext password icegresd presents to the compute for `user`.
    pub fn password(&self, user: &str) -> Option<&str> {
        self.users.get(user).map(|u| u.password.as_str())
    }

    /// The verifier `user` is checked against: the real one, or a mock one
    /// (stable per-name salt, unmatchable hash) for an unknown user.
    fn verifier(&self, user: &str) -> (Password, bool) {
        match self.users.get(user) {
            Some(u) => (
                Password::new(Some(u.salt.clone()), u.salted_password.clone()),
                true,
            ),
            None => {
                // PBKDF2 with one iteration is HMAC-SHA-256(mock_key, name):
                // a keyed, stable per-name salt.
                let mut salt = gen_salted_password(user, &self.mock_key, 1);
                salt.truncate(SALT_LEN);
                (
                    Password::new(Some(salt), self.mock_salted_password.clone()),
                    false,
                )
            }
        }
    }

    /// Run the server side of SCRAM-SHA-256 with a client whose
    /// StartupMessage named `user`. On success the client has received
    /// AuthenticationSASLFinal and waits for AuthenticationOk, which the
    /// compute sends once icegresd has authenticated to it.
    pub async fn authenticate_client<S>(&self, client: &mut S, user: &str) -> Result<(), Rejection>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let protocol = |e: std::io::Error| Rejection::Protocol(e.to_string());

        let mut offer = AUTH_SASL.to_be_bytes().to_vec();
        offer.extend_from_slice(SCRAM_SHA_256.as_bytes());
        offer.extend_from_slice(&[0, 0]);
        write_message(client, b'R', &offer)
            .await
            .map_err(protocol)?;

        let initial = read_password_message(client).await?;
        let (mechanism, rest) = split_cstr(&initial)
            .ok_or_else(|| Rejection::Protocol("malformed SASLInitialResponse".into()))?;
        if mechanism != SCRAM_SHA_256.as_bytes() {
            return Err(Rejection::Protocol(format!(
                "unsupported SASL mechanism {:?} (icegresd offers SCRAM-SHA-256 only)",
                String::from_utf8_lossy(mechanism)
            )));
        }
        if rest.len() < 4 {
            return Err(Rejection::Protocol("malformed SASLInitialResponse".into()));
        }
        let declared = i32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
        let client_first = &rest[4..];
        if usize::try_from(declared).ok() != Some(client_first.len()) {
            return Err(Rejection::Protocol(
                "SASLInitialResponse length mismatch".into(),
            ));
        }

        check_client_first(client_first)?;

        let (expected, known) = self.verifier(user);
        let (server_first, waiting) = ScramServerAuth::new()
            .on_client_first_message(client_first, expected)
            .map_err(|e| Rejection::Protocol(format!("invalid SCRAM client-first: {e}")))?;
        let mut cont = AUTH_SASL_CONTINUE.to_be_bytes().to_vec();
        cont.extend_from_slice(server_first.as_bytes());
        write_message(client, b'R', &cont).await.map_err(protocol)?;

        let client_final = read_password_message(client).await?;
        check_client_final_nonce(&server_first, &client_final)?;
        match waiting.on_client_final_message(&client_final) {
            Ok(server_final) if known => {
                let mut fin = AUTH_SASL_FINAL.to_be_bytes().to_vec();
                fin.extend_from_slice(server_final.as_bytes());
                write_message(client, b'R', &fin).await.map_err(protocol)?;
                Ok(())
            }
            _ => Err(Rejection::Password),
        }
    }
}

/// Authenticate to a compute as the client's user. Call right after
/// forwarding the client's StartupMessage. Returns the bytes the caller must
/// forward to the client before splicing: empty when the SCRAM exchange
/// succeeded (the compute's next message is AuthenticationOk), otherwise the
/// compute's own reply (an ErrorResponse, or AuthenticationOk from a compute
/// that does not ask for a password).
pub async fn authenticate_upstream<S>(compute: &mut S, password: &str) -> Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (raw, body) = read_backend_message(compute).await?;
    if raw[0] != b'R' || auth_code(&body) != Some(AUTH_SASL) {
        return Ok(raw);
    }
    let offered = body[4..]
        .split(|&b| b == 0)
        .any(|m| m == SCRAM_SHA_256.as_bytes());
    if !offered {
        bail!("the compute does not offer SCRAM-SHA-256");
    }

    let mut scram = ScramSha256::new(password.as_bytes(), ChannelBinding::unsupported());
    let mut initial = SCRAM_SHA_256.as_bytes().to_vec();
    initial.push(0);
    let first = scram.message();
    initial.extend_from_slice(&(first.len() as i32).to_be_bytes());
    initial.extend_from_slice(first);
    write_message(compute, b'p', &initial).await?;

    let (raw, body) = read_backend_message(compute).await?;
    if raw[0] != b'R' || auth_code(&body) != Some(AUTH_SASL_CONTINUE) {
        return Ok(raw);
    }
    scram
        .update(&body[4..])
        .context("invalid SCRAM server-first from the compute")?;
    write_message(compute, b'p', scram.message()).await?;

    let (raw, body) = read_backend_message(compute).await?;
    if raw[0] != b'R' || auth_code(&body) != Some(AUTH_SASL_FINAL) {
        return Ok(raw);
    }
    scram
        .finish(&body[4..])
        .context("the compute's SCRAM server signature did not verify")?;
    Ok(Vec::new())
}

/// Is this raw backend message AuthenticationOk?
#[cfg(test)]
fn is_auth_ok(raw: &[u8]) -> bool {
    raw.len() >= 9 && raw[0] == b'R' && auth_code(&raw[5..]) == Some(AUTH_OK)
}

/// RFC 5802 checks pgwire's `ScramServerAuth` leaves out of the
/// client-first-message. icegresd offers SCRAM-SHA-256 without -PLUS, so a
/// client that asks for channel binding (`p=`) is refused rather than bound
/// to nothing, and so is an authorization identity (`a=`), which PostgreSQL
/// does not support either. Neither check depends on the user, so the
/// answer reveals nothing about which users exist.
fn check_client_first(client_first: &[u8]) -> Result<(), Rejection> {
    let malformed = || Rejection::Protocol("malformed SCRAM client-first-message".into());
    let text = std::str::from_utf8(client_first).map_err(|_| malformed())?;
    let mut gs2 = text.splitn(3, ',');
    let cbind = gs2.next().ok_or_else(malformed)?;
    let authzid = gs2.next().ok_or_else(malformed)?;
    if cbind.starts_with("p=") {
        return Err(Rejection::Protocol(
            "the client requires channel binding, but SCRAM-SHA-256-PLUS is not offered".into(),
        ));
    }
    if !authzid.is_empty() {
        return Err(Rejection::Protocol(
            "SCRAM authorization identities are not supported".into(),
        ));
    }
    Ok(())
}

/// The client-final-message must carry the nonce of the server-first one
/// (RFC 5802 §5.1), which pgwire does not check. Its proof binds the
/// server-first, so a mismatch could not pass anyway; refusing it outright
/// keeps the exchange to the protocol.
fn check_client_final_nonce(server_first: &str, client_final: &[u8]) -> Result<(), Rejection> {
    // server-first = [reserved-mext ","] nonce "," salt "," iteration-count
    let sent = server_first.split(',').find_map(|a| a.strip_prefix("r="));
    // client-final = channel-binding "," nonce ["," extensions] "," proof
    let echoed = std::str::from_utf8(client_final)
        .ok()
        .and_then(|s| s.split(',').nth(1))
        .and_then(|a| a.strip_prefix("r="));
    match (sent, echoed) {
        (Some(sent), Some(echoed)) if sent == echoed => Ok(()),
        _ => Err(Rejection::Protocol(
            "SCRAM client-final nonce does not match the server's".into(),
        )),
    }
}

fn auth_code(body: &[u8]) -> Option<i32> {
    body.get(0..4)
        .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
}

fn split_cstr(buf: &[u8]) -> Option<(&[u8], &[u8])> {
    let nul = buf.iter().position(|&b| b == 0)?;
    Some((&buf[..nul], &buf[nul + 1..]))
}

async fn write_message<S: AsyncWrite + Unpin>(
    stream: &mut S,
    tag: u8,
    body: &[u8],
) -> std::io::Result<()> {
    let mut msg = Vec::with_capacity(body.len() + 5);
    msg.push(tag);
    msg.extend_from_slice(&((body.len() as u32 + 4).to_be_bytes()));
    msg.extend_from_slice(body);
    stream.write_all(&msg).await?;
    stream.flush().await
}

/// One length-prefixed message: (type, body).
async fn read_message<S: AsyncRead + Unpin>(stream: &mut S) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 5];
    stream.read_exact(&mut head).await?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if !(4..=MAX_AUTH_MESSAGE + 4).contains(&len) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("implausible message length {len} during authentication"),
        ));
    }
    let mut body = vec![0u8; len - 4];
    stream.read_exact(&mut body).await?;
    Ok((head[0], body))
}

/// A frontend PasswordMessage-family ('p') message body.
async fn read_password_message<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Vec<u8>, Rejection> {
    let (tag, body) = read_message(stream)
        .await
        .map_err(|e| Rejection::Protocol(e.to_string()))?;
    if tag != b'p' {
        return Err(Rejection::Protocol(format!(
            "expected a SASL response, got message type {:?}",
            tag as char
        )));
    }
    Ok(body)
}

/// A backend message as (raw bytes including the header, body).
async fn read_backend_message<S: AsyncRead + Unpin>(stream: &mut S) -> Result<(Vec<u8>, Vec<u8>)> {
    let (tag, body) = read_message(stream)
        .await
        .context("reading the compute's authentication reply")?;
    let mut raw = Vec::with_capacity(body.len() + 5);
    raw.push(tag);
    raw.extend_from_slice(&((body.len() as u32 + 4).to_be_bytes()));
    raw.extend_from_slice(&body);
    Ok((raw, body))
}

fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut buf = [0u8; N];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut buf))
        .context("failed to read /dev/urandom")?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::{TcpListener, TcpStream};

    fn auth() -> ProxyAuth {
        ProxyAuth::from_pairs(vec![("alice".into(), "s3cret".into())]).unwrap()
    }

    /// Read a client's StartupMessage (no SSLRequest: the tests connect
    /// with sslmode=disable) and return its `user`.
    async fn startup_user(s: &mut TcpStream) -> String {
        let mut len = [0u8; 4];
        s.read_exact(&mut len).await.unwrap();
        let mut body = vec![0u8; u32::from_be_bytes(len) as usize - 4];
        s.read_exact(&mut body).await.unwrap();
        let mut it = body[4..].split(|&b| b == 0);
        while let Some(k) = it.next() {
            let v = it.next().unwrap_or(&[]);
            if k == b"user" {
                return String::from_utf8_lossy(v).into_owned();
            }
        }
        String::new()
    }

    async fn ready(s: &mut TcpStream) {
        write_message(s, b'R', &AUTH_OK.to_be_bytes())
            .await
            .unwrap();
        write_message(s, b'Z', b"I").await.unwrap();
    }

    async fn error_28p01(s: &mut TcpStream) {
        write_message(
            s,
            b'E',
            b"SFATAL\0C28P01\0Mpassword authentication failed\0\0",
        )
        .await
        .unwrap();
    }

    /// A stand-in server that answers with `authenticate_client`, then
    /// either completes the startup or sends 28P01.
    async fn serve_once(auth: ProxyAuth) -> (u16, tokio::task::JoinHandle<Result<(), Rejection>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let user = startup_user(&mut s).await;
            let verdict = auth.authenticate_client(&mut s, &user).await;
            match verdict {
                Ok(()) => ready(&mut s).await,
                Err(Rejection::Password) => error_28p01(&mut s).await,
                Err(_) => {}
            }
            verdict
        });
        (port, handle)
    }

    async fn connect(port: u16, user: &str, password: &str) -> Result<(), tokio_postgres::Error> {
        let (client, conn) = tokio_postgres::Config::new()
            .host("127.0.0.1")
            .port(port)
            .user(user)
            .password(password)
            .dbname("icegres")
            .ssl_mode(tokio_postgres::config::SslMode::Disable)
            .connect(tokio_postgres::NoTls)
            .await?;
        drop(client);
        drop(conn);
        Ok(())
    }

    #[tokio::test]
    async fn a_real_postgres_client_authenticates_with_the_right_password_only() {
        let (port, server) = serve_once(auth()).await;
        connect(port, "alice", "s3cret").await.unwrap();
        assert_eq!(server.await.unwrap(), Ok(()));

        let (port, server) = serve_once(auth()).await;
        let err = connect(port, "alice", "wrong").await.unwrap_err();
        assert_eq!(
            err.code(),
            Some(&tokio_postgres::error::SqlState::INVALID_PASSWORD)
        );
        assert_eq!(server.await.unwrap(), Err(Rejection::Password));

        // An unknown user runs the full exchange and gets the same answer.
        let (port, server) = serve_once(auth()).await;
        let err = connect(port, "mallory", "s3cret").await.unwrap_err();
        assert_eq!(
            err.code(),
            Some(&tokio_postgres::error::SqlState::INVALID_PASSWORD)
        );
        assert_eq!(server.await.unwrap(), Err(Rejection::Password));
    }

    /// Send a StartupMessage for `user`, read the SASL offer, and answer it
    /// with `client_first` as the SCRAM-SHA-256 client-first-message.
    async fn raw_client_first(port: u16, user: &str, client_first: &[u8]) -> TcpStream {
        let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut startup = 196_608u32.to_be_bytes().to_vec();
        startup.extend_from_slice(format!("user\0{user}\0database\0icegres\0\0").as_bytes());
        let mut raw = ((startup.len() + 4) as u32).to_be_bytes().to_vec();
        raw.extend_from_slice(&startup);
        s.write_all(&raw).await.unwrap();
        let (_, body) = read_backend_message(&mut s).await.unwrap();
        assert_eq!(auth_code(&body), Some(AUTH_SASL));
        let mut initial = SCRAM_SHA_256.as_bytes().to_vec();
        initial.push(0);
        initial.extend_from_slice(&(client_first.len() as i32).to_be_bytes());
        initial.extend_from_slice(client_first);
        write_message(&mut s, b'p', &initial).await.unwrap();
        s
    }

    #[tokio::test]
    async fn channel_binding_and_an_authorization_identity_are_refused() {
        for (client_first, why) in [
            (
                &b"p=tls-server-end-point,,n=,r=abcdefghijkl"[..],
                "channel binding",
            ),
            (&b"n,a=bob,n=,r=abcdefghijkl"[..], "authorization identit"),
        ] {
            let (port, server) = serve_once(auth()).await;
            let s = raw_client_first(port, "alice", client_first).await;
            // Give the server the message, then hang up: a server that kept
            // going would wait for a client-final and fail on EOF instead.
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            drop(s);
            match server.await.unwrap() {
                Err(Rejection::Protocol(m)) => assert!(m.contains(why), "{why}: {m}"),
                other => panic!("{why}: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn a_client_final_with_another_nonce_is_refused() {
        let (port, server) = serve_once(auth()).await;
        let mut scram = ScramSha256::new(b"s3cret", ChannelBinding::unsupported());
        let mut s = raw_client_first(port, "alice", scram.message()).await;
        let (_, body) = read_backend_message(&mut s).await.unwrap();
        assert_eq!(auth_code(&body), Some(AUTH_SASL_CONTINUE));
        // Extend the server's nonce: still prefixed by the client's, so the
        // client half accepts it and echoes it back in its final message.
        let server_first = std::str::from_utf8(&body[4..]).unwrap();
        let altered = server_first.replacen(",s=", "x,s=", 1);
        scram.update(altered.as_bytes()).unwrap();
        write_message(&mut s, b'p', scram.message()).await.unwrap();
        match server.await.unwrap() {
            Err(Rejection::Protocol(m)) => assert!(m.contains("nonce"), "{m}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn unknown_users_get_a_stable_salt_that_differs_per_name() {
        let a = auth();
        let (m1, known) = a.verifier("mallory");
        assert!(!known);
        let (m2, _) = a.verifier("mallory");
        let (other, _) = a.verifier("trudy");
        assert_eq!(m1.salt(), m2.salt());
        assert_ne!(m1.salt(), other.salt());
        assert_eq!(m1.salt().map(<[u8]>::len), Some(SALT_LEN));
    }

    /// icegresd's client half against a SCRAM server (pgwire's, via the
    /// same verifier a compute runs): the right password reaches
    /// AuthenticationOk with nothing to forward; a wrong one forwards the
    /// compute's ErrorResponse.
    #[tokio::test]
    async fn icegresd_authenticates_to_the_compute_as_the_client() {
        for (password, ok) in [("s3cret", true), ("wrong", false)] {
            let (port, server) = serve_once(auth()).await;
            let mut compute = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let mut startup = Vec::new();
            startup.extend_from_slice(&196_608u32.to_be_bytes());
            startup.extend_from_slice(b"user\0alice\0database\0icegres\0\0");
            let mut raw = ((startup.len() + 4) as u32).to_be_bytes().to_vec();
            raw.extend_from_slice(&startup);
            compute.write_all(&raw).await.unwrap();

            let forward = authenticate_upstream(&mut compute, password).await.unwrap();
            if ok {
                assert!(forward.is_empty());
                let (next, _) = read_backend_message(&mut compute).await.unwrap();
                assert!(is_auth_ok(&next));
                assert_eq!(server.await.unwrap(), Ok(()));
            } else {
                assert_eq!(forward[0], b'E', "expected the compute's error");
                assert!(String::from_utf8_lossy(&forward).contains("28P01"));
                assert_eq!(server.await.unwrap(), Err(Rejection::Password));
            }
        }
    }
}
