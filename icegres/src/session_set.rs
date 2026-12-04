//! Session `SET` allowlist for the shared engine session.
//!
//! Every pgwire connection is served by one `DfSessionService` over one
//! process-wide `SessionContext`. Upstream's `SetShowHook` keeps a few
//! Postgres settings per connection (in the client's metadata) and hands
//! every other `SET` to DataFusion, which applies it to that shared
//! context. One client's `SET datafusion.execution.batch_size = 1` (or
//! `SET timezone`, which DataFusion maps to `datafusion.execution.time_zone`)
//! therefore changed the session of every other client, and of the plan
//! cache's keys.
//!
//! Until each connection gets its own session state, [`SessionSetGuard`]
//! admits only the `SET` forms that cannot reach the shared context:
//!
//! * settings the upstream hook stores per connection (`application_name`,
//!   `DateStyle`, `IntervalStyle`, `bytea_output`, `extra_float_digits`,
//!   `statement_timeout`, `search_path`);
//! * `TimeZone`, which this hook itself stores per connection (both
//!   `SET TIME ZONE …` and `SET timezone = …`) so it never reaches
//!   DataFusion;
//! * the settings drivers send at connect or on pool checkout that have no
//!   engine meaning here, accepted as no-ops. Where a value would ask for a
//!   behaviour icegres does not have (`client_encoding` other than UTF8,
//!   `standard_conforming_strings = off`, a read-only session default), the
//!   statement is refused rather than silently ignored.
//!
//! Anything else — every `datafusion.*` key included — is refused with
//! SQLSTATE `0A000`. Engine options are tuned at start with
//! `ICEGRES_DF_OPTS`. The Flight SQL listener has no per-connection state at
//! all, so [`refuses_flight_statement`] refuses every `SET`/`RESET` there.

use async_trait::async_trait;
use datafusion::common::ParamValues;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    Expr, ObjectName, ObjectNamePart, Set, Statement, TransactionAccessMode, TransactionMode,
};
use datafusion_postgres::pgwire::api::results::{Response, Tag};
use datafusion_postgres::pgwire::api::ClientInfo;
use datafusion_postgres::pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use datafusion_postgres::QueryHook;

/// Metadata key the upstream `SetShowHook` reads for `SHOW TIME ZONE` and
/// the result encoders read for `timestamptz` (datafusion-postgres
/// `client::METADATA_TIMEZONE`, which is crate-private).
const METADATA_TIMEZONE: &str = "timezone";

/// Settings the upstream `SetShowHook` keeps in the client's own metadata.
const PER_CONNECTION: &[&str] = &[
    "application_name",
    "bytea_output",
    "datestyle",
    "extra_float_digits",
    "intervalstyle",
    "search_path",
    "statement_timeout",
];

/// Settings drivers and BI tools send that have no engine meaning here; any
/// value is accepted and has no effect.
const NO_OP_ANY_VALUE: &[&str] = &[
    "client_min_messages",
    "default_transaction_isolation",
    "geqo",
    "idle_in_transaction_session_timeout",
    "idle_session_timeout",
    "jit",
    "lc_messages",
    "lc_monetary",
    "lc_numeric",
    "lc_time",
    "lock_timeout",
    "ssl_renegotiation_limit",
    "synchronous_commit",
    "transaction_isolation",
];

/// Why a `SET` was refused: the SQLSTATE and the client-facing message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
}

impl Refusal {
    fn unsupported(message: String) -> Self {
        Self {
            code: "0A000",
            message,
        }
    }
}

/// What the guard does with one `SET` statement.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// Harmless: let the upstream `SetShowHook` answer it.
    Pass,
    /// Store this time zone for this connection only (`None` = default).
    TimeZone(Option<String>),
    Refuse(Refusal),
}

fn name_parts(name: &ObjectName) -> Option<String> {
    let parts: Option<Vec<String>> = name
        .0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(ident) => Some(ident.value.to_ascii_lowercase()),
            _ => None,
        })
        .collect();
    parts.map(|p| p.join("."))
}

/// The value as a lowercase string with quotes removed (`'UTF8'`, `UTF8`
/// and `"UTF8"` all give `utf8`).
fn plain_value(expr: &Expr) -> String {
    let text = expr.to_string();
    text.trim_matches(|c| c == '\'' || c == '"')
        .to_ascii_lowercase()
}

fn refuse_name(name: &str) -> Verdict {
    Verdict::Refuse(Refusal::unsupported(format!(
        "SET {name} is not supported: icegres serves every connection from one shared \
         engine session, so this setting would change it for all clients. Engine options \
         are set at server start (ICEGRES_DF_OPTS); per-connection SET accepts only \
         client settings such as application_name, DateStyle, TimeZone, \
         extra_float_digits and statement_timeout"
    )))
}

fn refuse_value(name: &str, value: &str, supported: &str) -> Verdict {
    Verdict::Refuse(Refusal::unsupported(format!(
        "SET {name} = {value} is not supported: icegres only supports {supported}"
    )))
}

fn is_default(value: &str) -> bool {
    matches!(value, "default" | "local")
}

/// Classify one `name = values` assignment.
fn assignment(name: &str, values: &[Expr]) -> Verdict {
    let value = values.first().map(plain_value).unwrap_or_default();
    match name {
        "timezone" | "time.zone" => {
            if values.len() != 1 {
                return refuse_value(name, &value, "a single time zone value");
            }
            timezone(&value, values)
        }
        "client_encoding" | "names" => {
            if is_default(&value) || matches!(value.as_str(), "utf8" | "utf-8" | "unicode") {
                Verdict::Pass
            } else {
                refuse_value(name, &value, "the UTF8 client encoding")
            }
        }
        "standard_conforming_strings" => {
            if is_default(&value) || matches!(value.as_str(), "on" | "true" | "1") {
                Verdict::Pass
            } else {
                refuse_value(name, &value, "standard_conforming_strings = on")
            }
        }
        "default_transaction_read_only" | "transaction_read_only" => {
            if is_default(&value) || matches!(value.as_str(), "off" | "false" | "0") {
                Verdict::Pass
            } else {
                refuse_value(
                    name,
                    &value,
                    "read-write sessions (use a --read-only listener for read-only access)",
                )
            }
        }
        n if PER_CONNECTION.contains(&n) || NO_OP_ANY_VALUE.contains(&n) => Verdict::Pass,
        n => refuse_name(n),
    }
}

fn timezone(value: &str, values: &[Expr]) -> Verdict {
    if is_default(value) {
        return Verdict::TimeZone(None);
    }
    // Keep the client's spelling (`Europe/Paris`), only unquoted.
    let raw = values[0].to_string();
    let raw = raw.trim_matches(|c| c == '\'' || c == '"').to_string();
    if raw
        .parse::<datafusion::arrow::array::timezone::Tz>()
        .is_err()
    {
        return Verdict::Refuse(Refusal {
            code: "22023",
            message: format!("invalid value for parameter \"TimeZone\": \"{raw}\""),
        });
    }
    Verdict::TimeZone(Some(raw))
}

fn classify(set: &Set) -> Verdict {
    match set {
        Set::SingleAssignment {
            scope,
            hivevar,
            variable,
            values,
        } => {
            let Some(name) = name_parts(variable) else {
                return refuse_name(&variable.to_string());
            };
            // `SET GLOBAL …` (MySQL) and Hive variables are not Postgres
            // session settings; `SET SESSION`/`SET LOCAL` are.
            if *hivevar
                || matches!(
                    scope,
                    Some(datafusion::sql::sqlparser::ast::ContextModifier::Global)
                )
            {
                return refuse_name(&variable.to_string());
            }
            assignment(&name, values)
        }
        Set::MultipleAssignments { assignments } => {
            for a in assignments {
                let Some(name) = name_parts(&a.name) else {
                    return refuse_name(&a.name.to_string());
                };
                match assignment(&name, std::slice::from_ref(&a.value)) {
                    Verdict::Pass => {}
                    // A time zone inside a list would need applying
                    // together with the rest: keep it to its own SET.
                    Verdict::TimeZone(_) => return refuse_name(&name),
                    refused => return refused,
                }
            }
            Verdict::Pass
        }
        Set::ParenthesizedAssignments { variables, values } => {
            for (i, variable) in variables.iter().enumerate() {
                let Some(name) = name_parts(variable) else {
                    return refuse_name(&variable.to_string());
                };
                let value = values.get(i).cloned().into_iter().collect::<Vec<_>>();
                match assignment(&name, &value) {
                    Verdict::Pass => {}
                    Verdict::TimeZone(_) => return refuse_name(&name),
                    refused => return refused,
                }
            }
            Verdict::Pass
        }
        Set::SetTimeZone { value, .. } => {
            let v = plain_value(value);
            timezone(&v, std::slice::from_ref(value))
        }
        Set::SetNames { charset_name, .. } => {
            assignment("names", &[Expr::Identifier(charset_name.clone())])
        }
        Set::SetNamesDefault {} => Verdict::Pass,
        // `SET [SESSION CHARACTERISTICS AS] TRANSACTION …`: isolation
        // levels are accepted as before (icegres has one isolation level);
        // a read-only default is refused rather than silently ignored.
        Set::SetTransaction { modes, .. } => {
            if modes.iter().any(|m| {
                matches!(
                    m,
                    TransactionMode::AccessMode(TransactionAccessMode::ReadOnly)
                )
            }) {
                refuse_value(
                    "TRANSACTION",
                    "READ ONLY",
                    "read-write sessions (use a --read-only listener for read-only access)",
                )
            } else {
                Verdict::Pass
            }
        }
        Set::SetRole { .. } => refuse_name("ROLE"),
        Set::SetSessionParam(_) => refuse_name(&set.to_string()),
    }
}

/// Whether a `SET` statement is refused on pgwire, and why. `None` for every
/// other statement and for admitted `SET`s.
pub fn refusal(stmt: &Statement) -> Option<Refusal> {
    let Statement::Set(set) = stmt else {
        return None;
    };
    match classify(set) {
        Verdict::Refuse(r) => Some(r),
        Verdict::Pass | Verdict::TimeZone(_) => None,
    }
}

/// The Flight SQL listener keeps no per-connection settings, and DataFusion
/// applies `SET`/`RESET` to the process-wide context there: refuse both.
pub fn refuses_flight_statement(plan: &LogicalPlan) -> Option<String> {
    use datafusion::logical_expr::Statement as PlanStatement;
    match plan {
        LogicalPlan::Statement(PlanStatement::SetVariable(s)) => Some(format!(
            "0A000: SET {} is not supported over Flight SQL: every Flight request shares one \
             engine session; engine options are set at server start (ICEGRES_DF_OPTS)",
            s.variable
        )),
        LogicalPlan::Statement(PlanStatement::ResetVariable(s)) => Some(format!(
            "0A000: RESET {} is not supported over Flight SQL: every Flight request shares \
             one engine session",
            s.variable
        )),
        _ => None,
    }
}

fn pg_error(refusal: Refusal) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".into(),
        refusal.code.into(),
        refusal.message,
    )))
}

/// Query hook enforcing the allowlist; registered before every hook that
/// can execute a statement.
#[derive(Debug, Default)]
pub struct SessionSetGuard;

impl SessionSetGuard {
    fn answer(
        stmt: &Statement,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        let Statement::Set(set) = stmt else {
            return None;
        };
        match classify(set) {
            Verdict::Pass => None,
            Verdict::Refuse(r) => Some(Err(pg_error(r))),
            Verdict::TimeZone(tz) => {
                let metadata = client.metadata_mut();
                match tz {
                    Some(tz) => {
                        metadata.insert(METADATA_TIMEZONE.to_string(), tz);
                    }
                    None => {
                        metadata.remove(METADATA_TIMEZONE);
                    }
                }
                Some(Ok(Response::Execution(Tag::new("SET"))))
            }
        }
    }
}

#[async_trait]
impl QueryHook for SessionSetGuard {
    async fn handle_simple_query(
        &self,
        statement: &Statement,
        _ctx: &SessionContext,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        Self::answer(statement, client)
    }

    async fn handle_extended_parse_query(
        &self,
        statement: &Statement,
        _ctx: &SessionContext,
        _client: &(dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<LogicalPlan>> {
        // Refuse at Parse so a driver sees the error on prepare; admitted
        // SETs fall through to `SetShowHook`, which plans them as an empty
        // relation and lands back in `handle_extended_query` below.
        refusal(statement).map(|r| Err(pg_error(r)))
    }

    async fn handle_extended_query(
        &self,
        statement: &Statement,
        _plan: &LogicalPlan,
        _params: &ParamValues,
        _ctx: &SessionContext,
        client: &mut (dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<Response>> {
        Self::answer(statement, client)
    }
}
