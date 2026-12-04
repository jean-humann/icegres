//! Re-execution regressions for Flight SQL's plan reuse: the one-shot
//! GetFlightInfo→DoGet stash and the SQL-keyed plan cache behind it, run
//! against freshness-mode Iceberg tables (in-memory catalog). Every DoGet of
//! the same ticket or statement must return the rows the first one did, and
//! leave no memory reserved once its stream is drained.

use super::*;
use crate::plancache::reexecution_tests::{fixture, q20_shape, q21_shape, topk};
use datafusion::arrow::util::pretty::pretty_format_batches;

/// Execute one DoGet's plan to completion and render its rows.
async fn run(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> String {
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap();
    assert!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>() > 0,
        "the fixture must make the query non-empty"
    );
    pretty_format_batches(&batches).unwrap().to_string()
}

async fn reference(ctx: &SessionContext, sql: &str) -> String {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

/// `sql` as [`FlightSqlServiceImpl::check_sql`] hands it on (no gate is
/// configured in these tests): the text, its PostgreSQL-dialect AST and
/// `ctx`'s state to plan it with.
fn checked(ctx: &SessionContext, sql: &str) -> CheckedSql {
    CheckedSql {
        sql: sql.to_string(),
        stmts: Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap(),
        state: ctx.state(),
    }
}

/// The owner a DoGet presents for `sql` with auth disabled.
fn owner(sql: &str) -> StashOwner {
    StashOwner {
        sql: sql.to_string(),
        principal: None,
    }
}

fn columns(schema: &Schema) -> Vec<(String, arrow::datatypes::DataType)> {
    schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect()
}

/// GetFlightInfo, then the same statement ticket fetched three times: the
/// first DoGet consumes the stash, the later ones (the handle is one-shot)
/// re-plan through the plan cache. Then three raw-SQL tickets, which only
/// ever hit the cache.
async fn assert_doget_repeatable(ns: &str, sql: &str) {
    let ctx = fixture(ns).await;
    let planner = FlightPlanner::from_env();
    let expected = reference(&ctx, sql).await;
    let checked = checked(&ctx, sql);

    let (schema, pinned) = planner.plan_for_schema(&checked).await.unwrap();
    let pinned = pinned.expect("a freshness-mode SELECT is pinned for its DoGet");
    let handle = planner.stash_plan(owner(sql), pinned);
    assert_eq!(planner.plans.len(), 1, "GetFlightInfo caches the plan");

    for fetch in 1..=3 {
        let stashed = planner.take_stashed(&handle, &owner(sql));
        assert_eq!(
            stashed.is_some(),
            fetch == 1,
            "the stash handle is one-shot"
        );
        let plan = planner.ticket_plan(stashed, &checked).await.unwrap();
        assert_eq!(
            columns(&plan.schema()),
            columns(&schema),
            "GetFlightInfo's schema is the one DoGet streams"
        );
        assert_eq!(run(&ctx, plan).await, expected, "ticket DoGet #{fetch}");
    }
    for fetch in 1..=3 {
        let plan = planner.ticket_plan(None, &checked).await.unwrap();
        assert_eq!(run(&ctx, plan).await, expected, "raw-SQL DoGet #{fetch}");
    }
    assert_eq!(planner.plans.len(), 1);
    assert_eq!(
        ctx.runtime_env().memory_pool.reserved(),
        0,
        "every reservation must be released while the cache entry is alive"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn double_doget_of_a_q21_shape_ticket_is_correct() {
    let ns = "flightplan_q21";
    assert_doget_repeatable(ns, &q21_shape(ns)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn double_doget_of_a_q20_shape_ticket_is_correct() {
    let ns = "flightplan_q20";
    assert_doget_repeatable(ns, &q20_shape(ns)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn double_doget_of_a_topk_ticket_is_correct() {
    let ns = "flightplan_topk";
    assert_doget_repeatable(ns, &topk(ns)).await;
}

/// A prepared statement executed twice: the first DoGet consumes the
/// create-time stash, the second re-plans through the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prepared_statement_executed_twice_is_correct() {
    let ns = "flightplan_prepared";
    let ctx = fixture(ns).await;
    let planner = FlightPlanner::from_env();
    let sql = q21_shape(ns);
    let expected = reference(&ctx, &sql).await;
    let checked = checked(&ctx, &sql);
    let (_, mut create_time_plan) = planner.plan_for_schema(&checked).await.unwrap();
    assert!(create_time_plan.is_some());
    for execute in 1..=2 {
        let plan = planner
            .ticket_plan(create_time_plan.take(), &checked)
            .await
            .unwrap();
        assert_eq!(run(&ctx, plan).await, expected, "execute #{execute}");
    }
    assert_eq!(ctx.runtime_env().memory_pool.reserved(), 0);
}

/// One text, two parses: PostgreSQL ends the `--` comment at the bare `\r`
/// (one row), sqlparser's Generic dialect runs it to `\n` (a UNION of two).
const DIALECT_SPLIT: &str = "SELECT 1 AS v --x\r/*\nUNION ALL SELECT 2 AS v\n-- */";

async fn rows(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> usize {
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .sum()
}

/// The planner plans the AST `check_sql` gated, never the text: on a
/// Generic-dialect session, every FlightPlanner entry point still answers
/// the one-row statement the PostgreSQL parse saw.
#[tokio::test]
async fn flight_planner_plans_the_checked_ast_not_the_text() {
    let ctx = SessionContext::new();
    let generic = ctx
        .sql(DIALECT_SPLIT)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        generic.iter().map(|b| b.num_rows()).sum::<usize>(),
        2,
        "a Generic re-parse of the text sees the two-row UNION"
    );
    let planner = FlightPlanner::from_env();
    let checked = checked(&ctx, DIALECT_SPLIT);
    assert_eq!(checked.stmts.len(), 1);

    let plan = planner.physical_plan(&checked, "test").await.unwrap();
    assert_eq!(
        rows(&ctx, plan).await,
        1,
        "physical_plan re-parsed the text"
    );

    let (_, pinned) = planner.plan_for_schema(&checked).await.unwrap();
    let pinned = pinned.expect("a table-less SELECT is pinned");
    let handle = planner.stash_plan(owner(DIALECT_SPLIT), pinned);
    let stashed = planner.take_stashed(&handle, &owner(DIALECT_SPLIT));
    assert!(stashed.is_some());
    let plan = planner.ticket_plan(stashed, &checked).await.unwrap();
    assert_eq!(
        rows(&ctx, plan).await,
        1,
        "plan_for_schema re-parsed the text"
    );

    let plan = planner.ticket_plan(None, &checked).await.unwrap();
    assert_eq!(rows(&ctx, plan).await, 1, "ticket_plan re-parsed the text");
}

/// A stash entry is handed out only to the owner it was stashed for (SQL
/// and principal); any other caller gets `None` and the entry stays.
#[tokio::test]
async fn flight_planner_stash_is_bound_to_its_owner() {
    let ctx = SessionContext::new();
    let planner = FlightPlanner::from_env();
    let sql = "SELECT 'alice-only' AS v";
    let (_, pinned) = planner.plan_for_schema(&checked(&ctx, sql)).await.unwrap();
    let alice = StashOwner {
        sql: sql.to_string(),
        principal: Some("alice".to_string()),
    };
    let bound_to = StashOwner {
        sql: sql.to_string(),
        principal: Some("alice".to_string()),
    };
    let handle = planner.stash_plan(bound_to, pinned.expect("pinned"));
    let present = || planner.stash.lock().unwrap().contains_key(&handle);
    for (who, foreign) in [
        (
            "another principal",
            StashOwner {
                sql: sql.to_string(),
                principal: Some("bob".to_string()),
            },
        ),
        (
            "no principal",
            StashOwner {
                sql: sql.to_string(),
                principal: None,
            },
        ),
        (
            "other SQL",
            StashOwner {
                sql: "SELECT 'bob' AS v".to_string(),
                principal: Some("alice".to_string()),
            },
        ),
    ] {
        assert!(planner.take_stashed(&handle, &foreign).is_none(), "{who}");
        assert!(present(), "{who} must leave the entry in place");
    }
    assert!(planner.take_stashed(&handle, &alice).is_some());
    assert!(!present(), "the owner consumes the entry");
}
