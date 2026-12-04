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
/// configured in these tests): the text plus its PostgreSQL-dialect AST.
fn checked(sql: &str) -> CheckedSql {
    CheckedSql {
        sql: sql.to_string(),
        stmts: Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap(),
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
    let checked = checked(sql);

    let (schema, pinned) = planner.plan_for_schema(&ctx, &checked).await.unwrap();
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
        let plan = planner.ticket_plan(&ctx, stashed, &checked).await.unwrap();
        assert_eq!(
            columns(&plan.schema()),
            columns(&schema),
            "GetFlightInfo's schema is the one DoGet streams"
        );
        assert_eq!(run(&ctx, plan).await, expected, "ticket DoGet #{fetch}");
    }
    for fetch in 1..=3 {
        let plan = planner.ticket_plan(&ctx, None, &checked).await.unwrap();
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
    let checked = checked(&sql);
    let (_, mut create_time_plan) = planner.plan_for_schema(&ctx, &checked).await.unwrap();
    assert!(create_time_plan.is_some());
    for execute in 1..=2 {
        let plan = planner
            .ticket_plan(&ctx, create_time_plan.take(), &checked)
            .await
            .unwrap();
        assert_eq!(run(&ctx, plan).await, expected, "execute #{execute}");
    }
    assert_eq!(ctx.runtime_env().memory_pool.reserved(), 0);
}
