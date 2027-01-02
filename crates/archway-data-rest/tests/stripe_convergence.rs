//! Stripe revisits unsettled financial objects from the last committed snapshot.
//! The wire request and the receipt must agree on the inclusive sweep floor.

use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
};

use archway_data_rest::{
    AuthSpec, ErdBlueprint, ExecutionOptions, RestError, RestSourceExecutor, erd_blueprint,
    generate_erd_pack_from_blueprint,
};
use axum::{Json, Router, extract::Query, routing::get};
use duckdb::Connection;
use serde_json::{Value, json};

type Params = BTreeMap<String, String>;
type Log = Arc<Mutex<Vec<Option<String>>>>;

const DAY: i64 = 86_400;
/// 2026-01-01T00:00:00Z, the newest transaction and so the stored cursor.
const NEWEST: i64 = 1_767_225_600;
const DAY_120: i64 = NEWEST - 120 * DAY;
const PAYOUT_CREATED: i64 = NEWEST - 10 * DAY;
const DISPUTE_CREATED: i64 = NEWEST - 100 * DAY;
/// Older than every pending object, so a terminal object counted by mistake would also
/// move `oldest_created_at`.
const TERMINAL_CREATED: i64 = NEWEST - 900 * DAY;

fn list(data: Vec<Value>) -> Json<Value> {
    Json(json!({"object":"list","has_more":false,"data":data}))
}

fn transaction(id: &str, created: i64, status: &str) -> Value {
    json!({"id":id,"source":"ch_1","type":"charge","status":status,"currency":"usd",
           "amount":900,"fee":30,"net":870,"reporting_category":"charge","description":null,
           "created":created,"available_on":created + 7 * DAY,
           "fee_details":[{"amount":30,"currency":"usd","type":"stripe_fee",
                           "description":"Processing","application":null}]})
}

/// One Stripe account. `settled` moves every object to its terminal status. Balance
/// transactions honour `created[gte]` (logged per request); payouts and disputes list in full.
async fn stripe(settled: bool, log: Log) -> String {
    let (late, payout, dispute) = if settled {
        ("available", "paid", "won")
    } else {
        ("pending", "in_transit", "needs_response")
    };
    let transactions = vec![
        transaction("txn_new", NEWEST, "available"),
        transaction("txn_day120", DAY_120, late),
    ];
    let router = Router::new()
        .route(
            "/v1/balance_transactions",
            get(move |Query(query): Query<Params>| async move {
                let gte = query.get("created[gte]").cloned();
                log.lock().unwrap().push(gte.clone());
                let floor = gte.map_or(i64::MIN, |value| value.parse().unwrap());
                list(
                    transactions
                        .into_iter()
                        .filter(|t| t["created"].as_i64().unwrap() >= floor)
                        .collect(),
                )
            }),
        )
        .route(
            "/v1/payouts",
            get(move || async move {
                list(vec![
                    json!({"id":"po_1","balance_transaction":"txn_po_1","amount":870,
                           "currency":"usd","status":payout,"type":"bank_account",
                           "method":"standard","automatic":true,
                           "arrival_date":PAYOUT_CREATED + 2 * DAY,"created":PAYOUT_CREATED}),
                    json!({"id":"po_canceled","amount":5,"currency":"usd","status":"canceled",
                           "created":PAYOUT_CREATED - DAY}),
                    json!({"id":"po_failed","amount":7,"currency":"usd","status":"failed",
                           "created":TERMINAL_CREATED}),
                ])
            }),
        )
        .route(
            "/v1/disputes",
            get(move || async move {
                list(vec![
                    json!({"id":"dp_1","charge":"ch_1","amount":900,"currency":"usd",
                           "status":dispute,"reason":"fraudulent","is_charge_refundable":false,
                           "created":DISPUTE_CREATED}),
                    json!({"id":"dp_lost","charge":"ch_2","amount":100,"currency":"usd",
                           "status":"lost","created":DISPUTE_CREATED - DAY}),
                    json!({"id":"dp_won","charge":"ch_3","amount":100,"currency":"usd",
                           "status":"won","created":TERMINAL_CREATED}),
                    json!({"id":"dp_warning_closed","charge":"ch_4","amount":100,
                           "currency":"usd","status":"warning_closed",
                           "created":TERMINAL_CREATED - DAY}),
                ])
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    base
}

async fn sync(
    blueprint: &ErdBlueprint,
    settled: bool,
    path: &Path,
    preview: bool,
) -> (Option<String>, Value) {
    let log = Log::default();
    let mut spec = generate_erd_pack_from_blueprint(blueprint).unwrap().spec;
    spec.streams.retain(|s| {
        matches!(
            s.name.as_str(),
            "balance_transactions" | "payouts" | "disputes"
        )
    });
    spec.auth = AuthSpec::None;
    spec.base_url = stripe(settled, log.clone()).await;
    let options = ExecutionOptions {
        preview,
        allow_loopback_http: true,
        max_retries: 0,
        ..Default::default()
    };
    let receipt = RestSourceExecutor::sync(&spec, &BTreeMap::new(), path, "raw", options)
        .await
        .unwrap();
    let requests = log.lock().unwrap().clone();
    assert_eq!(requests.len(), 1, "one balance transaction page per sync");
    (
        requests.into_iter().next().unwrap(),
        serde_json::to_value(receipt).unwrap()["stripe_sweep_freshness"].clone(),
    )
}

/// `(object_type, unresolved_count, oldest_created_at as epoch seconds)`.
fn unresolved(path: &Path) -> Vec<(String, i64, Option<i64>)> {
    let sql = ErdBlueprint::stripe_unresolved_financial_objects_sql("raw");
    let db = Connection::open(path).unwrap();
    let mut stmt = db
        .prepare(&format!(
            "SELECT object_type, unresolved_count, epoch_us(oldest_created_at) // 1000000
             FROM ({sql}) ORDER BY object_type"
        ))
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn report(
    balance: (i64, Option<i64>),
    dispute: (i64, Option<i64>),
    payout: (i64, Option<i64>),
) -> Vec<(String, i64, Option<i64>)> {
    [
        ("balance_transactions", balance),
        ("disputes", dispute),
        ("payouts", payout),
    ]
    .into_iter()
    .map(|(name, (count, oldest))| (name.to_owned(), count, oldest))
    .collect()
}

fn stored(path: &Path, sql: &str) -> (i64, i64, String) {
    Connection::open(path)
        .unwrap()
        .query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
}

#[tokio::test]
async fn default_sync_automatically_revisits_a_day_120_settlement() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("stripe.duckdb");
    let default = erd_blueprint("stripe").unwrap();

    // The first sync reads every object: each type has one object still in flight. The
    // failed payout and the closed disputes are older and terminal, so they are neither
    // counted nor the oldest pending object.
    let (first, freshness) = sync(&default, false, &path, false).await;
    assert_eq!(first, None);
    assert_eq!(freshness["unresolved_count"], 0);
    assert_eq!(freshness["auto_resweep_triggered"], false);
    assert!(freshness["effective_sweep_floor_utc"].is_null());
    assert_eq!(
        unresolved(&path),
        report(
            (1, Some(DAY_120)),
            (1, Some(DISPUTE_CREATED)),
            (1, Some(PAYOUT_CREATED))
        )
    );

    // A normal incremental request widens to include the oldest pending transaction.
    let (floor, freshness) = sync(&default, true, &path, false).await;
    assert_eq!(floor, Some(DAY_120.to_string()));
    assert_eq!(
        freshness,
        json!({
            "unresolved_count": 3,
            "unresolved_disputes": 1,
            "oldest_unresolved_dispute_created_at_utc": utc(DISPUTE_CREATED),
            "unresolved_payouts": 1,
            "oldest_unresolved_payout_created_at_utc": utc(PAYOUT_CREATED),
            "oldest_unresolved_created_at_utc": utc(DAY_120),
            "effective_sweep_floor_utc": utc(DAY_120),
            "auto_resweep_triggered": true,
            "last_successful_sweep_floor_utc": utc(DAY_120)
        })
    );
    let transactions = "SELECT count(*), count(DISTINCT id),
        (SELECT status FROM raw.balance_transactions WHERE id = 'txn_day120')
        FROM raw.balance_transactions";
    assert_eq!(stored(&path, transactions), (2, 2, "available".into()));
    let fees = "SELECT count(*), count(DISTINCT _archway_pk), max(balance_transaction_id)
        FROM raw.balance_transaction_fees";
    assert_eq!(stored(&path, fees), (2, 2, "txn_new".into()));
    assert_eq!(unresolved(&path), report((0, None), (0, None), (0, None)));
    let terminal = "SELECT (SELECT count(*) FROM raw.payouts WHERE status = 'failed'),
        (SELECT count(*) FROM raw.disputes WHERE status IN ('won', 'lost', 'warning_closed')),
        'stored'";
    assert_eq!(stored(&path, terminal), (1, 4, "stored".into()));

    let (floor, freshness) = sync(&default, true, &path, false).await;
    assert_eq!(floor, Some((NEWEST - 90 * DAY).to_string()));
    assert_eq!(freshness["unresolved_count"], 0);
    assert_eq!(freshness["auto_resweep_triggered"], false);
    assert_eq!(
        freshness["last_successful_sweep_floor_utc"],
        utc(NEWEST - 90 * DAY)
    );
}

fn utc(epoch: i64) -> String {
    chrono::DateTime::from_timestamp(epoch, 0)
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

#[tokio::test]
async fn a_configured_wider_window_is_preserved_with_only_the_balance_stream() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("raw.duckdb");
    let mut pack = ErdBlueprint::stripe_with_balance_lookback_days(180).unwrap();
    pack.streams
        .retain(|stream| stream.spec.name == "balance_transactions");
    sync(&pack, false, &path, false).await;
    let (floor, freshness) = sync(&pack, true, &path, false).await;
    assert_eq!(floor, Some((NEWEST - 180 * DAY).to_string()));
    assert_eq!(freshness["unresolved_count"], 1);
    assert_eq!(freshness["auto_resweep_triggered"], false);
    assert_eq!(
        freshness["effective_sweep_floor_utc"],
        utc(NEWEST - 180 * DAY)
    );
}

#[tokio::test]
async fn ancient_dispute_and_payout_are_reported_without_widening_the_sweep() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("stripe.duckdb");
    let default = erd_blueprint("stripe").unwrap();
    sync(&default, false, &path, false).await;
    sync(&default, true, &path, false).await;
    let ancient = NEWEST - 4000 * DAY;
    {
        let db = Connection::open(&path).unwrap();
        db.execute(
            "UPDATE raw.disputes SET status = 'needs_response', created_at = to_timestamp(?) WHERE id = 'dp_1'",
            [ancient],
        )
        .unwrap();
        db.execute(
            "UPDATE raw.payouts SET status = 'in_transit', created_at = to_timestamp(?) WHERE id = 'po_1'",
            [ancient + DAY],
        )
        .unwrap();
    }
    let (floor, freshness) = sync(&default, true, &path, true).await;
    assert_eq!(floor, Some((NEWEST - 90 * DAY).to_string()));
    assert_eq!(freshness["auto_resweep_triggered"], false);
    assert_eq!(freshness["unresolved_count"], 2);
    assert_eq!(freshness["unresolved_disputes"], 1);
    assert_eq!(
        freshness["oldest_unresolved_dispute_created_at_utc"],
        utc(ancient)
    );
    assert_eq!(freshness["unresolved_payouts"], 1);
    assert_eq!(
        freshness["oldest_unresolved_payout_created_at_utc"],
        utc(ancient + DAY)
    );
    assert_eq!(freshness["oldest_unresolved_created_at_utc"], utc(ancient));
    assert_eq!(
        freshness["effective_sweep_floor_utc"],
        utc(NEWEST - 90 * DAY)
    );
    assert_eq!(freshness["last_successful_sweep_floor_utc"], utc(DAY_120));
}

#[tokio::test]
async fn only_pending_balance_transactions_widen_the_sweep_up_to_the_cap() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("stripe.duckdb");
    let default = erd_blueprint("stripe").unwrap();
    sync(&default, true, &path, false).await;
    for (status, days) in [(None, 90), (Some("pending"), 3650)] {
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE raw.balance_transactions SET status = ?, created_at = to_timestamp(?) WHERE id = 'txn_day120'",
                duckdb::params![status, NEWEST - 4000 * DAY],
            )
            .unwrap();
        let (floor, freshness) = sync(&default, true, &path, false).await;
        assert_eq!(floor, Some((NEWEST - days * DAY).to_string()));
        assert_eq!(freshness["auto_resweep_triggered"], status.is_some());
        assert_eq!(freshness["unresolved_count"], 1);
        assert_eq!(
            freshness["effective_sweep_floor_utc"],
            utc(NEWEST - days * DAY)
        );
    }
}

#[test]
fn only_statuses_that_can_still_settle_are_pending() {
    const OLD: &str = "2020-01-01 00:00:00+00";
    const RECENT: &str = "2025-06-01 00:00:00+00";
    // `(table, status, pending)`. Terminal rows are older than pending ones.
    let statuses: [(&str, Option<&str>, bool); 18] = [
        ("balance_transactions", Some("available"), false),
        ("balance_transactions", Some("pending"), true),
        ("balance_transactions", None, true),
        ("payouts", Some("paid"), false),
        ("payouts", Some("canceled"), false),
        ("payouts", Some("failed"), false),
        ("payouts", Some("pending"), true),
        ("payouts", Some("in_transit"), true),
        ("payouts", None, true),
        ("disputes", Some("won"), false),
        ("disputes", Some("lost"), false),
        ("disputes", Some("warning_closed"), false),
        ("disputes", Some("needs_response"), true),
        ("disputes", Some("under_review"), true),
        ("disputes", Some("warning_needs_response"), true),
        ("disputes", Some("warning_under_review"), true),
        ("disputes", Some("prevented"), true),
        ("disputes", None, true),
    ];
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE SCHEMA raw;
         CREATE TABLE raw.balance_transactions (status VARCHAR, created_at TIMESTAMPTZ);
         CREATE TABLE raw.payouts (status VARCHAR, created_at TIMESTAMPTZ);
         CREATE TABLE raw.disputes (status VARCHAR, created_at TIMESTAMPTZ);",
    )
    .unwrap();
    let sql = ErdBlueprint::stripe_unresolved_financial_objects_sql("raw");
    // 2025-06-01T00:00:00Z, the `RECENT` instant.
    const RECENT_EPOCH: i64 = 1_748_736_000;
    let pending_in = |table: &str| -> (i64, Option<i64>) {
        db.query_row(
            &format!(
                "SELECT unresolved_count, epoch_us(oldest_created_at) // 1000000
                 FROM ({sql}) WHERE object_type = '{table}'"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    // Each status on its own, so one wrong status cannot hide behind another.
    for (table, status, pending) in statuses {
        let created = if pending { RECENT } else { OLD };
        db.execute(
            &format!("INSERT INTO raw.{table} VALUES (?, CAST(? AS TIMESTAMPTZ))"),
            duckdb::params![status, created],
        )
        .unwrap();
        let expected = if pending {
            (1, Some(RECENT_EPOCH))
        } else {
            (0, None)
        };
        assert_eq!(pending_in(table), expected, "{table} {status:?}");
        db.execute(&format!("DELETE FROM raw.{table}"), []).unwrap();
    }
    // All together: a historical terminal failure never anchors the oldest pending date.
    for (table, status, pending) in statuses {
        let created = if pending { RECENT } else { OLD };
        db.execute(
            &format!("INSERT INTO raw.{table} VALUES (?, CAST(? AS TIMESTAMPTZ))"),
            duckdb::params![status, created],
        )
        .unwrap();
    }
    for (table, count) in [("balance_transactions", 2), ("payouts", 3), ("disputes", 6)] {
        assert_eq!(pending_in(table), (count, Some(RECENT_EPOCH)), "{table}");
    }
}

#[test]
fn the_lookback_is_validated_and_ninety_days_is_the_published_pack() {
    for days in [0, 3651, u64::MAX] {
        assert!(matches!(
            ErdBlueprint::stripe_with_balance_lookback_days(days),
            Err(RestError::Invalid(_))
        ));
    }
    let published = serde_json::to_value(erd_blueprint("stripe").unwrap()).unwrap();
    let ninety = ErdBlueprint::stripe_with_balance_lookback_days(90).unwrap();
    assert_eq!(serde_json::to_value(ninety).unwrap(), published);
    for days in [1, 180, 3650] {
        let blueprint = ErdBlueprint::stripe_with_balance_lookback_days(days).unwrap();
        let pack = generate_erd_pack_from_blueprint(&blueprint).unwrap();
        let stream = pack
            .spec
            .streams
            .iter()
            .find(|s| s.name == "balance_transactions")
            .unwrap();
        assert_eq!(
            stream.incremental.as_ref().unwrap().lookback_seconds,
            days * 86_400
        );
        let contract = pack
            .erd_audit
            .entities
            .iter()
            .find(|e| e.table_name == "balance_transactions")
            .unwrap();
        assert!(
            contract
                .delete_semantics
                .contains(&format!("created in the last {days} days")),
            "{}",
            contract.delete_semantics
        );
    }
}

#[test]
fn the_unresolved_query_quotes_its_schema() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        r#"CREATE SCHEMA "odd ""schema""";
           CREATE TABLE "odd ""schema""".balance_transactions (status VARCHAR, created_at TIMESTAMPTZ);
           CREATE TABLE "odd ""schema""".payouts (status VARCHAR, created_at TIMESTAMPTZ);
           CREATE TABLE "odd ""schema""".disputes (status VARCHAR, created_at TIMESTAMPTZ);
           INSERT INTO "odd ""schema""".balance_transactions VALUES
             (NULL, TIMESTAMPTZ '2025-01-01 00:00:00+00'), ('available', TIMESTAMPTZ '2024-01-01 00:00:00+00');
           INSERT INTO "odd ""schema""".payouts VALUES
             ('failed', TIMESTAMPTZ '2025-02-01 00:00:00+00'), ('in_transit', TIMESTAMPTZ '2025-03-01 00:00:00+00');"#,
    )
    .unwrap();
    let sql = ErdBlueprint::stripe_unresolved_financial_objects_sql(r#"odd "schema""#);
    let rows: Vec<(String, i64)> = db
        .prepare(&format!(
            "SELECT object_type, unresolved_count FROM ({sql}) ORDER BY object_type"
        ))
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(
        rows,
        [
            ("balance_transactions".to_owned(), 1),
            ("disputes".to_owned(), 0),
            ("payouts".to_owned(), 1),
        ]
    );
}
