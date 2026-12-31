//! M2 Zerodha REST contract tests against a loopback axum mock.
//!
//! Verifies: exact decimal payload/decoding, idempotent wire `OrderTag`
//! placement and reconciliation, submit-then-drop-connection & timeout
//! `OutcomeUnknown` classification, connect-refused `Transport`, modify/cancel
//! routes, error taxonomy (429/TokenException/InputException/NetworkException),
//! order book mapping incl. SL/SL-M and IST timestamps, positions with short
//! side, and margins aggregation.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::response::IntoResponse;
use axum::routing::{delete, get, post, put};
use axum::{Form, Json, Router};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;

use tantra_core::{
    Exchange, InstrumentId, OrderRequest, OrderSide, OrderStatus, OrderType, Price, Quantity,
};
use tantra_exec_core::tag::OrderTag;
use tantra_exec_core::{BrokerError, BrokerExecutor, PositionSide, Product};
use tantra_exec_zerodha::ZerodhaExecutor;

type Logged = Arc<Mutex<Vec<(String, Value)>>>;

async fn spawn_mock(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn place_order_posts_exact_form_and_maps_ack() {
    let logged: Logged = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/orders/regular",
            post(
                |State(log): State<Logged>, Form(form): Form<HashMap<String, String>>| async move {
                    log.lock().unwrap().push(("PLACE".into(), json!(form)));
                    Json(json!({"status":"success","data":{"order_id":"220119000332528"}}))
                },
            ),
        )
        .with_state(logged.clone());
    let base = spawn_mock(app).await;
    let executor = ZerodhaExecutor::with_base_url("key-1", "tok-1", &base);

    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("2500.5").unwrap()),
        Quantity::from_u64(10),
        "algo-m2",
    )
    .with_product(Product::Intraday);
    let expected_tag = OrderTag::from_request(&req).wire_tag_20();
    let ack = executor.place_order(req).await.expect("ack");
    assert_eq!(ack.order_id, "220119000332528");
    assert_eq!(ack.status, OrderStatus::New);

    let first = { logged.lock().unwrap()[0].1.clone() };
    let form = first.as_object().unwrap();
    assert_eq!(form["price"], "2500.50");
    assert_eq!(form["quantity"], "10");
    assert_eq!(form["product"], "MIS");
    assert_eq!(form["tag"], expected_tag);
    assert_eq!(form["transaction_type"], "BUY");
}

#[tokio::test]
async fn place_order_drop_connection_returns_outcome_unknown() {
    // Bind a raw TCP socket: accept the connection, read the HTTP POST bytes,
    // and drop the stream abruptly without sending any HTTP response.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = socket.read(&mut buf).await;
            drop(socket);
        }
    });

    let executor = ZerodhaExecutor::with_base_url("k", "t", format!("http://{addr}"));
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(2),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(5),
        "algo-drop",
    );
    let cid = req.client_order_id.as_uuid();
    let err = executor.place_order(req).await.unwrap_err();
    match err {
        BrokerError::OutcomeUnknown {
            client_order_id, ..
        } => assert_eq!(client_order_id, cid),
        other => panic!("expected OutcomeUnknown on post-send drop, got {other:?}"),
    }
}

#[tokio::test]
async fn place_order_timeout_returns_outcome_unknown() {
    let app = Router::new().route(
        "/orders/regular",
        post(|| async {
            tokio::time::sleep(Duration::from_millis(250)).await;
            Json(json!({"status":"success","data":{"order_id":"LATE"}}))
        }),
    );
    let base = spawn_mock(app).await;
    let executor =
        ZerodhaExecutor::with_base_url("k", "t", base).with_timeout(Duration::from_millis(40));
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(3),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Sell,
        OrderType::Market,
        Quantity::from_u64(1),
        "algo-to",
    );
    let cid = req.client_order_id.as_uuid();
    let err = executor.place_order(req).await.unwrap_err();
    match err {
        BrokerError::OutcomeUnknown {
            client_order_id, ..
        } => assert_eq!(client_order_id, cid),
        other => panic!("expected OutcomeUnknown on post-send timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn place_order_connect_refused_returns_transport() {
    // Bind and drop immediately so TCP SYN receives ECONNREFUSED.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let executor = ZerodhaExecutor::with_base_url("k", "t", format!("http://{addr}"));
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(4),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(1),
        "algo-conn",
    );
    let err = executor.place_order(req).await.unwrap_err();
    assert!(
        matches!(err, BrokerError::Transport(_)),
        "expected Transport on connect refusal, got {err:?}"
    );
}

#[tokio::test]
async fn find_by_client_order_id_reconciles_via_kite_wire_tag() {
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(5),
        InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("470.25").unwrap()),
        Quantity::from_u64(2),
        "algo-recon",
    );
    let cid = req.client_order_id.as_uuid();
    let wire_tag = OrderTag::from_request(&req).wire_tag_20();

    let app = Router::new().route(
        "/orders",
        get(move || {
            let tag = wire_tag.clone();
            async move {
                Json(json!({
                    "status": "success",
                    "data": [{
                        "order_id": "220119000999888",
                        "exchange_order_id": "1000000001482499",
                        "exchange": "NSE",
                        "tradingsymbol": "SBIN",
                        "transaction_type": "BUY",
                        "status": "OPEN",
                        "product": "CNC",
                        "order_type": "LIMIT",
                        "quantity": 2,
                        "filled_quantity": 0,
                        "price": 470.25,
                        "tag": tag,
                        "order_timestamp": "2022-03-03 09:24:25"
                    }]
                }))
            }
        }),
    );
    let base = spawn_mock(app).await;
    let executor = ZerodhaExecutor::with_base_url("k", "t", base);
    let found = executor
        .find_by_client_order_id(cid)
        .await
        .expect("lookup succeeds")
        .expect("order matched via compact 20-char tag");
    assert_eq!(found.order_id, "220119000999888");
}

/// Order book mock listing the two orders the modify/cancel tests touch (variety `regular`).
async fn order_book_with_variety() -> Json<Value> {
    let row = |id: &str| {
        json!({
            "order_id": id, "exchange": "NSE", "tradingsymbol": "RELIANCE",
            "transaction_type": "BUY", "status": "OPEN", "product": "MIS",
            "order_type": "LIMIT", "variety": "regular", "quantity": 1
        })
    };
    Json(json!({"status":"success","data":[row("201230000456789"), row("220119000332528")]}))
}

#[tokio::test]
async fn modify_and_cancel_hit_verb_route() {
    let logged: Logged = Arc::new(Mutex::new(Vec::new()));
    let modify_app = Router::new()
        .route("/orders", get(order_book_with_variety))
        .route(
            "/orders/regular/:order_id",
            put(
                |State(log): State<Logged>,
                 Path(order_id): Path<String>,
                 Form(form): Form<HashMap<String, String>>| async move {
                    log.lock()
                        .unwrap()
                        .push(("PUT".into(), json!({ "order_id": order_id, "form": form })));
                    Json(json!({"status":"success","data":{"order_id": order_id}}))
                },
            ),
        )
        .with_state(logged.clone());
    let mock_base = spawn_mock(modify_app).await;
    let executor = ZerodhaExecutor::with_base_url("k", "t", &mock_base);

    let req_price = Price::from_rupees("1990.55").unwrap();
    let req_qty = Quantity::from_u64(3);
    let ack = executor
        .modify_order(&tantra_exec_core::modify_by_order_id(
            tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
            tantra_core::AlgoId::new("algo"),
            "201230000456789",
            Some(req_price),
            Some(req_qty),
        ))
        .await
        .expect("modify ack");
    assert_eq!(ack.order_id, "201230000456789");
    let first = { logged.lock().unwrap()[0].1.clone() };
    let obj = first.as_object().unwrap();
    assert_eq!(obj["order_id"], "201230000456789");
    assert_eq!(obj["form"]["price"], "1990.55");
    assert_eq!(obj["form"]["quantity"], "3");

    let cancel_app = Router::new()
        .route("/orders", get(order_book_with_variety))
        .route(
            "/orders/regular/:order_id",
            delete(|Path(order_id): Path<String>| async move {
                Json(json!({"status":"success","data":{"order_id": order_id}}))
            }),
        );
    let base2 = spawn_mock(cancel_app).await;
    let cancel_executor = ZerodhaExecutor::with_base_url("k", "t", base2);
    cancel_executor
        .cancel_order(&tantra_exec_core::cancel_by_order_id(
            tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
            "220119000332528",
        ))
        .await
        .expect("cancel ok");
}

#[tokio::test]
async fn order_book_maps_statuses_types_and_ist_time() {
    let app = Router::new().route(
        "/orders",
        get(|| async {
            Json(json!({
                "status": "success",
                "data": [
                    {
                        "order_id": "220119000332528",
                        "exchange_order_id": "1000000001482421",
                        "exchange": "NSE",
                        "tradingsymbol": "SBIN",
                        "transaction_type": "SELL",
                        "status": "COMPLETE",
                        "product": "CNC",
                        "order_type": "LIMIT",
                        "quantity": 2,
                        "filled_quantity": 2,
                        "price": 470.25,
                        "order_timestamp": "2022-03-03 09:24:25"
                    },
                    {
                        "order_id": "220119000332529",
                        "exchange": "NSE",
                        "tradingsymbol": "INFY",
                        "transaction_type": "BUY",
                        "status": "OPEN",
                        "product": "MIS",
                        "order_type": "SL",
                        "quantity": "10",
                        "filled_quantity": 0,
                        "price": "1550.00",
                        "trigger_price": "1545.50",
                        "order_timestamp": "2022-03-03T09:30:00"
                    },
                    {
                        "order_id": "220119000332530",
                        "exchange": "MCX",
                        "tradingsymbol": "GOLD",
                        "transaction_type": "BUY",
                        "status": "REJECTED",
                        "product": "NRML",
                        "order_type": "SL-M",
                        "quantity": 1,
                        "filled_quantity": 0,
                        "trigger_price": 51200
                    }
                ]
            }))
        })
        .with_state(()),
    );
    let base = spawn_mock(app).await;
    let executor = ZerodhaExecutor::with_base_url("k", "t", base);
    let book = executor.fetch_order_book().await.expect("book");

    assert_eq!(book.len(), 3);
    let complete = &book[0];
    assert_eq!(complete.status, OrderStatus::Filled);
    assert_eq!(complete.side, OrderSide::Sell);
    assert_eq!(complete.quantity.value(), Decimal::from(2));
    assert_eq!(complete.price.unwrap().value().to_string(), "470.25");
    assert_eq!(
        complete.timestamp.format("%Y-%m-%dT%H:%M:%S").to_string(),
        "2022-03-03T03:54:25",
        "IST -> UTC -5:30"
    );

    let sl = &book[1];
    match sl.order_type {
        OrderType::StopLimit { trigger, limit } => {
            assert_eq!(trigger.value().to_string(), "1545.50");
            assert_eq!(limit.value().to_string(), "1550.00");
        }
        other => panic!("expected SL leg, got {other:?}"),
    }
    assert_eq!(sl.status, OrderStatus::New);

    let slm = &book[2];
    assert!(matches!(slm.order_type, OrderType::StopLoss(_)));
    assert_eq!(slm.instrument.exchange(), Exchange::Mcx);
}

#[tokio::test]
async fn positions_map_short_side_and_pnl() {
    let app = Router::new().route(
        "/portfolio/positions",
        get(|| async {
            Json(json!({
                "status": "success",
                "data": {
                    "net": [
                        {
                            "tradingsymbol": "SBIN",
                            "exchange": "NSE",
                            "product": "MIS",
                            "quantity": -2,
                            "average_price": 470.25,
                            "pnl": -10.50,
                            "last_price": 465
                        },
                        {
                            "tradingsymbol": "INE040A01034",
                            "exchange": "NSE",
                            "product": "CNC",
                            "quantity": 0,
                            "average_price": 0
                        }
                    ],
                    "day": []
                }
            }))
        })
        .with_state(()),
    );
    let base = spawn_mock(app).await;
    let executor = ZerodhaExecutor::with_base_url("k", "t", base);
    let positions = executor.fetch_positions().await.expect("positions");
    assert_eq!(positions.len(), 2);
    assert_eq!(positions[0].side, PositionSide::Short);
    assert_eq!(positions[0].quantity.value(), Decimal::from(2));
    assert_eq!(positions[0].average_price.value().to_string(), "470.25");
    let pnl = positions[0].realized_pnl.unwrap().amount();
    assert_eq!(
        pnl * Decimal::from(100),
        Decimal::from(-1050),
        "exactly -10.50"
    );
    assert_eq!(positions[1].side, PositionSide::Flat);
}

#[tokio::test]
async fn margins_sum_utilised_buckets() {
    let app = Router::new().route(
        "/user/margins",
        get(|| async {
            Json(json!({
                "status": "success",
                "data": {
                    "equity": {
                        "available": {"cash": 2340.4, "collateral": 15000, "live_balance": 26000},
                        "utilised": {"debits": 500, "margins": 2250.75}
                    },
                    "commodity": {
                        "available": {"cash": 1000},
                        "utilised": {"debits": 100.25}
                    }
                }
            }))
        })
        .with_state(()),
    );
    let base = spawn_mock(app).await;
    let executor = ZerodhaExecutor::with_base_url("k", "t", base);
    let margins = executor.fetch_margins().await.expect("margins");
    assert_eq!(
        margins.available_cash.amount() * Decimal::from(100),
        Decimal::from(334_040),
        "equity 2340.40 + commodity 1000"
    );
    assert_eq!(
        margins.used_margin.amount() * Decimal::from(100),
        Decimal::from(285_100),
        "2750.75 equity (debits + margins) + 100.25 commodity"
    );
    assert_eq!(margins.collateral.amount(), Decimal::from(15_000));
}

#[tokio::test]
async fn kite_error_taxonomy_maps_status_and_type() {
    // (probe id, HTTP status, error_type, expected class)
    let cases: Vec<(&str, u16, &str, &'static str)> = vec![
        ("r429", 429, "TooManyRequests", "RateLimited"),
        ("r401", 401, "TokenException", "Auth"),
        ("r403", 403, "TokenException", "Auth"),
        ("r400", 400, "InputException", "InvalidRequest"),
        ("r504", 504, "NetworkException", "Transport"),
        ("r500", 500, "OrderException", "Rejected"),
    ];

    let mut app = Router::new();
    for (probe, status_code, error_type, _) in cases.clone() {
        let path = format!("/orders/{probe}");
        let payload = json!({
            "status": "error",
            "message": "mock failure",
            "error_type": error_type,
            "data": null
        });
        app =
            app.route(
                &path,
                get(move || {
                    let payload = payload.clone();
                    async move {
                        (status_code_payload(status_code).unwrap(), Json(payload)).into_response()
                    }
                }),
            );
    }
    let base = spawn_mock(app).await;
    let executor = ZerodhaExecutor::with_base_url("k", "t", base);
    for (probe, status, error_type, expected) in cases {
        let err = match executor.get_order_status(probe).await {
            Err(err) => err,
            Ok(status) => panic!("expected error for {probe}, got status {status:?}"),
        };
        assert_eq!(
            classify(&err),
            expected,
            "status={status} et={error_type} err={err}"
        );
    }
}

fn status_code_payload(code: u16) -> Option<axum::http::StatusCode> {
    axum::http::StatusCode::from_u16(code).ok()
}

fn classify(err: &BrokerError) -> &'static str {
    match err {
        BrokerError::Auth(_) => "Auth",
        BrokerError::Rejected(_) => "Rejected",
        BrokerError::Transport(_) => "Transport",
        BrokerError::InvalidRequest(_) => "InvalidRequest",
        BrokerError::RateLimited(_) => "RateLimited",
        _ => "Other",
    }
}

#[tokio::test]
async fn non_json_gateway_body_is_transport_error() {
    let app = Router::new().route(
        "/user/profile",
        get(|| async {
            (
                axum::http::StatusCode::BAD_GATEWAY,
                "<html>upgrading</html>",
            )
        }),
    );
    let base = spawn_mock(app).await;
    let executor = ZerodhaExecutor::with_base_url("k", "t", base);
    let health = executor.health_check().await;
    match health {
        Err(BrokerError::Transport(msg)) => assert!(msg.contains("non-JSON")),
        other => panic!("expected transport error, got {other:?}"),
    }
}

// serde_json::Value must flow through helpers above (e.g. postback JSON body).
#[allow(dead_code)]
fn _assert_value_crate(v: Value) -> Value {
    v
}

async fn positions_with(net: Value) -> Result<Vec<tantra_exec_core::BrokerPosition>, BrokerError> {
    let app = Router::new().route(
        "/portfolio/positions",
        get(move || {
            let net = net.clone();
            async move { Json(json!({"status": "success", "data": {"net": net, "day": []}})) }
        })
        .with_state(()),
    );
    let base = spawn_mock(app).await;
    ZerodhaExecutor::with_base_url("k", "t", base)
        .fetch_positions()
        .await
}

#[tokio::test]
async fn position_missing_average_price_or_quantity_is_error() {
    let no_avg = positions_with(json!([
        {"tradingsymbol": "SBIN", "exchange": "NSE", "product": "MIS", "quantity": 2}
    ]))
    .await;
    assert!(no_avg.is_err());
    let no_qty = positions_with(json!([
        {"tradingsymbol": "SBIN", "exchange": "NSE", "product": "MIS", "average_price": 1}
    ]))
    .await;
    assert!(no_qty.is_err());
}

#[tokio::test]
async fn flat_position_with_explicit_zero_quantity_is_valid() {
    let ok = positions_with(json!([
        {"tradingsymbol": "SBIN", "exchange": "NSE", "product": "CNC",
         "quantity": "0", "average_price": "0"}
    ]))
    .await
    .expect("flat position");
    assert_eq!(ok[0].side, PositionSide::Flat);
}

async fn trades_with(rows: Value) -> Result<Vec<tantra_exec_core::BrokerTrade>, BrokerError> {
    let app = Router::new().route(
        "/orders/:order_id/trades",
        get(move |Path(order_id): Path<String>| {
            let rows = rows.clone();
            async move {
                assert_eq!(order_id, "ORD1");
                Json(json!({"status": "success", "data": rows}))
            }
        }),
    );
    let base = spawn_mock(app).await;
    ZerodhaExecutor::with_base_url("k", "t", base)
        .fetch_trades("ORD1")
        .await
}

#[tokio::test]
async fn fetch_trades_maps_price_quantity_and_ist_time() {
    let trades = trades_with(json!([
        {"trade_id": "10000000", "order_id": "ORD1", "average_price": 100.35,
         "quantity": 1, "fill_timestamp": "2022-03-03 09:24:25",
         "exchange_timestamp": "2022-03-03 09:24:25"},
        {"trade_id": "10000001", "order_id": "ORD1", "average_price": "99.95",
         "quantity": 4, "exchange_timestamp": "2022-03-03 09:24:30"}
    ]))
    .await
    .unwrap();
    assert_eq!(trades.len(), 2);
    assert_eq!(trades[0].trade_id, "10000000");
    assert_eq!(
        trades[0].price.value(),
        "100.35".parse::<Decimal>().unwrap()
    );
    assert_eq!(trades[0].quantity.value(), Decimal::from(1));
    // 09:24:25 IST == 03:54:25 UTC
    assert_eq!(
        trades[0].timestamp.to_rfc3339(),
        "2022-03-03T03:54:25+00:00"
    );
    assert_eq!(trades[1].price.value(), "99.95".parse::<Decimal>().unwrap());
    assert_eq!(
        trades[1].timestamp.to_rfc3339(),
        "2022-03-03T03:54:30+00:00"
    );
}

#[tokio::test]
async fn fetch_trades_malformed_row_is_typed_error_not_empty() {
    let missing_price = trades_with(json!([
        {"trade_id": "1", "quantity": 1, "fill_timestamp": "2022-03-03 09:24:25"}
    ]))
    .await;
    assert!(matches!(missing_price, Err(BrokerError::Transport(_))));
    let no_time = trades_with(json!([
        {"trade_id": "1", "average_price": 10, "quantity": 1}
    ]))
    .await;
    assert!(matches!(no_time, Err(BrokerError::Transport(_))));
}
