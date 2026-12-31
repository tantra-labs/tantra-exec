//! M2 Upstox REST contract tests against a loopback axum mock.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;

use tantra_core::{
    Exchange, InstrumentId, OrderRequest, OrderSide, OrderStatus, OrderType, Price, Quantity,
};
use tantra_exec_core::tag::OrderTag;
use tantra_exec_core::{BrokerError, BrokerExecutor, PositionSide, Product};
use tantra_exec_upstox::{UpstoxExecutor, map_upstox_error};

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
async fn place_order_posts_exact_json_payload() {
    let logged: Logged = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/order/place",
            post(
                |State(log): State<Logged>, Json(body): Json<Value>| async move {
                    log.lock().unwrap().push(("PLACE".into(), body.clone()));
                    Json(json!({"status": "success", "data": {"order_id": "240212000000081"}}))
                },
            ),
        )
        .with_state(logged.clone());
    let base = spawn_mock(app).await;
    let executor = UpstoxExecutor::with_base_url("k", "tok-1", &base);

    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        InstrumentId::try_new(Exchange::Nse, "SBIN")
            .unwrap()
            .with_token("NSE_EQ|INE062A00720"),
        OrderSide::Buy,
        OrderType::StopLimit {
            trigger: Price::from_rupees("1545.5").unwrap(),
            limit: Price::from_rupees("1550.00").unwrap(),
        },
        Quantity::from_u64(10),
        "algo-m2",
    )
    .with_product(Product::Intraday);
    let expected_tag = OrderTag::from_request(&req).wire_tag_full();
    let ack = executor.place_order(req).await.expect("ack");
    assert_eq!(ack.order_id, "240212000000081");
    assert_eq!(ack.status, OrderStatus::New);

    let body = { logged.lock().unwrap()[0].1.clone() };
    let obj = body.as_object().unwrap();
    assert_eq!(obj["instrument_token"], "NSE_EQ|INE062A00720");
    assert_eq!(obj["order_type"], "SL");
    assert_eq!(obj["price"], "1550.00");
    assert_eq!(obj["trigger_price"], "1545.50");
    assert_eq!(obj["quantity"], 10);
    assert_eq!(obj["product"], "I");
    assert_eq!(obj["tag"], expected_tag);
    assert_eq!(obj["transaction_type"], "BUY");
}

#[tokio::test]
async fn place_order_drop_connection_returns_outcome_unknown() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = socket.read(&mut buf).await;
            drop(socket);
        }
    });

    let executor = UpstoxExecutor::with_base_url("k", "t", format!("http://{addr}"));
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(2),
        InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(2),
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
        "/order/place",
        post(|| async {
            tokio::time::sleep(Duration::from_millis(250)).await;
            Json(json!({"status": "success", "data": {"order_id": "LATE"}}))
        }),
    );
    let base = spawn_mock(app).await;
    let executor =
        UpstoxExecutor::with_base_url("k", "t", base).with_timeout(Duration::from_millis(40));
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(3),
        InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap(),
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let executor = UpstoxExecutor::with_base_url("k", "t", format!("http://{addr}"));
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(4),
        InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap(),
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
async fn find_by_client_order_id_recovers_exact_uuid_from_order_book_tag() {
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(5),
        InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("470.25").unwrap()),
        Quantity::from_u64(2),
        "algo-recon",
    );
    let cid = req.client_order_id.as_uuid();
    let wire_tag = OrderTag::from_request(&req).wire_tag_full();

    let app = Router::new().route(
        "/order/book",
        get(move || {
            let tag = wire_tag.clone();
            async move {
                Json(json!({
                    "status": "success",
                    "data": [{
                        "order_id": "240212000999888",
                        "exchange_order_id": "151102000542899",
                        "exchange": "NSE",
                        "tradingsymbol": "SBIN-EQ",
                        "instrument_token": "NSE_EQ|INE062A00720",
                        "transaction_type": "BUY",
                        "product": "D",
                        "order_type": "LIMIT",
                        "status": "open",
                        "quantity": 2,
                        "filled_quantity": 0,
                        "price": "470.25",
                        "tag": tag,
                        "exchange_timestamp": "2024-02-21 14:40:02"
                    }]
                }))
            }
        }),
    );
    let base = spawn_mock(app).await;
    let executor = UpstoxExecutor::with_base_url("k", "t", base);
    let found = executor
        .find_by_client_order_id(cid)
        .await
        .expect("lookup succeeds")
        .expect("order matched via full 26-char tag");
    assert_eq!(found.order_id, "240212000999888");
    assert_eq!(found.client_order_id, Some(cid));
}

#[tokio::test]
async fn modify_reads_details_then_patches() {
    let logged: Logged = Arc::new(Mutex::new(Vec::new()));
    let log_get = logged.clone();
    let log_put = logged.clone();
    let app = Router::new()
        .route(
            "/order/details/:order_id",
            get(move |Path(order_id): Path<String>| {
                let log = log_get.clone();
                async move {
                    log.lock().unwrap().push(("GET".into(), json!(order_id)));
                    Json(json!({
                        "status": "success",
                        "data": [{
                            "order_id": order_id,
                            "quantity": 10,
                            "product": "D",
                            "validity": "DAY",
                            "order_type": "LIMIT",
                            "transaction_type": "BUY",
                            "price": "1550.00",
                            "status": "open",
                            "instrument_token": "NSE_EQ|INE062A00720",
                            "tradingsymbol": "SBIN-EQ"
                        }]
                    }))
                }
            }),
        )
        .route(
            "/order/modify",
            put(
                move |State(log): State<Logged>, Json(body): Json<Value>| async move {
                    log.lock().unwrap().push(("PUT".into(), body.clone()));
                    Json(json!({"status": "success", "data": {"order_id": body["order_id"]}}))
                },
            )
            .with_state(log_put.clone()),
        )
        .with_state(logged.clone());
    let base = spawn_mock(app).await;
    let executor = UpstoxExecutor::with_base_url("k", "t", &base);

    let ack = executor
        .modify_order(&tantra_exec_core::modify_by_order_id(
            tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
            tantra_core::AlgoId::new("algo"),
            "240212000000081",
            Some(Price::from_rupees("1580.25").unwrap()),
            None,
        ))
        .await
        .expect("modify ack");
    assert_eq!(ack.order_id, "240212000000081");

    let entries = logged.lock().unwrap();
    assert_eq!(entries[0].0, "GET", "details first");
    assert_eq!(entries[1].0, "PUT", "then modify");
    let obj = entries[1].1.as_object().unwrap();
    assert_eq!(obj["order_id"], "240212000000081");
    assert_eq!(obj["price"], "1580.25");
    assert_eq!(obj["quantity"], 10, "inherit current quantity");
    assert_eq!(obj["instrument_token"], "NSE_EQ|INE062A00720");
    assert_eq!(obj["transaction_type"], "BUY");
}

#[tokio::test]
async fn cancel_hits_query_route() {
    let app = Router::new().route(
        "/order/cancel",
        delete(|Query(q): Query<HashMap<String, String>>| async move {
            Json(json!({"status": "success", "data": {"order_id": q["order_id"]}}))
        }),
    );
    let base = spawn_mock(app).await;
    let executor = UpstoxExecutor::with_base_url("k", "t", base);
    executor
        .cancel_order(&tantra_exec_core::cancel_by_order_id(
            tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
            "240212000000081",
        ))
        .await
        .expect("cancel ok");
}

#[tokio::test]
async fn order_book_maps_lowercase_statuses_and_sls() {
    let app = Router::new().route(
        "/order/book",
        get(|| async {
            Json(json!({
                "status": "success",
                "data": [
                    {
                        "order_id": "240212000000081",
                        "exchange_order_id": "151102000542877",
                        "exchange": "NSE",
                        "tradingsymbol": "SBIN-EQ",
                        "instrument_token": "NSE_EQ|INE062A00720",
                        "transaction_type": "SELL",
                        "product": "D",
                        "order_type": "LIMIT",
                        "status": "complete",
                        "quantity": 2,
                        "filled_quantity": 2,
                        "price": "470.25",
                        "exchange_timestamp": "2024-02-21 14:40:02"
                    },
                    {
                        "order_id": "240212000000082",
                        "exchange": "MCX",
                        "instrument_token": "MCX_FO|FM00GOLD",
                        "transaction_type": "BUY",
                        "product": "MTF",
                        "order_type": "SL-M",
                        "status": "open",
                        "quantity": "1",
                        "filled_quantity": 0,
                        "trigger_price": "51200"
                    },
                    {
                        "order_id": "240212000000083",
                        "exchange": "BSE",
                        "instrument_token": "BSE_EQ|INE002A00714",
                        "transaction_type": "BUY",
                        "product": "I",
                        "order_type": "MARKET",
                        "status": "rejected",
                        "status_message": "insufficient margin",
                        "quantity": 5,
                        "filled_quantity": 0
                    }
                ]
            }))
        })
        .with_state(()),
    );
    let base = spawn_mock(app).await;
    let executor = UpstoxExecutor::with_base_url("k", "t", base);
    let book = executor.fetch_order_book().await.expect("book");
    assert_eq!(book.len(), 3);

    assert_eq!(book[0].status, OrderStatus::Filled);
    assert_eq!(book[0].side, OrderSide::Sell);
    assert_eq!(book[0].instrument.exchange(), Exchange::Nse);
    assert_eq!(book[0].instrument.symbol(), "SBIN");
    assert_eq!(book[0].price.unwrap().value().to_string(), "470.25");
    assert_eq!(
        book[0].timestamp.format("%Y-%m-%dT%H:%M:%S").to_string(),
        "2024-02-21T09:10:02"
    );
    assert_eq!(book[0].product, Some(Product::Delivery));

    let slm = &book[1];
    assert!(matches!(slm.order_type, OrderType::StopLoss(_)));
    assert_eq!(slm.instrument.exchange(), Exchange::Mcx);
    assert_eq!(slm.product, Some(Product::Mtf));
    assert_eq!(slm.trigger_price.unwrap().value().to_string(), "51200");

    let rejected = &book[2];
    assert_eq!(rejected.status, OrderStatus::Rejected);
    assert_eq!(rejected.instrument.exchange(), Exchange::Bse);
}

#[tokio::test]
async fn positions_map_short_side_and_value_scale() {
    let app = Router::new().route(
        "/portfolio/short-term-positions",
        get(|| async {
            Json(json!({
                "status": "success",
                "data": [
                    {
                        "quantity": -2,
                        "product": "D",
                        "net_price": 470.25,
                        "isin": "INE062A00720",
                        "instrument_token": "NSE_EQ|INE062A00720",
                        "tradingsymbol": "SBIN-EQ",
                        "pnl": -10.5,
                        "last_price": 465.5
                    },
                    {
                        "quantity": 1,
                        "product": "I",
                        "net_price": 89.85,
                        "isin": "INE062F02083",
                        "instrument_token": "NSE_EQ|INE062F02083",
                        "tradingsymbol": "BUGG-EQ"
                    }
                ]
            }))
        })
        .with_state(()),
    );
    let base = spawn_mock(app).await;
    let executor = UpstoxExecutor::with_base_url("k", "t", base);
    let positions = executor.fetch_positions().await.expect("positions");

    assert_eq!(positions[0].side, PositionSide::Short);
    assert_eq!(positions[0].quantity.value(), Decimal::from(2));
    assert_eq!(positions[0].average_price.value().to_string(), "470.25");
    let pnl = positions[0].realized_pnl.unwrap().amount();
    assert_eq!(pnl * Decimal::from(100), Decimal::from(-1050));
    assert_eq!(
        positions[0].last_price.unwrap().value().to_string(),
        "465.5"
    );
    assert_eq!(positions[1].side, PositionSide::Long);
    assert_eq!(positions[1].average_price.value().to_string(), "89.85");
}

#[tokio::test]
async fn margins_sum_cross_segment_utilised() {
    let app = Router::new().route(
        "/user/funds-and-margin",
        get(|| async {
            Json(json!({
                "status": "success",
                "data": {
                    "equity_cash": 2340.4,
                    "commodity_cash": 1000.0,
                    "equity_margin_utilised": {"debits": 500},
                    "commodity_margin_utilised": {"debits": 2250.75},
                    "collateral": 15000
                }
            }))
        })
        .with_state(()),
    );
    let base = spawn_mock(app).await;
    let executor = UpstoxExecutor::with_base_url("k", "t", base);
    let margins = executor.fetch_margins().await.expect("margins");
    assert_eq!(
        margins.available_cash.amount() * Decimal::from(100),
        Decimal::from(334_040),
        "equity + commodity cash exactly"
    );
    assert_eq!(
        margins.used_margin.amount() * Decimal::from(100),
        Decimal::from(275_075)
    );
    assert_eq!(margins.collateral.amount(), Decimal::from(15_000));
}

#[test]
fn error_taxonomy_maps_upstox_envelopes() {
    let cases: Vec<(u16, Value, &'static str)> = vec![
        (
            429,
            json!({"errorCode": "UPI1001", "errorMessage": "rate limit exceeded", "errorType": "RateLimitException"}),
            "RateLimited",
        ),
        (
            401,
            json!({"errorCode": "UDC1002", "errorMessage": "Access token expired", "errorType": "AuthenticationException"}),
            "Auth",
        ),
        (
            400,
            json!({"errorCode": "UDI1001", "errorMessage": "invalid quantity", "errorType": "InvalidArgumentException"}),
            "InvalidRequest",
        ),
        (
            500,
            json!({"errorCode": "UPT1001", "errorMessage": "no funds available", "errorType": "UpstoxException"}),
            "Rejected",
        ),
    ];
    for (status, error, expected) in cases {
        let err = map_upstox_error(status, &[error]);
        assert_eq!(classify(&err), expected, "{err}");
    }
    // Empty error list defaults to Rejected:
    assert_eq!(classify(&map_upstox_error(500, &[])), "Rejected");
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
    let executor = UpstoxExecutor::with_base_url("k", "t", base);
    let health = executor.health_check().await;
    match health {
        Err(BrokerError::Transport(msg)) => assert!(msg.contains("non-JSON")),
        other => panic!("expected transport error, got {other:?}"),
    }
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

async fn positions_with(data: Value) -> Result<Vec<tantra_exec_core::BrokerPosition>, BrokerError> {
    let app = Router::new().route(
        "/portfolio/short-term-positions",
        get(move || {
            let data = data.clone();
            async move { Json(json!({"status": "success", "data": data})) }
        })
        .with_state(()),
    );
    let base = spawn_mock(app).await;
    UpstoxExecutor::with_base_url("k", "t", base)
        .fetch_positions()
        .await
}

#[tokio::test]
async fn position_missing_net_price_or_quantity_is_error() {
    let no_price = positions_with(json!([{
        "quantity": 2, "product": "D",
        "instrument_token": "NSE_EQ|INE062A00720", "tradingsymbol": "SBIN-EQ"
    }]))
    .await;
    assert!(no_price.is_err());
    let no_qty = positions_with(json!([{
        "net_price": 1, "product": "D",
        "instrument_token": "NSE_EQ|INE062A00720", "tradingsymbol": "SBIN-EQ"
    }]))
    .await;
    assert!(no_qty.is_err());
}

#[tokio::test]
async fn flat_position_with_explicit_zero_quantity_is_valid() {
    let ok = positions_with(json!([{
        "quantity": "0", "net_price": "0", "product": "D",
        "instrument_token": "NSE_EQ|INE062A00720", "tradingsymbol": "SBIN-EQ"
    }]))
    .await
    .expect("flat position");
    assert_eq!(ok[0].side, PositionSide::Flat);
}

#[tokio::test]
async fn order_book_missing_quantity_or_limit_price_is_error() {
    for order in [
        json!({"order_id": "1", "exchange": "NSE", "instrument_token": "NSE_EQ|INE062A00720",
               "tradingsymbol": "SBIN-EQ", "transaction_type": "BUY", "order_type": "MARKET",
               "status": "open", "filled_quantity": 0}),
        json!({"order_id": "2", "exchange": "NSE", "instrument_token": "NSE_EQ|INE062A00720",
               "tradingsymbol": "SBIN-EQ", "transaction_type": "BUY", "order_type": "LIMIT",
               "status": "open", "quantity": 1, "filled_quantity": 0}),
    ] {
        let app = Router::new().route(
            "/order/book",
            get(move || {
                let order = order.clone();
                async move { Json(json!({"status": "success", "data": [order]})) }
            })
            .with_state(()),
        );
        let base = spawn_mock(app).await;
        let r = UpstoxExecutor::with_base_url("k", "t", base)
            .fetch_order_book()
            .await;
        assert!(r.is_err());
    }
}

/// Order details with the given `product` (absent when `None`) and a modify route that logs
/// what it receives.
async fn modify_with_product(product: Option<&'static str>) -> (Result<(), BrokerError>, Logged) {
    let logged: Logged = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/order/details/:order_id",
            get(move |Path(order_id): Path<String>| async move {
                let mut row = json!({
                    "order_id": order_id,
                    "quantity": 10,
                    "validity": "DAY",
                    "order_type": "LIMIT",
                    "transaction_type": "BUY",
                    "price": "1550.00",
                    "status": "open",
                    "instrument_token": "NSE_EQ|INE062A00720",
                    "tradingsymbol": "SBIN-EQ"
                });
                if let Some(p) = product {
                    row["product"] = json!(p);
                }
                Json(json!({"status": "success", "data": [row]}))
            }),
        )
        .route(
            "/order/modify",
            put(
                move |State(log): State<Logged>, Json(body): Json<Value>| async move {
                    log.lock().unwrap().push(("PUT".into(), body.clone()));
                    Json(json!({"status": "success", "data": {"order_id": body["order_id"]}}))
                },
            ),
        )
        .with_state(logged.clone());
    let base = spawn_mock(app).await;
    let executor = UpstoxExecutor::with_base_url("k", "t", &base);
    let result = executor
        .modify_order(&tantra_exec_core::modify_by_order_id(
            tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
            tantra_core::AlgoId::new("algo"),
            "240212000000081",
            Some(Price::from_rupees("1580.25").unwrap()),
            None,
        ))
        .await
        .map(|_| ());
    (result, logged)
}

/// Gap 0020: a price change never turns an intraday order into delivery.
#[tokio::test]
async fn modify_keeps_an_intraday_orders_product() {
    let (result, logged) = modify_with_product(Some("I")).await;
    result.expect("modify ack");
    let entries = logged.lock().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].1["product"], "I");
}

/// Gap 0020: an order history without a product is refused, and nothing is sent.
#[tokio::test]
async fn modify_without_a_known_product_is_refused() {
    let (result, logged) = modify_with_product(None).await;
    let err = result.unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)), "got {err:?}");
    assert!(
        logged.lock().unwrap().is_empty(),
        "no modify may reach the broker"
    );
}
