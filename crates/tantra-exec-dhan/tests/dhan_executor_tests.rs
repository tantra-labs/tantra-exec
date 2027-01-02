//! Wire-mock and wave-sequencing tests for `DhanExecutor` and
//! `ResilientRouter::execute_basket` (tantra-exec gap 0021, root plan 0039).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::routing::{get, post};
use axum::{Json, Router, http::StatusCode};
use chrono::Utc;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{
    BasketExecutionSequence, Exchange, InstrumentId, OrderRequest, OrderSide, OrderStatus,
    OrderType, Price, Product, Quantity, SecretString,
};
use tantra_exec_core::{BrokerError, BrokerExecutor, SessionHealth};
use tantra_exec_dhan::{
    DHAN_ORDER_UPDATE_WS_URL, DhanExecutor, encode_dhan_correlation_id, parse_dhan_ws_order_update,
};
use tantra_exec_router::{
    BasketOrderLeg, BrokerCostModel, HealthConfig, ResilientRouter, RoutePolicy, SorConfig,
};

fn nse(s: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, s).unwrap()
}

#[tokio::test]
async fn dhan_executor_wire_mock_covers_holdings_fundlimit_margin_orders_and_errors() {
    let app = Router::new()
        .route(
            "/v2/fundlimit",
            get(|| async {
                Json(json!({
                    "dhanClientId": "1000000001",
                    "availabelBalance": 250000.50,
                    "utilizedAmount": 15000.00,
                    "collateralAmount": 50000.00
                }))
            }),
        )
        .route(
            "/v2/holdings",
            get(|| async {
                Json(json!([{
                    "exchange": "NSE_EQ",
                    "tradingSymbol": "INFY",
                    "isin": "INE009A01021",
                    "availableQty": 25,
                    "t1Qty": 2,
                    "avgCostPrice": 1450.25,
                    "lastTradedPrice": 1510.00
                }]))
            }),
        )
        .route(
            "/v2/positions",
            get(|| async {
                Json(json!([{
                    "exchangeSegment": "NSE_FNO",
                    "tradingSymbol": "NIFTY27JAN24000PE",
                    "productType": "MARGIN",
                    "netQty": -75,
                    "buyAvg": 210.0,
                    "realizedProfit": 1250.0
                }]))
            }),
        )
        .route(
            "/v2/margincalculator/multi",
            post(|| async {
                Json(json!({
                    "totalMargin": 120000.0,
                    "hedgeBenefit": 45000.0
                }))
            }),
        )
        .route(
            "/v2/orders",
            post(|Json(body): Json<Value>| async move {
                let corr = body["correlationId"].as_str().unwrap_or_default();
                assert_eq!(corr.len(), 25);
                Json(json!({
                    "orderId": "DHAN-ORD-1",
                    "orderStatus": "PENDING"
                }))
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let exec = DhanExecutor::new("1000000001", SecretString::new("tok-secret"))
        .with_base_url(format!("http://{addr}"))
        .with_security_id(nse("INFY"), "1594");

    let health = exec.health_check().await.unwrap();
    assert!(health.session_valid);
    assert_eq!(exec.probe_session().await, SessionHealth::Valid);

    let margins = exec.fetch_margins().await.unwrap();
    assert_eq!(margins.available_cash.amount(), dec!(250000.50));
    assert_eq!(margins.used_margin.amount(), dec!(15000));

    let holdings = exec.fetch_holdings().await.unwrap();
    assert_eq!(holdings.len(), 1);
    assert_eq!(holdings[0].instrument, nse("INFY"));
    assert_eq!(holdings[0].quantity.value(), dec!(25));
    assert_eq!(holdings[0].t1_quantity.value(), dec!(2));

    let positions = exec.fetch_positions().await.unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].quantity.value(), dec!(75));

    let req = OrderRequest::with_id(
        uuid::Uuid::new_v4(),
        nse("INFY"),
        OrderSide::Buy,
        OrderType::Limit(Price::try_new(dec!(1500)).unwrap()),
        Quantity::try_new(dec!(10)).unwrap(),
        "rebal",
    );
    let margin = exec
        .estimate_basket_margin(std::slice::from_ref(&req))
        .await
        .unwrap();
    assert_eq!(margin.initial_margin.amount(), dec!(165000));
    assert_eq!(margin.final_margin.amount(), dec!(120000));

    let ack = exec.place_order(req).await.unwrap();
    assert_eq!(ack.order_id, "DHAN-ORD-1");
    assert_eq!(ack.status, OrderStatus::PendingNew);
}

#[tokio::test]
async fn dhan_classifies_401_and_rate_limit_and_parses_ws_frame() {
    assert_eq!(DHAN_ORDER_UPDATE_WS_URL, "wss://api-order-update.dhan.co");
    let corr = encode_dhan_correlation_id(uuid::Uuid::new_v4());
    assert_eq!(corr.len(), 25);

    let ws_frame = json!({
        "Type": "order_alert",
        "Data": {
            "orderNo": "112233",
            "exchangeOrderNo": "998877",
            "correlationId": corr,
            "orderStatus": "TRADED",
            "filledQty": 10,
            "avgTradedPrice": 1505.50
        }
    })
    .to_string();
    let parsed = parse_dhan_ws_order_update(&ws_frame).unwrap();
    assert_eq!(parsed.order_id, "112233");
    assert_eq!(parsed.status, OrderStatus::Filled);
    assert_eq!(parsed.filled_qty.value(), dec!(10));
    assert_eq!(parsed.avg_traded_price.value(), dec!(1505.50));

    let app = Router::new()
        .route(
            "/v2/fundlimit",
            get(|| async { (StatusCode::UNAUTHORIZED, "token expired") }),
        )
        .route(
            "/v2/orders",
            get(|| async {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    json!({"errorCode": "DH-904", "errorMessage": "rate limit"}).to_string(),
                )
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let exec = DhanExecutor::new("1000000001", SecretString::new("bad"))
        .with_base_url(format!("http://{addr}"));
    let health = exec.health_check().await.unwrap();
    assert!(!health.session_valid);
    assert_eq!(exec.probe_session().await, SessionHealth::Expired);

    let err = exec.fetch_order_book().await.unwrap_err();
    assert!(matches!(err, BrokerError::RateLimited(_)));
}

#[tokio::test]
async fn execute_basket_aborts_wave2_fail_closed_when_wave1_fails() {
    let buy_calls = Arc::new(AtomicUsize::new(0));
    let buy_calls_srv = buy_calls.clone();

    let app = Router::new().route(
        "/v2/orders",
        post(move |Json(body): Json<Value>| {
            let buy_calls_inner = buy_calls_srv.clone();
            async move {
                if body["transactionType"] == "SELL" {
                    (StatusCode::BAD_REQUEST, "insufficient holdings").into_response()
                } else {
                    buy_calls_inner.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        Json(json!({"orderId": "B1", "orderStatus": "PENDING"})),
                    )
                        .into_response()
                }
            }
        }),
    );

    use axum::response::IntoResponse;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let exec = Arc::new(
        DhanExecutor::new("1000000001", SecretString::new("tok"))
            .with_base_url(format!("http://{addr}")),
    );
    let router = ResilientRouter::new(SorConfig {
        policy: RoutePolicy::Pinned("dhan-main".into()),
        health: HealthConfig::default(),
        max_failover_hops: 0,
        otr: Default::default(),
    });
    router
        .register("dhan-main", exec, BrokerCostModel::FlatFee { fee: dec!(0) })
        .unwrap();

    let mk = |sym: &str, side: OrderSide| BasketOrderLeg {
        request: OrderRequest::with_id(
            uuid::Uuid::new_v4(),
            nse(sym),
            side,
            OrderType::Market,
            Quantity::try_new(dec!(5)).unwrap(),
            "rebal",
        ),
        product: Product::Delivery,
    };

    let err = router
        .execute_basket(
            vec![mk("WIPRO", OrderSide::Sell), mk("INFY", OrderSide::Buy)],
            BasketExecutionSequence::SellFirstCashFreeing,
            Utc::now(),
        )
        .await
        .unwrap_err();

    assert_eq!(err.wave, 1);
    assert!(err.aborted_wave2);
    assert_eq!(buy_calls.load(Ordering::SeqCst), 0);
}
