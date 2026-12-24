//! Zerodha `/margins/basket` contract tests against a loopback axum mock.

use std::str::FromStr;
use std::sync::{Arc, Mutex};

use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use tantra_core::{
    Exchange, InstrumentId, Money, OrderRequest, OrderSide, OrderType, Price, Quantity,
};
use tantra_exec_core::{BrokerError, BrokerExecutor, Product};
use tantra_exec_zerodha::ZerodhaExecutor;

type Captured = Arc<Mutex<(Option<String>, Option<String>)>>;

async fn spawn_mock(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

fn d(s: &str) -> Money {
    Money::inr(Decimal::from_str(s).unwrap())
}

fn order(sym: &str, side: OrderSide, ot: OrderType) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        InstrumentId::try_new(Exchange::Nfo, sym).unwrap(),
        side,
        ot,
        Quantity::from_u64(75),
        "t",
    )
}

fn limit(p: &str) -> OrderType {
    OrderType::Limit(Price::from_rupees(p).unwrap())
}

fn spread() -> Vec<OrderRequest> {
    vec![
        order("NIFTY26DEC24000CE", OrderSide::Buy, limit("120.00")),
        order("NIFTY26DEC24200CE", OrderSide::Sell, limit("50.00")),
    ]
}

async fn mock_with(reply: Value, status: StatusCode) -> (String, Captured) {
    let cap: Captured = Arc::new(Mutex::new((None, None)));
    let app = Router::new()
        .route(
            "/margins/basket",
            post(
                move |State(c): State<Captured>, RawQuery(q): RawQuery, body: String| {
                    let reply = reply.clone();
                    async move {
                        *c.lock().unwrap() = (q, Some(body));
                        (status, Json(reply))
                    }
                },
            ),
        )
        .with_state(cap.clone());
    (spawn_mock(app).await, cap)
}

#[tokio::test]
async fn bull_call_spread_margin() {
    let reply = json!({"status":"success","data":{
        "initial":{"total":129000.5},"final":{"total":9500.25},
        "orders":[{"total":9000},{"total":120000.5}]}});
    let (base, cap) = mock_with(reply, StatusCode::OK).await;
    let ex = ZerodhaExecutor::with_base_url("k", "t", base);
    let est = ex
        .estimate_basket_margin(
            &spread()
                .into_iter()
                .map(|o| o.with_product(Product::Normal))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
    assert_eq!(est.initial_margin, d("129000.50"));
    assert_eq!(est.final_margin, d("9500.25"));
    assert_eq!(est.per_leg, vec![d("9000"), d("120000.50")]);
    assert_eq!(est.hedge_benefit(), d("119500.25"));

    let (q, body) = cap.lock().unwrap().clone();
    assert!(q.unwrap().contains("consider_positions=true"));
    let body = body.unwrap();
    assert!(body.contains("\"price\":120.00"), "{body}");
    assert!(body.contains("\"quantity\":75"));
    assert!(body.contains("\"product\":\"NRML\""));
    assert!(body.contains("\"variety\":\"regular\""));
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v.as_array().unwrap().len(), 2);
}

#[test]
fn body_golden_market_and_stop_limit() {
    let market = order("NIFTY26DEC24000CE", OrderSide::Buy, OrderType::Market);
    let body = ZerodhaExecutor::build_basket_margin_body(&[market]).unwrap();
    assert!(body.contains("\"price\":0,\"trigger_price\":0"), "{body}");

    let sl = order(
        "NIFTY26DEC24000CE",
        OrderSide::Sell,
        OrderType::StopLimit {
            trigger: Price::from_rupees("99.50").unwrap(),
            limit: Price::from_rupees("98.00").unwrap(),
        },
    );
    let body = ZerodhaExecutor::build_basket_margin_body(&[sl]).unwrap();
    assert!(
        body.contains("\"price\":98.00,\"trigger_price\":99.50"),
        "{body}"
    );
    assert!(body.contains("\"order_type\":\"SL\""));
}

#[tokio::test]
async fn empty_orders_invalid() {
    let ex = ZerodhaExecutor::with_base_url("k", "t", "http://127.0.0.1:1");
    let err = ex.estimate_basket_margin(&[]).await.unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
}

#[tokio::test]
async fn wrong_leg_count_is_transport() {
    let reply = json!({"status":"success","data":{
        "initial":{"total":1},"final":{"total":1},"orders":[{"total":1}]}});
    let (base, _) = mock_with(reply, StatusCode::OK).await;
    let ex = ZerodhaExecutor::with_base_url("k", "t", base);
    let err = ex.estimate_basket_margin(&spread()).await.unwrap_err();
    assert!(matches!(err, BrokerError::Transport(_)), "{err:?}");
}

#[tokio::test]
async fn token_exception_is_auth() {
    let reply = json!({"status":"error","message":"Invalid token","error_type":"TokenException"});
    let (base, _) = mock_with(reply, StatusCode::FORBIDDEN).await;
    let ex = ZerodhaExecutor::with_base_url("k", "t", base);
    let err = ex.estimate_basket_margin(&spread()).await.unwrap_err();
    assert!(matches!(err, BrokerError::Auth(_)), "{err:?}");
}
