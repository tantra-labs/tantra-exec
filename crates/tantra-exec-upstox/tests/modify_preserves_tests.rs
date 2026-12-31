//! Gap 0022 item 4: Upstox modify carries the existing order's trigger and validity.

use std::sync::{Arc, Mutex};

use axum::extract::{Path, State};
use axum::routing::{get, put};
use axum::{Json, Router};
use serde_json::{Value, json};
use tantra_core::Price;
use tantra_exec_core::{BrokerError, BrokerExecutor};
use tantra_exec_upstox::UpstoxExecutor;

type Logged = Arc<Mutex<Vec<Value>>>;

async fn run_modify(row_extra: Value) -> (Result<(), BrokerError>, Logged) {
    let logged: Logged = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/order/details/:order_id",
            get(move |Path(order_id): Path<String>| {
                let extra = row_extra.clone();
                async move {
                    let mut row = json!({
                        "order_id": order_id, "quantity": 10, "product": "I",
                        "order_type": "SL", "transaction_type": "SELL",
                        "price": "1550.00", "status": "open",
                        "instrument_token": "NSE_EQ|INE062A00720",
                        "tradingsymbol": "SBIN-EQ"
                    });
                    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
                        row[k] = v;
                    }
                    Json(json!({"status": "success", "data": [row]}))
                }
            }),
        )
        .route(
            "/order/modify",
            put(
                |State(log): State<Logged>, Json(body): Json<Value>| async move {
                    log.lock().unwrap().push(body.clone());
                    Json(json!({"status": "success", "data": {"order_id": body["order_id"]}}))
                },
            ),
        )
        .with_state(logged.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let executor = UpstoxExecutor::with_base_url("k", "t", &base);
    let r = executor
        .modify_order(&tantra_exec_core::modify_by_order_id(
            tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
            tantra_core::AlgoId::new("algo"),
            "240212000000081",
            Some(Price::from_rupees("1580.25").unwrap()),
            None,
        ))
        .await
        .map(|_| ());
    (r, logged)
}

#[tokio::test]
async fn modify_preserves_trigger_and_validity() {
    let (r, logged) = run_modify(json!({"trigger_price": "1540.5", "validity": "IOC"})).await;
    r.expect("modify ack");
    let body = logged.lock().unwrap()[0].clone();
    assert_eq!(body["trigger_price"], "1540.50");
    assert_eq!(body["validity"], "IOC");
}

#[tokio::test]
async fn modify_zero_trigger_sends_none_and_missing_validity_refused() {
    let (r, logged) = run_modify(json!({"trigger_price": 0, "validity": "DAY"})).await;
    r.expect("modify ack");
    assert!(logged.lock().unwrap()[0].get("trigger_price").is_none());

    let (r, logged) = run_modify(json!({})).await;
    assert!(matches!(r, Err(BrokerError::InvalidRequest(_))));
    assert!(logged.lock().unwrap().is_empty());
}
