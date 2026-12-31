//! Plan 0006 Phase 1 step 1: every `ModifyRequest` field the Kite modify
//! route supports reaches the wire; unsupported fields are refused.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, State};
use axum::routing::put;
use axum::{Form, Json, Router};
use serde_json::json;

use tantra_core::{
    AlgoId, Exchange, InstrumentId, ModifyRequest, OrderLeg, OrderType, OrderVariety, Price,
    Quantity, TimeInForce, VenueOrderId,
};
use tantra_exec_core::{BrokerError, BrokerExecutor};
use tantra_exec_zerodha::ZerodhaExecutor;

type Logged = Arc<Mutex<Vec<(String, HashMap<String, String>)>>>;

async fn spawn_mock() -> (Logged, String) {
    let logged: Logged = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/orders/:variety/:id",
            put(
                |State(log): State<Logged>,
                 Path((v, id)): Path<(String, String)>,
                 Form(form): Form<HashMap<String, String>>| async move {
                    log.lock().unwrap().push((format!("{v}/{id}"), form));
                    Json(json!({"status":"success","data":{"order_id": id}}))
                },
            ),
        )
        .with_state(logged.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (logged, format!("http://{addr}"))
}

fn base_request() -> ModifyRequest {
    let mut req = ModifyRequest::new(
        InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap(),
        AlgoId::new("algo"),
    );
    req.order_id = Some(VenueOrderId::new("A1"));
    req.variety = Some(OrderVariety::Regular);
    req
}

fn rupees(s: &str) -> Price {
    Price::from_rupees(s).unwrap()
}

#[tokio::test]
async fn trigger_order_type_disclosed_and_ttl_reach_the_wire() {
    let (logged, base) = spawn_mock().await;
    let ex = ZerodhaExecutor::with_base_url("k", "t", &base);
    let mut req = base_request();
    req.new_order_type = Some(OrderType::StopLimit {
        trigger: rupees("99.00"),
        limit: rupees("98.50"),
    });
    req.new_qty = Some(Quantity::from_u64(20));
    req.new_disclosed_qty = Some(Quantity::from_u64(5));
    req.new_tif = Some(TimeInForce::Ttl { minutes: 15 });
    ex.modify_order(&req).await.expect("modify");
    // Explicit fields override the order-type embedded legs.
    let mut req2 = base_request();
    req2.new_price = Some(rupees("98.00"));
    req2.new_trigger_price = Some(rupees("97.50"));
    ex.modify_order(&req2).await.expect("modify");

    let log = logged.lock().unwrap();
    let (route, form) = &log[0];
    assert_eq!(route, "regular/A1");
    assert_eq!(form["order_type"], "SL");
    assert_eq!(form["trigger_price"], "99.00");
    assert_eq!(form["price"], "98.50");
    assert_eq!(form["quantity"], "20");
    assert_eq!(form["disclosed_quantity"], "5");
    assert_eq!(form["validity"], "TTL");
    assert_eq!(form["validity_ttl"], "15");
    let (_, form2) = &log[1];
    assert_eq!(form2["price"], "98.00");
    assert_eq!(form2["trigger_price"], "97.50");
    assert!(!form2.contains_key("order_type"));
}

#[tokio::test]
async fn unsupported_fields_are_refused_not_dropped() {
    let (logged, base) = spawn_mock().await;
    let ex = ZerodhaExecutor::with_base_url("k", "t", &base);

    let mut leg = base_request();
    leg.new_price = Some(rupees("98.00"));
    leg.leg = Some(OrderLeg::StopLoss);
    let err = ex.modify_order(&leg).await.unwrap_err();
    assert!(
        matches!(&err, BrokerError::InvalidRequest(m) if m.contains("leg")),
        "{err:?}"
    );

    let mut gtc = base_request();
    gtc.new_tif = Some(TimeInForce::Gtc);
    let err = ex.modify_order(&gtc).await.unwrap_err();
    assert!(
        matches!(&err, BrokerError::InvalidRequest(m) if m.contains("validity_ttl")),
        "{err:?}"
    );

    let empty = base_request();
    let err = ex.modify_order(&empty).await.unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");

    assert!(logged.lock().unwrap().is_empty(), "nothing sent");
}
