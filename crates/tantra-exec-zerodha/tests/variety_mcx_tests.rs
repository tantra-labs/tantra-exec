//! Gap 0022: Kite order-variety routing, MCX lot conversion, strict exchanges, VWAP fills.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, State};
use axum::routing::{get, post, put};
use axum::{Form, Json, Router};
use serde_json::{Value, json};

use tantra_core::{
    Exchange, InstrumentId, OrderRequest, OrderSide, OrderType, OrderVariety, Price, Quantity,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, IcebergOrderExecutor, InstrumentSpec,
    Product,
};
use tantra_exec_zerodha::{ZerodhaExecutor, decode_postback_payload, postback_checksum};

type Logged = Arc<Mutex<Vec<(String, Value)>>>;

async fn spawn_mock(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn request(exchange: Exchange, symbol: &str, qty: u64, variety: OrderVariety) -> OrderRequest {
    let mut req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(7),
        InstrumentId::try_new(exchange, symbol).unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("100.5").unwrap()),
        Quantity::from_u64(qty),
        "algo",
    )
    .with_product(Product::Intraday);
    req.variety = variety;
    req
}

fn book_row(id: &str, variety: &str) -> Value {
    json!({"order_id": id, "exchange": "NSE", "tradingsymbol": "SBIN",
        "transaction_type": "BUY", "status": "OPEN", "product": "MIS",
        "order_type": "LIMIT", "variety": variety, "quantity": 1})
}

async fn place_mock() -> (Logged, String) {
    let logged: Logged = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/orders/:variety",
            post(
                |State(log): State<Logged>,
                 Path(variety): Path<String>,
                 Form(form): Form<HashMap<String, String>>| async move {
                    log.lock().unwrap().push((variety, json!(form)));
                    Json(json!({"status":"success","data":{"order_id":"1"}}))
                },
            ),
        )
        .with_state(logged.clone());
    (logged, spawn_mock(app).await)
}

#[tokio::test]
async fn place_routes_by_variety_and_rejects_unsupported() {
    let (logged, base) = place_mock().await;
    let ex = ZerodhaExecutor::with_base_url("k", "t", &base);
    for (v, token) in [
        (OrderVariety::Regular, "regular"),
        (OrderVariety::Amo, "amo"),
        (OrderVariety::Cover, "co"),
        (OrderVariety::Iceberg, "iceberg"),
        (OrderVariety::Auction, "auction"),
    ] {
        ex.place_order(request(Exchange::Nse, "SBIN", 10, v))
            .await
            .expect("ack");
        assert_eq!(logged.lock().unwrap().last().unwrap().0, token);
    }
    let before = logged.lock().unwrap().len();
    for v in [OrderVariety::SuperBracket, OrderVariety::ForeverGtt] {
        let err = ex
            .place_order(request(Exchange::Nse, "SBIN", 10, v))
            .await
            .unwrap_err();
        assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
    }
    assert_eq!(logged.lock().unwrap().len(), before, "nothing sent");
}

#[tokio::test]
async fn modify_and_cancel_use_the_books_variety() {
    let logged: Logged = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/orders",
            get(|| async {
                Json(json!({"status":"success","data":[book_row("A1","amo"), book_row("C1","co")]}))
            }),
        )
        .route(
            "/orders/:variety/:id",
            put(
                |State(log): State<Logged>,
                 Path((v, id)): Path<(String, String)>,
                 Form(_f): Form<HashMap<String, String>>| async move {
                    log.lock().unwrap().push((format!("PUT {v}"), json!(id)));
                    Json(json!({"status":"success","data":{"order_id": id}}))
                },
            )
            .delete(
                |State(log): State<Logged>, Path((v, id)): Path<(String, String)>| async move {
                    log.lock().unwrap().push((format!("DELETE {v}"), json!(id)));
                    Json(json!({"status":"success","data":{"order_id": id}}))
                },
            ),
        )
        .with_state(logged.clone());
    let base = spawn_mock(app).await;
    let ex = ZerodhaExecutor::with_base_url("k", "t", &base);
    ex.modify_order(&tantra_exec_core::modify_by_order_id(
        tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
        tantra_core::AlgoId::new("algo"),
        "A1",
        Some(Price::from_rupees("99.5").unwrap()),
        None,
    ))
    .await
    .expect("modify");
    ex.cancel_order(&tantra_exec_core::cancel_by_order_id(
        tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
        "C1",
    ))
    .await
    .expect("cancel");
    let err = ex
        .cancel_order(&tantra_exec_core::cancel_by_order_id(
            tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap(),
            "ZZ",
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::OrderNotFound(_)), "{err:?}");
    let log = logged.lock().unwrap();
    assert_eq!(log[0].0, "PUT amo");
    assert_eq!(log[1].0, "DELETE co");
    assert_eq!(log.len(), 2);
}

#[tokio::test]
async fn mcx_quantity_is_lots_and_requires_registered_lot_size() {
    let (logged, base) = place_mock().await;
    let inst = InstrumentId::try_new(Exchange::Mcx, "CRUDEOIL24JANFUT").unwrap();
    let bare = ZerodhaExecutor::with_base_url("k", "t", &base);
    let err = bare
        .place_order(request(
            Exchange::Mcx,
            "CRUDEOIL24JANFUT",
            200,
            OrderVariety::Regular,
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
    assert!(logged.lock().unwrap().is_empty());

    let spec = InstrumentSpec::new("0.05".parse().unwrap(), 100).unwrap();
    let ex = ZerodhaExecutor::with_base_url("k", "t", &base).with_instrument_spec(inst, spec);
    ex.place_order(request(
        Exchange::Mcx,
        "CRUDEOIL24JANFUT",
        200,
        OrderVariety::Regular,
    ))
    .await
    .expect("ack");
    assert_eq!(logged.lock().unwrap()[0].1["quantity"], "2");
    let err = ex
        .place_order(request(
            Exchange::Mcx,
            "CRUDEOIL24JANFUT",
            150,
            OrderVariety::Regular,
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
}

#[tokio::test]
async fn mcx_iceberg_is_refused_before_any_wire_call() {
    // The iceberg path has no units->lots conversion; sending units as Kite MCX lots would
    // oversize the order by the lot multiple, so it must fail closed (gap 0022).
    let (logged, base) = place_mock().await;
    let inst = InstrumentId::try_new(Exchange::Mcx, "CRUDEOIL24JANFUT").unwrap();
    let spec = InstrumentSpec::new("0.05".parse().unwrap(), 100).unwrap();
    let ex = ZerodhaExecutor::with_base_url("k", "t", &base).with_instrument_spec(inst, spec);
    let parent = request(
        Exchange::Mcx,
        "CRUDEOIL24JANFUT",
        1000,
        OrderVariety::Iceberg,
    );
    let err = ex
        .place_iceberg_order(parent, Quantity::try_new(200u32.into()).unwrap())
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
    assert!(logged.lock().unwrap().is_empty());
}

fn postback(filled: i64, avg: f64, status: &str) -> Value {
    json!({
        "checksum": postback_checksum("S", "O1", "2022-03-03 09:24:25"),
        "order_id": "O1", "status": status,
        "order_timestamp": "2022-03-03 09:24:25",
        "exchange": "NFO", "tradingsymbol": "NIFTY24JANFUT",
        "order_type": "MARKET", "transaction_type": "BUY", "product": "NRML",
        "quantity": 100, "price": 0, "average_price": avg,
        "filled_quantity": filled,
        "tag": tantra_exec_core::OrderTag::encode_uuid_full(tantra_core::uuid::Uuid::from_u128(1)),
    })
}

#[test]
fn postback_partial_fills_carry_incremental_vwap_and_nfo_exchange() {
    let mut fills = HashMap::new();
    // 40 @ 100, then cumulative 100 @ 101 => the 60 new units cost 101.6667 avg.
    let a = decode_postback_payload(&postback(40, 100.0, "UPDATE"), "S", &mut fills, None).unwrap();
    let b =
        decode_postback_payload(&postback(100, 101.0, "COMPLETE"), "S", &mut fills, None).unwrap();
    let price = |e: &BrokerExecutionEvent| match e {
        BrokerExecutionEvent::Fill(f) => {
            (f.price.value(), f.quantity.value(), f.instrument.exchange())
        }
        o => panic!("{o:?}"),
    };
    let (p1, q1, ex1) = price(&a[0]);
    let (p2, q2, _) = price(&b[0]);
    assert_eq!(p1, "100".parse().unwrap());
    assert_eq!(q1.to_string(), "40");
    assert_eq!(ex1, Exchange::Nfo);
    assert_eq!(q2.to_string(), "60");
    // (100*101 - 40*100) / 60 = 6100/60
    assert!(
        p2 > "101.66".parse().unwrap() && p2 < "101.67".parse().unwrap(),
        "{p2}"
    );
}

#[test]
fn postback_unknown_exchange_is_dropped_not_rewritten() {
    let mut fills = HashMap::new();
    let mut pb = postback(10, 100.0, "UPDATE");
    pb["exchange"] = json!("XYZ");
    let events = decode_postback_payload(&pb, "S", &mut fills, None).unwrap();
    assert!(events.is_empty());
}
