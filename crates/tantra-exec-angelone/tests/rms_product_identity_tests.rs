//! Gap 0022 item 2: getRMS object decode, MARGIN product token, configured
//! network-identity headers, and empty-200 `placeOrder` reconciliation.

use std::sync::Arc;

use axum::Router;
use axum::http::HeaderMap;
use chrono::Utc;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use tantra_core::{Exchange, InstrumentId, OrderRequest, OrderSide, OrderType, Price, Quantity};
use tantra_exec_angelone::mapping::{outbound_product, try_product};
use tantra_exec_angelone::{AngelOneExecutor, AngelOneNetworkIdentity};
use tantra_exec_auth::tokens::SessionTokens;
use tantra_exec_core::tag::OrderTag;
use tantra_exec_core::{BrokerError, BrokerExecutor, Product};

const RMS: &str = "/rest/secure/angelbroking/user/v1/getRMS";
const PLACE: &str = "/rest/secure/angelbroking/order/v1/placeOrder";
const BOOK: &str = "/rest/secure/angelbroking/order/v1/getOrderBook";

fn identity() -> AngelOneNetworkIdentity {
    AngelOneNetworkIdentity::parse("192.0.2.10", "192.0.2.10", "02:00:00:00:00:01").unwrap()
}

fn executor(base_url: &str) -> AngelOneExecutor {
    let now = Utc::now();
    let tokens = SessionTokens {
        access_token: "jwt.access.token".into(),
        refresh_token: None,
        feed_token: None,
        issued_at: now,
        expires_at: now + chrono::Duration::hours(6),
    };
    AngelOneExecutor::new("client123", "api-key-1", &tokens, identity()).with_base_url(base_url)
}

fn envelope(data: serde_json::Value) -> serde_json::Value {
    serde_json::json!({"status": true, "message": "SUCCESS", "errorcode": "0", "data": data})
}

async fn serve(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{address}")
}

fn sample_order() -> OrderRequest {
    let instrument = InstrumentId::try_new(Exchange::Nse, "RELIANCE")
        .unwrap()
        .with_token("2885".to_string());
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(7),
        instrument,
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("1450.50").unwrap()),
        Quantity::from_u64(25),
        "ALGO-1".to_string(),
    )
}

fn rms_server(data: serde_json::Value) -> Router {
    Router::new().route(
        RMS,
        axum::routing::get(move || {
            let data = data.clone();
            async move { axum::response::Json(envelope(data)) }
        }),
    )
}

#[tokio::test]
async fn rms_object_is_parsed_including_collateral() {
    let base = serve(rms_server(serde_json::json!({
        "net": "1000.00", "availablecash": "250000.50", "collateral": "5000.25",
        "utiliseddebits": "75000.00", "utilisedspan": "1.00", "m2munrealized": "0.00"
    })))
    .await;
    let m = executor(&base).fetch_margins().await.unwrap();
    assert_eq!(m.available_cash.amount().to_string(), "250000.50");
    assert_eq!(m.used_margin.amount().to_string(), "75000.00");
    assert_eq!(m.collateral.amount().to_string(), "5000.25");
}

#[tokio::test]
async fn rms_non_object_data_is_a_typed_error_not_zero() {
    for data in [
        serde_json::json!([{"availablecash": "1"}]),
        serde_json::Value::Null,
    ] {
        let base = serve(rms_server(data)).await;
        let err = executor(&base).fetch_margins().await.unwrap_err();
        assert!(matches!(err, BrokerError::Transport(_)), "got {err:?}");
    }
}

#[test]
fn margin_token_maps_to_mtf_both_directions() {
    assert_eq!(try_product("MARGIN").unwrap(), Product::Mtf);
    assert_eq!(try_product("MTF").unwrap(), Product::Mtf, "inbound alias");
    assert_eq!(outbound_product(Product::Mtf).unwrap(), "MARGIN");
    assert_eq!(try_product("CARRYFORWARD").unwrap(), Product::Normal);
}

#[tokio::test]
async fn requests_carry_the_configured_network_identity() {
    let seen: Arc<Mutex<Vec<HeaderMap>>> = Arc::default();
    let seen_route = seen.clone();
    let app = Router::new().route(
        RMS,
        axum::routing::get(move |headers: HeaderMap| {
            let seen = seen_route.clone();
            async move {
                seen.lock().await.push(headers);
                axum::response::Json(envelope(serde_json::json!({"availablecash": "1"})))
            }
        }),
    );
    let base = serve(app).await;
    executor(&base).fetch_margins().await.unwrap();
    let headers = seen.lock().await;
    let h = &headers[0];
    assert_eq!(h["x-clientlocalip"], "192.0.2.10");
    assert_eq!(h["x-clientpublicip"], "192.0.2.10");
    assert_eq!(h["x-macaddress"], "02:00:00:00:00:01");
}

#[test]
fn identity_validator_rejects_placeholders() {
    let mac = "02:00:00:00:00:01";
    assert!(AngelOneNetworkIdentity::parse("127.0.0.1", "192.0.2.10", mac).is_err());
    assert!(AngelOneNetworkIdentity::parse("192.0.2.10", "127.0.0.1", mac).is_err());
    assert!(AngelOneNetworkIdentity::parse("0.0.0.0", "192.0.2.10", mac).is_err());
    assert!(AngelOneNetworkIdentity::parse("192.0.2.10", "::", mac).is_err());
    assert!(
        AngelOneNetworkIdentity::parse("192.0.2.10", "192.0.2.11", "00:00:00:00:00:00").is_err()
    );
    assert!(AngelOneNetworkIdentity::parse("192.0.2.10", "192.0.2.11", "not-a-mac").is_err());
    assert!(AngelOneNetworkIdentity::parse("192.0.2.10", "192.0.2.11", mac).is_ok());
}

#[test]
fn identity_from_lookup_names_the_missing_variable() {
    let err = AngelOneNetworkIdentity::from_lookup(|name| match name {
        "TANTRA_ANGELONE_LOCAL_IP" => Some("192.0.2.10".into()),
        "TANTRA_ANGELONE_PUBLIC_IP" => Some("192.0.2.11".into()),
        _ => None,
    })
    .unwrap_err();
    assert!(err.to_string().contains("TANTRA_ANGELONE_MAC"), "{err}");
}

/// Router whose placeOrder answers an empty HTTP 200 and whose order book
/// returns `book`; records the posted body.
fn empty_place_server(
    book: serde_json::Value,
    posted: Arc<Mutex<Vec<serde_json::Value>>>,
) -> Router {
    Router::new()
        .route(
            PLACE,
            axum::routing::post(move |body: axum::body::Bytes| {
                let posted = posted.clone();
                async move {
                    if let Ok(v) = serde_json::from_slice(&body) {
                        posted.lock().await.push(v);
                    }
                    ""
                }
            }),
        )
        .route(
            BOOK,
            axum::routing::get(move || {
                let book = book.clone();
                async move { axum::response::Json(envelope(book)) }
            }),
        )
}

fn book_row(order_id: &str, tag: &str) -> serde_json::Value {
    serde_json::json!({
        "orderid": order_id, "tradingsymbol": "RELIANCE", "symboltoken": "2885",
        "exchange": "NSE", "transactiontype": "BUY", "ordertype": "LIMIT",
        "producttype": "DELIVERY", "quantity": "25", "price": "1450.50",
        "triggerprice": "0.00", "filledquantity": "0", "averageprice": "0.00",
        "status": "open", "orderentertime": "2024-02-21T09:20:00 IST", "ordertag": tag
    })
}

#[tokio::test]
async fn empty_200_place_order_is_reconciled_via_ordertag() {
    let req = sample_order();
    let tag = OrderTag::from_request(&req).wire_tag_20();
    assert!(tag.len() <= 20);
    let posted: Arc<Mutex<Vec<serde_json::Value>>> = Arc::default();
    let base = serve(empty_place_server(
        serde_json::json!([book_row("111", "OTHER"), book_row("260223110000009", &tag)]),
        posted.clone(),
    ))
    .await;
    let ack = executor(&base).place_order(req).await.unwrap();
    assert_eq!(ack.order_id, "260223110000009");
    assert_eq!(posted.lock().await[0]["ordertag"], tag);
}

#[tokio::test]
async fn empty_200_place_order_unresolved_is_outcome_unknown() {
    let posted: Arc<Mutex<Vec<serde_json::Value>>> = Arc::default();
    let base = serve(empty_place_server(
        serde_json::json!([book_row("111", "OTHER")]),
        posted.clone(),
    ))
    .await;
    let err = executor(&base)
        .place_order(sample_order())
        .await
        .unwrap_err();
    assert!(
        matches!(err, BrokerError::OutcomeUnknown { .. }),
        "got {err:?}"
    );
    assert_eq!(posted.lock().await.len(), 1, "no blind retry");
}
