//! `placeOrder` payload tests: exact 2-scale decimal strings on the wire,
//! idempotent wire `OrderTag` encoding, and no floating point anywhere.
//!
//! Prices / triggers are asserted as exact strings (e.g. `"1450.50"`), the
//! quantity is a u32, and the `ordertype` / `transactiontype` / `producttype`
//! / `duration` / `symboltoken` / `tag` legs follow the SmartAPI contract.

use uuid::Uuid;

use tantra_core::{
    Exchange, InstrumentId, OrderRequest, OrderSide, OrderType, Price, Quantity, TimeInForce,
};
use tantra_exec_angelone::build_order_payload;
use tantra_exec_core::Product;
use tantra_exec_core::tag::{ANGELONE_TAG_MAX_LEN, DecodedOrderTag, OrderTag};

fn request(order_type: OrderType) -> OrderRequest {
    let instrument = InstrumentId::try_new(Exchange::Nse, "RELIANCE")
        .unwrap()
        .with_token("2885".to_string());
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        instrument,
        OrderSide::Buy,
        order_type,
        Quantity::from_u64(25),
        "ALGO-1".to_string(),
    )
}

#[test]
fn market_order_payload() {
    let cid = Uuid::parse_str("01234567-89ab-4cde-8123-456789abcdef").unwrap();
    let instrument = InstrumentId::try_new(Exchange::Nse, "RELIANCE")
        .unwrap()
        .with_token("2885".to_string());
    let req = OrderRequest::with_id(
        cid,
        instrument,
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(25),
        "ALGO-1",
    );
    let payload = build_order_payload(&req).unwrap();
    assert_eq!(payload["variety"], "NORMAL");
    assert_eq!(payload["tradingsymbol"], "RELIANCE");
    assert_eq!(payload["symboltoken"], "2885");
    assert_eq!(payload["exchange"], "NSE");
    assert_eq!(payload["transactiontype"], "BUY");
    assert_eq!(payload["ordertype"], "MARKET");
    assert_eq!(payload["producttype"], "DELIVERY");
    assert_eq!(payload["quantity"], 25);
    assert_eq!(payload["price"], "0.00");
    assert_eq!(payload["triggerprice"], "0.00");
    assert_eq!(payload["disclosedquantity"], "0");
    assert_eq!(payload["duration"], "DAY");

    // Golden vector: 20-char compact Base32 correlation tag from client_order_id.
    let expected_tag = OrderTag::from_request(&req).wire_tag_20();
    assert_eq!(expected_tag, "AERUKZ4JVNGN5AJDIVTQ");
    let wire_tag = payload["tag"].as_str().unwrap();
    assert_eq!(wire_tag, expected_tag);
    assert!(wire_tag.len() <= ANGELONE_TAG_MAX_LEN);
    assert!(DecodedOrderTag::decode(wire_tag).unwrap().matches(cid));
}

#[test]
fn limit_order_payload_exact_price() {
    let order = request(OrderType::Limit(Price::from_rupees("1450.50").unwrap()));
    let payload = build_order_payload(&order).unwrap();
    assert_eq!(payload["ordertype"], "LIMIT");
    // Exact 2-scale decimal string — never a float.
    assert_eq!(payload["price"], "1450.50");
    assert_eq!(payload["triggerprice"], "0.00");
}

#[test]
fn stop_loss_payload_exact_trigger() {
    let order = request(OrderType::StopLoss(Price::from_rupees("1440.25").unwrap()));
    let payload = build_order_payload(&order.clone().with_product(Product::Intraday)).unwrap();
    assert_eq!(payload["ordertype"], "STOPLOSS_MARKET");
    assert_eq!(payload["price"], "0.00");
    assert_eq!(payload["triggerprice"], "1440.25");
    assert_eq!(payload["producttype"], "INTRADAY");
}

#[test]
fn stop_limit_payload_exact_trigger_and_limit() {
    let order = request(OrderType::StopLimit {
        trigger: Price::from_rupees("1440.25").unwrap(),
        limit: Price::from_rupees("1451.00").unwrap(),
    });
    let payload = build_order_payload(&order).unwrap();
    assert_eq!(payload["ordertype"], "STOPLOSS_LIMIT");
    assert_eq!(payload["price"], "1451.00");
    assert_eq!(payload["triggerprice"], "1440.25");
}

#[test]
fn sell_side_and_ioc_duration() {
    let mut order = request(OrderType::Limit(Price::from_rupees("100.00").unwrap()));
    order.side = OrderSide::Sell;
    order.tif = TimeInForce::Ioc;
    let payload = build_order_payload(&order.clone().with_product(Product::Mtf)).unwrap();
    assert_eq!(payload["transactiontype"], "SELL");
    assert_eq!(payload["duration"], "IOC");
    assert_eq!(payload["producttype"], "MARGIN");
}

#[test]
fn symboltoken_falls_back_to_symbol_and_always_tags_client_order_id() {
    let instrument = InstrumentId::try_new(Exchange::Nfo, "NIFTY24DEC24000CE").unwrap();
    let order = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(2),
        instrument,
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(50),
        "ALGO-FALLBACK",
    );
    let cid = order.client_order_id.as_uuid();
    let payload = build_order_payload(&order).unwrap();
    assert_eq!(payload["symboltoken"], "NIFTY24DEC24000CE");
    // Carries client_order_id tag for idempotent reconciliation.
    let wire_tag = payload.get("tag").and_then(|v| v.as_str()).unwrap();
    assert!(DecodedOrderTag::decode(wire_tag).unwrap().matches(cid));
}

#[test]
fn order_product_selects_the_wire_code_and_unsupported_is_refused() {
    // Core plan 0009: the order's own product is sent; no substitution.
    let base = request(OrderType::Market);
    let sent = build_order_payload(&base.clone().with_product(Product::Intraday)).unwrap();
    assert_eq!(sent["producttype"], "INTRADAY");
    let err = build_order_payload(&base.with_product(Product::CoverOrder)).unwrap_err();
    assert!(
        !matches!(err, tantra_exec_core::BrokerError::Transport(_)),
        "{err:?}"
    );
}
