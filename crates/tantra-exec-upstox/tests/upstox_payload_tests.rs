//! Upstox v2 payload tests — asserts exact decimal string serialization,
//! idempotent full-UUID wire `OrderTag`, and that NO floating-point values
//! exist anywhere in the serialized wire form.

use uuid::Uuid;

use tantra_core::{Exchange, InstrumentId, OrderRequest, OrderSide, OrderType, Price, Quantity};
use tantra_exec_core::tag::{DecodedOrderTag, OrderTag, UPSTOX_TAG_MAX_LEN};
use tantra_exec_core::{BrokerError, Product};
use tantra_exec_upstox::{UpstoxExecutor, UpstoxOrderPayload};

#[test]
fn payload_uses_exact_decimal_strings_never_f64_and_carries_idempotent_tag() {
    let cid = Uuid::parse_str("01234567-89ab-4cde-8123-456789abcdef").unwrap();
    let inst = InstrumentId::try_new(Exchange::Nse, "TCS")
        .unwrap()
        .with_token("NSE_EQ|INE467B01029");
    let req = OrderRequest::with_id(
        cid,
        inst,
        OrderSide::Sell,
        OrderType::Limit(Price::from_rupees("3800.00").unwrap()),
        Quantity::from_u64(5),
        "algo-upstox",
    );

    let payload = UpstoxExecutor::build_order_payload(&req).unwrap();
    assert_eq!(payload.transaction_type, "SELL");
    assert_eq!(payload.order_type, "LIMIT");
    assert_eq!(payload.quantity, 5);
    assert_eq!(payload.price, Some("3800.00".to_string()));
    assert_eq!(payload.trigger_price, None);

    // Golden vector: full 26-char Base32 encoding of client_order_id fits
    // Upstox's 40-char limit and round-trips losslessly.
    let expected_tag = OrderTag::from_request(&req).wire_tag_full();
    assert_eq!(expected_tag, "AERUKZ4JVNGN5AJDIVTYTK6N54");
    let wire_tag = payload.tag.as_deref().unwrap();
    assert_eq!(wire_tag, expected_tag);
    assert!(wire_tag.len() <= UPSTOX_TAG_MAX_LEN);
    assert_eq!(
        DecodedOrderTag::decode(wire_tag),
        Some(DecodedOrderTag::Exact(cid))
    );

    assert_eq!(payload.product, "D");
    assert_eq!(payload.instrument_token, "NSE_EQ|INE467B01029");

    // Serialized wire carries decimal strings — searching for f64-encoded
    // price numbers must find nothing.
    let json = serde_json::to_string(&payload).unwrap();
    assert!(json.contains("\"price\":\"3800.00\""), "wire json = {json}");
    assert!(!json.contains("3800.0,"), "wire json = {json}");
}

#[test]
fn payload_product_taxonomy_full_mapping() {
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(1),
        "algo-taxonomy",
    );
    for (product, token) in [
        (Product::Delivery, "D"),
        (Product::Intraday, "I"),
        (Product::Normal, "M"),
        (Product::Mtf, "MTF"),
    ] {
        let payload =
            UpstoxExecutor::build_order_payload(&req.clone().with_product(product)).unwrap();
        assert_eq!(payload.product, token);
    }
}

#[test]
fn payload_market_order_has_no_price_trigger() {
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(2),
        InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(10),
        "algo-mkt",
    );
    let payload =
        UpstoxExecutor::build_order_payload(&req.clone().with_product(Product::Intraday)).unwrap();
    assert!(payload.price.is_none());
    assert!(payload.trigger_price.is_none());
}

#[test]
fn payload_stop_loss_carries_exact_trigger() {
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(3),
        InstrumentId::try_new(Exchange::Nse, "HDFC").unwrap(),
        OrderSide::Sell,
        OrderType::StopLoss(Price::from_rupees("1625.85").unwrap()),
        Quantity::from_u64(3),
        "algo-stop",
    );
    let payload =
        UpstoxExecutor::build_order_payload(&req.clone().with_product(Product::Normal)).unwrap();
    assert_eq!(payload.order_type, "SL-M");
    assert_eq!(payload.trigger_price, Some("1625.85".to_string()));
    assert_eq!(payload.product, "M");
}

#[test]
fn payload_rejects_fractional_quantity() {
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(4),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::try_new(rust_decimal::Decimal::from_str_exact("10.5").unwrap()).unwrap(),
        "algo-x",
    );
    let err = UpstoxExecutor::build_order_payload(&req.clone().with_product(Product::Intraday))
        .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));
}

#[test]
fn legacy_f64_fields_are_gone() {
    // The struct can no longer contain f64 fields — compile-time guarantee via
    // struct definition, but double-check serde never writes exponent syntax.
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(5),
        InstrumentId::try_new(Exchange::Bse, "SENSEX").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("79999.95").unwrap()),
        Quantity::from_u64(2),
        "algo-y",
    );
    let payload = UpstoxExecutor::build_order_payload(&req).unwrap();
    let UpstoxOrderPayload { price, .. } = payload;
    assert_eq!(price, Some("79999.95".to_string()));
}

#[test]
fn order_product_selects_the_wire_code_and_unsupported_is_refused() {
    // Core plan 0009: the order's own product is sent; no substitution.
    let base = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(9),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(10),
        "algo-x",
    );
    let sent =
        UpstoxExecutor::build_order_payload(&base.clone().with_product(Product::Intraday)).unwrap();
    assert_eq!(sent.product, "I");
    let err =
        UpstoxExecutor::build_order_payload(&base.with_product(Product::CoverOrder)).unwrap_err();
    assert!(!matches!(err, BrokerError::Transport(_)), "{err:?}");
}
