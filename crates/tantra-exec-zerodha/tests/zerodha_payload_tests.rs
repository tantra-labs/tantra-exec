//! Zerodha Kite Connect v3 payload construction tests (exact decimals,
//! canonical product taxonomy, idempotent wire `OrderTag` encoding, health-check parsing).

use uuid::Uuid;

use tantra_core::{Exchange, InstrumentId, OrderRequest, OrderSide, OrderType, Price, Quantity};
use tantra_exec_core::tag::{DecodedOrderTag, KITE_TAG_MAX_LEN, OrderTag};
use tantra_exec_core::{BrokerError, Product};
use tantra_exec_zerodha::ZerodhaExecutor;

#[test]
fn payload_construction_is_exact_decimal_and_carries_idempotent_tag() {
    let cid = Uuid::parse_str("01234567-89ab-4cde-8123-456789abcdef").unwrap();
    let inst = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();
    let req = OrderRequest::with_id(
        cid,
        inst,
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("2500.5").unwrap()),
        Quantity::from_u64(10),
        "algo-alpha",
    );

    let payload = ZerodhaExecutor::build_order_payload(&req).unwrap();
    assert_eq!(payload.get("tradingsymbol").unwrap(), "RELIANCE");
    assert_eq!(payload.get("exchange").unwrap(), "NSE");
    assert_eq!(payload.get("transaction_type").unwrap(), "BUY");
    assert_eq!(payload.get("order_type").unwrap(), "LIMIT");
    // Kite wire price carries explicit 2-decimal scale deterministically.
    assert_eq!(payload.get("price").unwrap(), "2500.50");
    assert_eq!(payload.get("quantity").unwrap(), "10");
    assert_eq!(payload.get("product").unwrap(), "CNC");

    // Golden vector: Kite tag is the 20-char Base32 encoding of client_order_id.
    let expected_tag = OrderTag::from_request(&req).wire_tag_20();
    assert_eq!(expected_tag, "AERUKZ4JVNGN5AJDIVTQ");
    let wire_tag = payload.get("tag").unwrap();
    assert_eq!(wire_tag, &expected_tag);
    assert!(wire_tag.len() <= KITE_TAG_MAX_LEN);
    assert!(DecodedOrderTag::decode(wire_tag).unwrap().matches(cid));
}

#[test]
fn payload_products_map_all_taxonomy_variants() {
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(1),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Sell,
        OrderType::Market,
        Quantity::from_u64(1),
        "algo-taxonomy",
    );
    for (product, token) in [
        (Product::Delivery, "CNC"),
        (Product::Intraday, "MIS"),
        (Product::Normal, "NRML"),
        (Product::Mtf, "MTF"),
    ] {
        let payload =
            ZerodhaExecutor::build_order_payload(&req.clone().with_product(product)).unwrap();
        assert_eq!(payload.get("product").unwrap(), token);
    }
}

#[test]
fn payload_rejects_fractional_and_misaligned_values() {
    // Fractional quantity
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(2),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::try_new(rust_decimal::Decimal::from_str_exact("10.5").unwrap()).unwrap(),
        "algo-x",
    );
    let err = ZerodhaExecutor::build_order_payload(&req.clone().with_product(Product::Intraday))
        .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));

    // Tick-misaligned limit price must be refused, never rounded silently.
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(3),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("2500.517").unwrap()),
        Quantity::from_u64(10),
        "algo-x",
    );
    let err = ZerodhaExecutor::build_order_payload(&req).unwrap_err();
    assert!(err.to_string().contains("tick misalignment"));
}

#[test]
fn stop_limit_payload_carries_both_prices() {
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(4),
        InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
        OrderSide::Sell,
        OrderType::StopLimit {
            trigger: Price::from_rupees("1500").unwrap(),
            limit: Price::from_rupees("1499.25").unwrap(),
        },
        Quantity::from_u64(100),
        "algo-stop",
    );
    let payload =
        ZerodhaExecutor::build_order_payload(&req.clone().with_product(Product::Intraday)).unwrap();
    assert_eq!(payload.get("order_type").unwrap(), "SL");
    assert_eq!(payload.get("price").unwrap(), "1499.25");
    assert_eq!(payload.get("trigger_price").unwrap(), "1500.00");
    assert_eq!(payload.get("transaction_type").unwrap(), "SELL");
}

#[test]
fn adapter_name_is_zerodha() {
    use tantra_exec_core::BrokerExecutor;
    let exec = ZerodhaExecutor::new("key", "token");
    assert_eq!(exec.name(), "zerodha");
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
    let sent = ZerodhaExecutor::build_order_payload(&base.clone().with_product(Product::Intraday))
        .unwrap();
    assert_eq!(sent.get("product").unwrap(), "MIS");
    let err =
        ZerodhaExecutor::build_order_payload(&base.with_product(Product::CoverOrder)).unwrap_err();
    assert!(!matches!(err, BrokerError::Transport(_)), "{err:?}");
}
