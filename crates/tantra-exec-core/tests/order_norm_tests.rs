//! TDD tests for Gap 0011: `InstrumentSpec`, `ValidatedOrder`, tick rounding,
//! lot-multiple validation, and strict SEBI `algo_id` / wire tag rules.

use proptest::prelude::*;
use rust_decimal::Decimal;
use tantra_core::{
    Exchange, InstrumentId, OrderRequest, OrderSide, OrderType, Price, Quantity, TimeInForce,
};
use tantra_exec_core::order_norm::{
    ALGO_ID_MAX_LEN, InstrumentSpec, TickRounding, ValidatedOrder, normalize_order, round_to_tick,
    validate_algo_id, validate_lot, validate_order,
};
use tantra_exec_core::{BrokerError, BrokerExecutor, MockBrokerExecutor};

fn make_order(price: &str, qty: u64, algo_id: &str) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(42),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees(price).unwrap()),
        Quantity::from_u64(qty),
        algo_id,
    )
}

#[test]
fn instrument_spec_rejects_non_positive_tick_or_zero_lot() {
    assert!(InstrumentSpec::new(Decimal::ZERO, 1).is_err());
    assert!(InstrumentSpec::new(Decimal::from_str_exact("-0.05").unwrap(), 1).is_err());
    assert!(InstrumentSpec::new(Decimal::from_str_exact("0.05").unwrap(), 0).is_err());
    let spec = InstrumentSpec::nse_equity();
    assert_eq!(spec.tick_size, Decimal::from_str_exact("0.05").unwrap());
    assert_eq!(spec.lot_size, 1);
}

#[test]
fn validate_order_rejects_empty_whitespace_oversized_and_bad_charset_algo_id() {
    let spec = InstrumentSpec::nse_equity();

    // Empty algo_id
    let err = validate_order(make_order("2500.00", 1, ""), &spec).unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));

    // Whitespace algo_id
    let err = validate_order(make_order("2500.00", 1, "   "), &spec).unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));

    // Oversized algo_id (> ALGO_ID_MAX_LEN == 20)
    let long_algo = "A".repeat(ALGO_ID_MAX_LEN + 1);
    let err = validate_order(make_order("2500.00", 1, &long_algo), &spec).unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));

    // Non-ASCII / punctuation outside [A-Za-z0-9_-]
    let err = validate_algo_id("algo:bad/id!").unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));

    // Valid algo_id passes
    assert!(validate_algo_id("SEBI-ALGO_01").is_ok());
}

#[test]
fn validate_order_rejects_tick_misalignment_and_non_lot_multiples() {
    let nse_fno = InstrumentSpec::new(Decimal::from_str_exact("0.05").unwrap(), 25).unwrap();

    // Misaligned tick: 2500.02 is not a multiple of 0.05
    let err = validate_order(make_order("2500.02", 25, "algo-fno"), &nse_fno).unwrap_err();
    assert!(
        err.to_string().contains("tick"),
        "expected tick error, got {err}"
    );

    // Non-multiple of lot_size 25
    let err = validate_order(make_order("2500.05", 30, "algo-fno"), &nse_fno).unwrap_err();
    assert!(
        err.to_string().contains("lot"),
        "expected lot error, got {err}"
    );

    // Valid order produces ValidatedOrder
    let valid = validate_order(make_order("2500.05", 50, "algo-fno"), &nse_fno).unwrap();
    assert_eq!(valid.quantity_u32(), 50);
    assert_eq!(valid.spec(), &nse_fno);
    assert_eq!(valid.tag().algo_id, "algo-fno");
}

#[test]
fn currency_tick_0_0001_is_supported_and_tick_rounding_works() {
    let fx_spec = InstrumentSpec::currency_derivative();
    assert_eq!(
        fx_spec.tick_size,
        Decimal::from_str_exact("0.0001").unwrap()
    );

    let p = Price::from_rupees("84.1234").unwrap();
    let mut req = make_order("84.1234", 1, "algo-fx");
    req.instrument = InstrumentId::try_new(Exchange::Nse, "USDINR25JANFUT").unwrap();
    req.order_type = OrderType::Limit(p);
    let validated = validate_order(req, &fx_spec).unwrap();
    assert_eq!(
        validated.order_type.limit_price().unwrap().value(),
        Decimal::from_str_exact("84.1234").unwrap()
    );

    // Normalization rounds 2500.07 to 2500.05 (Nearest on 0.05 tick) and 2500.08 to 2500.10.
    assert_eq!(
        round_to_tick(
            Price::from_rupees("2500.07").unwrap(),
            Decimal::from_str_exact("0.05").unwrap(),
            TickRounding::Nearest
        )
        .unwrap()
        .value(),
        Decimal::from_str_exact("2500.05").unwrap()
    );
    assert_eq!(
        round_to_tick(
            Price::from_rupees("2500.08").unwrap(),
            Decimal::from_str_exact("0.05").unwrap(),
            TickRounding::Nearest
        )
        .unwrap()
        .value(),
        Decimal::from_str_exact("2500.10").unwrap()
    );
    assert_eq!(
        round_to_tick(
            Price::from_rupees("2500.08").unwrap(),
            Decimal::from_str_exact("0.05").unwrap(),
            TickRounding::Floor
        )
        .unwrap()
        .value(),
        Decimal::from_str_exact("2500.05").unwrap()
    );
    assert_eq!(
        round_to_tick(
            Price::from_rupees("2500.06").unwrap(),
            Decimal::from_str_exact("0.05").unwrap(),
            TickRounding::Ceil
        )
        .unwrap()
        .value(),
        Decimal::from_str_exact("2500.10").unwrap()
    );

    let normalized = normalize_order(
        make_order("2500.08", 1, "algo-norm"),
        &InstrumentSpec::nse_equity(),
        TickRounding::Nearest,
    )
    .unwrap();
    assert_eq!(
        normalized.order_type.limit_price().unwrap().value(),
        Decimal::from_str_exact("2500.10").unwrap()
    );
}

#[tokio::test]
async fn place_validated_order_routes_through_broker_executor() {
    let mock = MockBrokerExecutor::accept_all();
    let mut req = make_order("2500.05", 10, "algo-valid");
    req.tif = TimeInForce::Day;
    let validated: ValidatedOrder = validate_order(req, &InstrumentSpec::nse_equity()).unwrap();
    let ack = mock.place_validated_order(validated).await.unwrap();
    assert!(ack.order_id.starts_with("MOCK-"));
    assert_eq!(mock.placed_orders().await.len(), 1);
}

proptest! {
    #[test]
    fn proptest_tick_rounding_always_yields_exact_tick_multiple(
        paise in 100i64..10_000_000i64,
        tick_step in prop_oneof![
            Just(Decimal::from_str_exact("0.05").unwrap()),
            Just(Decimal::from_str_exact("0.01").unwrap()),
            Just(Decimal::from_str_exact("0.0025").unwrap()),
            Just(Decimal::from_str_exact("0.0001").unwrap()),
        ],
    ) {
        let raw = Price::try_new(Decimal::new(paise, 4)).unwrap();
        for strategy in [TickRounding::Nearest, TickRounding::Floor, TickRounding::Ceil] {
            if let Ok(rounded) = round_to_tick(raw, tick_step, strategy) {
                let rem = (rounded.value() / tick_step).fract();
                prop_assert_eq!(rem, Decimal::ZERO, "rounded {} not multiple of {}", rounded.value(), tick_step);
                prop_assert!(rounded.value() > Decimal::ZERO);
            }
        }
    }

    #[test]
    fn proptest_lot_multiple_validation(
        lot in 1u32..500u32,
        mult in 1u32..100u32,
        offset in 1u32..499u32,
    ) {
        let good_qty = Quantity::from_u64(u64::from(lot) * u64::from(mult));
        prop_assert_eq!(validate_lot(good_qty, lot).unwrap(), lot * mult);

        if lot > 1 {
            let bad_off = (offset % (lot - 1)) + 1;
            let bad_qty = Quantity::from_u64(u64::from(lot) * u64::from(mult) + u64::from(bad_off));
            prop_assert!(validate_lot(bad_qty, lot).is_err());
        }
    }
}
