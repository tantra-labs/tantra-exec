//! Multi-leg sequencing and basket-margin estimate contracts (gap 0013).

use rust_decimal::Decimal;
use tantra_core::{
    Currency, Exchange, InstrumentId, Money, OrderRequest, OrderSide, OrderType, Quantity,
    TimeInForce,
};
use tantra_exec_core::{BasketMarginEstimate, BrokerError, sequence_hedged_spread_legs};
use uuid::Uuid;

fn leg(side: OrderSide, strike: &str) -> OrderRequest {
    OrderRequest {
        client_order_id: Uuid::new_v4().into(),
        instrument: InstrumentId::try_new(Exchange::Nfo, format!("NIFTY26DEC{strike}CE")).unwrap(),
        side,
        order_type: OrderType::Market,
        quantity: Quantity::try_new(Decimal::from(75)).unwrap(),
        tif: TimeInForce::Day,
        algo_id: "t".into(),
        tag: None,
        client_id: None,
        correlation_id: None,
        trace_context: None,
        product: tantra_core::Product::Delivery,
        variety: tantra_core::OrderVariety::Regular,
        disclosed_quantity: None,
    }
}

fn syms(wave: &[OrderRequest]) -> Vec<String> {
    wave.iter().map(|o| o.instrument.to_string()).collect()
}

#[test]
fn entry_spread_buys_first() {
    let waves =
        sequence_hedged_spread_legs(&[leg(OrderSide::Sell, "24200"), leg(OrderSide::Buy, "24000")]);
    assert_eq!(waves.len(), 2);
    assert_eq!(waves[0][0].side, OrderSide::Buy);
    assert!(syms(&waves[0])[0].contains("24000"));
    assert_eq!(waves[1][0].side, OrderSide::Sell);
}

#[test]
fn exit_spread_buys_back_short_first() {
    let waves =
        sequence_hedged_spread_legs(&[leg(OrderSide::Sell, "24000"), leg(OrderSide::Buy, "24200")]);
    assert!(syms(&waves[0])[0].contains("24200"));
    assert!(syms(&waves[1])[0].contains("24000"));
}

#[test]
fn iron_condor_keeps_input_order_within_wave() {
    let waves = sequence_hedged_spread_legs(&[
        leg(OrderSide::Sell, "24200"),
        leg(OrderSide::Buy, "24400"),
        leg(OrderSide::Sell, "23800"),
        leg(OrderSide::Buy, "23600"),
    ]);
    assert_eq!(waves.len(), 2);
    assert!(syms(&waves[0])[0].contains("24400"));
    assert!(syms(&waves[0])[1].contains("23600"));
    assert!(syms(&waves[1])[0].contains("24200"));
    assert!(syms(&waves[1])[1].contains("23800"));
}

#[test]
fn all_buys_single_wave_and_empty_is_empty() {
    let waves =
        sequence_hedged_spread_legs(&[leg(OrderSide::Buy, "24000"), leg(OrderSide::Buy, "24200")]);
    assert_eq!(waves.len(), 1);
    assert!(sequence_hedged_spread_legs(&[]).is_empty());
}

#[test]
fn margin_estimate_validation() {
    let inr = |d| Money::inr(d);
    assert!(
        BasketMarginEstimate::try_new(inr(Decimal::from(10)), Money::zero(Currency::Usd), vec![])
            .is_err()
    );
    assert!(matches!(
        BasketMarginEstimate::try_new(inr(Decimal::from(-1)), inr(Decimal::from(0)), vec![]),
        Err(BrokerError::InvalidRequest(_))
    ));
    let e = BasketMarginEstimate::try_new(
        inr(Decimal::from(100)),
        inr(Decimal::from(60)),
        vec![inr(Decimal::from(100))],
    )
    .unwrap();
    assert_eq!(e.hedge_benefit().amount(), Decimal::from(40));
    let e = BasketMarginEstimate::try_new(inr(Decimal::from(60)), inr(Decimal::from(100)), vec![])
        .unwrap();
    assert_eq!(e.hedge_benefit().amount(), Decimal::from(0));
}
