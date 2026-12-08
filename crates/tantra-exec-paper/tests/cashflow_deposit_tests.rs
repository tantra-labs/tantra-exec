//! SIP-style cash deposits and basket-margin estimate on the paper venue.

use chrono::{DateTime, Duration, TimeZone, Utc};
use rust_decimal_macros::dec;
use tantra_core::{
    Currency, Exchange, InstrumentId, Money, OrderRequest, OrderSide, OrderType, Price, Quantity,
    TimeInForce,
};
use tantra_exec_core::{BrokerError, BrokerExecutor};
use tantra_exec_paper::{PaperExchange, PaperExchangeExecutor};
use uuid::Uuid;

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
}

fn inst() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nfo, "NIFTY26DEC24000CE").unwrap()
}

fn order(side: OrderSide, order_type: OrderType) -> OrderRequest {
    OrderRequest {
        client_order_id: Uuid::new_v4().into(),
        instrument: inst(),
        side,
        order_type,
        quantity: Quantity::try_new(dec!(75)).unwrap(),
        tif: TimeInForce::Day,
        algo_id: "t".into(),
        tag: None,
        client_id: None,
        correlation_id: None,
        trace_context: None,
    }
}

#[test]
fn monthly_sip_deposits_accumulate() {
    let mut ex = PaperExchange::new(dec!(10000));
    let mut last = Money::inr(dec!(0));
    for i in 0..24 {
        last = ex
            .deposit_cash(
                Money::inr(dec!(10000)),
                t0() + Duration::days(30 * i),
                format!("sip-{i}"),
            )
            .unwrap();
    }
    assert_eq!(ex.cash(), dec!(250000));
    assert_eq!(ex.deposits().len(), 24);
    assert_eq!(ex.total_deposits().amount(), dec!(240000));
    assert_eq!(ex.deposits()[23].balance_after.amount(), dec!(250000));
    assert_eq!(last.amount(), dec!(250000));
    assert_eq!(ex.equity(), dec!(250000));
}

#[test]
fn invalid_deposits_rejected() {
    let mut ex = PaperExchange::new(dec!(0));
    assert!(
        ex.deposit_cash(Money::zero(Currency::Usd), t0(), "x")
            .is_err()
    );
    assert!(
        ex.deposit_cash(
            Money::inr(dec!(5))
                .checked_add(Money::zero(Currency::Inr))
                .unwrap(),
            t0(),
            "ok"
        )
        .is_ok()
    );
    assert!(
        ex.deposit_cash(Money::zero(Currency::Inr), t0(), "x")
            .is_err()
    );
    assert!(ex.deposit_cash(Money::inr(dec!(-5)), t0(), "x").is_err());
    assert!(ex.deposit_cash(Money::inr(dec!(5)), t0(), "  ").is_err());
    assert!(
        ex.deposit_cash(Money::inr(dec!(5)), t0() - Duration::days(1), "late")
            .is_err()
    );
    assert_eq!(ex.deposits().len(), 1);
}

#[tokio::test]
async fn executor_deposit_and_margin_estimate() {
    let exec = PaperExchangeExecutor::new(PaperExchange::new(dec!(10000)));
    let bal = exec
        .deposit_cash(Money::inr(dec!(500)), t0(), "sip")
        .unwrap();
    assert_eq!(bal.amount(), dec!(10500));
    assert!(exec.deposit_cash(Money::inr(dec!(0)), t0(), "sip").is_err());

    let price = Price::try_new(dec!(120)).unwrap();
    let est = exec
        .estimate_basket_margin(&[order(OrderSide::Buy, OrderType::Limit(price))])
        .await
        .unwrap();
    assert_eq!(est.initial_margin.amount(), dec!(9000));
    assert_eq!(est.final_margin.amount(), dec!(9000));
    assert_eq!(est.per_leg.len(), 1);
    assert_eq!(est.per_leg[0].amount(), dec!(9000));

    let err = exec
        .estimate_basket_margin(&[order(OrderSide::Sell, OrderType::Limit(price))])
        .await
        .unwrap_err();
    assert!(matches!(&err, BrokerError::InvalidRequest(m) if m.contains("no SPAN")));

    let err = exec
        .estimate_basket_margin(&[order(OrderSide::Buy, OrderType::Market)])
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)));

    exec.exchange()
        .lock()
        .unwrap()
        .set_market_price(inst(), Price::try_new(dec!(100)).unwrap());
    let est = exec
        .estimate_basket_margin(&[order(OrderSide::Buy, OrderType::Market)])
        .await
        .unwrap();
    assert_eq!(est.initial_margin.amount(), dec!(7500));
}
