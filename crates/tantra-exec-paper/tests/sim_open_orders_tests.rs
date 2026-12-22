//! `SimExecutionPort::open_orders` for the paper exchange and the default method.

use chrono::{DateTime, Utc};
use rust_decimal_macros::dec;
use tantra_core::{
    Exchange, InstrumentId, OrderRequest, OrderSide, OrderType, Price, Quantity, Tick,
};
use tantra_exec_core::{SimExecutionPort, SimOpenOrder};
use tantra_exec_paper::{PaperExchange, PaperExchangeExecutor};
use uuid::Uuid;

fn inst() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap()
}

fn px(v: rust_decimal::Decimal) -> Price {
    Price::try_new(v).unwrap()
}

fn order(side: OrderSide, otype: OrderType, qty: u64, n: u128) -> OrderRequest {
    OrderRequest::with_id(
        Uuid::from_u128(n),
        inst(),
        side,
        otype,
        Quantity::from_u64(qty),
        "test",
    )
}

fn executor() -> PaperExchangeExecutor {
    let mut ex = PaperExchange::new(dec!(1_000_000));
    let t = Utc::now();
    ex.feed_tick(&Tick::Quote {
        instrument: inst(),
        bid: px(dec!(100)),
        ask: px(dec!(105)),
        bid_qty: Quantity::from_u64(50),
        ask_qty: Quantity::from_u64(50),
        last_price: Some(px(dec!(100))),
        exchange_ts: t,
        receive_ts: t,
        band: None,
    });
    ex.set_market_price(inst(), px(dec!(100)));
    PaperExchangeExecutor::new(ex)
}

fn resting_limit(n: u128) -> OrderRequest {
    order(OrderSide::Buy, OrderType::Limit(px(dec!(90))), 10, n)
}

#[test]
fn resting_limit_is_listed_with_client_id_and_remaining() {
    let exec = executor();
    let now = Utc::now();
    let id = exec.submit_order(&resting_limit(1), now).unwrap();
    let open = exec.open_orders(now).unwrap();
    assert_eq!(
        open,
        vec![SimOpenOrder {
            broker_order_id: id,
            client_order_id: Some(Uuid::from_u128(1)),
            instrument: inst(),
            side: OrderSide::Buy,
            remaining: Quantity::from_u64(10),
        }]
    );
}

#[test]
fn cancelled_order_is_not_listed() {
    let exec = executor();
    let now = Utc::now();
    let id = exec.submit_order(&resting_limit(1), now).unwrap();
    exec.cancel_order(&id, now).unwrap();
    assert!(exec.open_orders(now).unwrap().is_empty());
}

#[test]
fn filled_order_is_not_listed() {
    let exec = executor();
    let now = Utc::now();
    exec.submit_order(&order(OrderSide::Buy, OrderType::Market, 50, 2), now)
        .unwrap();
    assert!(exec.open_orders(now).unwrap().is_empty());
}

struct Bare;

impl SimExecutionPort for Bare {
    fn broker_name(&self) -> &'static str {
        "bare"
    }
    fn submit_order(&self, _: &OrderRequest, _: DateTime<Utc>) -> Result<String, String> {
        Ok("x".into())
    }
    fn cancel_order(&self, _: &str, _: DateTime<Utc>) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn default_open_orders_is_unsupported() {
    assert!(Bare.open_orders(Utc::now()).is_err());
    assert!(std::sync::Arc::new(Bare).open_orders(Utc::now()).is_err());
}
