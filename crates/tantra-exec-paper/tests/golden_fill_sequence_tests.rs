//! Replays the golden fill sequence through the paper exchange (root gap 0014
//! step 6, consumer #1).
//!
//! `golden/golden_fill_sequence.json` is mirrored byte-for-byte from
//! `tantra-ledger/crates/tantra-ledger/tests/fixtures/golden_fill_sequence.json`
//! (the Rust-exact reference). The exchange exposes only signed net quantity
//! and cash, so this asserts the expected net position (LONG = +qty,
//! SHORT = -qty, flat = 0) and, under zero fees / zero slippage, the cash
//! identity `cash == initial + sum(sell notional) - sum(buy notional)`.

use std::str::FromStr;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;
use tantra_core::{
    DepthLevel, Exchange, InstrumentId, OrderRequest, OrderSide, OrderType, Price, Quantity, Tick,
};
use tantra_exec_paper::{PaperExchange, ZeroFillCost};
use uuid::Uuid;

const GOLDEN_JSON: &str = include_str!("golden/golden_fill_sequence.json");

#[derive(Debug, Deserialize)]
struct Case {
    name: String,
    fills: Vec<Fill>,
    expected: Expected,
}

#[derive(Debug, Deserialize)]
struct Fill {
    side: String,
    qty: String,
    price: String,
}

#[derive(Debug, Deserialize)]
struct Expected {
    side: String,
    quantity: String,
}

fn dec(s: &str) -> Decimal {
    Decimal::from_str(s).expect("valid decimal in golden fixture")
}

#[test]
fn golden_fill_sequence_net_position_and_cash() {
    let cases: Vec<Case> = serde_json::from_str(GOLDEN_JSON).expect("fixture parses");
    assert!(!cases.is_empty());
    let inst = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();
    let ts: DateTime<Utc> = DateTime::parse_from_rfc3339("2026-01-01T09:15:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let initial = dec("10000000");

    for case in &cases {
        let mut ex = PaperExchange::new(initial).with_cost_fn(Box::new(ZeroFillCost));
        let mut expected_cash = initial;
        for (i, f) in case.fills.iter().enumerate() {
            let (qty, price) = (dec(&f.qty), dec(&f.price));
            let p = Price::try_new(price).unwrap();
            // Deep two-sided liquidity at exactly the fill price so the
            // market order fills at `price`.
            // A Depth snapshot replaces the ladders, discarding stale levels.
            let level = DepthLevel {
                price: p,
                quantity: Quantity::from_u64(1_000_000),
                orders_count: None,
            };
            ex.feed_tick(&Tick::Depth {
                instrument: inst.clone(),
                bids: vec![level.clone()],
                asks: vec![level],
                last_price: Some(p),
                exchange_ts: ts,
                receive_ts: ts,
                stats: None,
            });
            let side = match f.side.as_str() {
                "BUY" => {
                    expected_cash -= qty * price;
                    OrderSide::Buy
                }
                "SELL" => {
                    expected_cash += qty * price;
                    OrderSide::Sell
                }
                other => panic!("{}: unknown side {other:?}", case.name),
            };
            let req = OrderRequest::with_id(
                Uuid::from_u128(i as u128 + 1),
                inst.clone(),
                side,
                OrderType::Market,
                Quantity::try_new(qty).unwrap(),
                "golden_fill_sequence",
            );
            ex.submit_order(req, ts).unwrap();
        }

        let net = ex.positions().get(&inst).copied().unwrap_or(Decimal::ZERO);
        let want = match case.expected.side.as_str() {
            "LONG" => dec(&case.expected.quantity),
            "SHORT" => -dec(&case.expected.quantity),
            _ => Decimal::ZERO,
        };
        assert_eq!(net, want, "{}: net signed quantity", case.name);
        assert_eq!(ex.cash(), expected_cash, "{}: cash identity", case.name);
        assert_eq!(
            ex.fills().len(),
            case.fills.len(),
            "{}: fill count",
            case.name
        );
    }
}
