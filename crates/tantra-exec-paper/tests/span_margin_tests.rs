//! NSE SPAN + exposure margin table, basket spread offsets, and lifecycle tests.

use std::sync::Arc;

use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{
    Exchange, InstrumentId, Money, OrderRequest, OrderSide, OrderType, Price, Quantity, Tick,
    TimeInForce,
};
use tantra_exec_core::{BrokerError, BrokerExecutor};
use tantra_exec_paper::{
    ExchangeError, PaperExchange, PaperExchangeExecutor, SpanContractKind, SpanMarginProvider,
    SpanRiskTable,
};
use uuid::Uuid;

fn d2026_12_08() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, 8).unwrap()
}

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 8, 9, 30, 0).unwrap()
}

fn ce_24000() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nfo, "NIFTY26DEC24000CE").unwrap()
}

fn ce_24200() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nfo, "NIFTY26DEC24200CE").unwrap()
}

fn nifty_fut() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nfo, "NIFTY26DECFUT").unwrap()
}

fn order(inst: InstrumentId, side: OrderSide, qty: Decimal, limit: Decimal) -> OrderRequest {
    OrderRequest {
        client_order_id: Uuid::new_v4().into(),
        instrument: inst,
        side,
        order_type: OrderType::Limit(Price::try_new(limit).unwrap()),
        quantity: Quantity::try_new(qty).unwrap(),
        tif: TimeInForce::Day,
        algo_id: "span-test".into(),
        tag: None,
        client_id: None,
        correlation_id: None,
        trace_context: None,
    }
}

fn seed_bid_ask(
    ex: &mut PaperExchange,
    inst: InstrumentId,
    bid: Decimal,
    ask: Decimal,
    now: DateTime<Utc>,
) {
    ex.feed_tick(&Tick::Quote {
        instrument: inst,
        bid: Price::try_new(bid).unwrap(),
        ask: Price::try_new(ask).unwrap(),
        bid_qty: Quantity::from_u64(500),
        ask_qty: Quantity::from_u64(500),
        last_price: Some(Price::try_new((bid + ask) / dec!(2)).unwrap()),
        exchange_ts: now,
        receive_ts: now,
        band: None,
    });
}

#[test]
fn csv_and_json_span_loaders_validate_and_key_by_trade_date() {
    let csv = "\
EXCHANGE,SYMBOL,TRADE_DATE,UNDERLYING,KIND,SPAN_PER_UNIT,EXPOSURE_PER_UNIT,SOM_PER_UNIT,HEDGE_CREDIT_RATE,RISK_ARRAY
NFO,NIFTY26DEC24000CE,2026-12-08,NIFTY,option,1300,300,50,0.92,150|120|90|60|30|0|-20|-40|-60|-80|-95|-110|-120|-125|-125|-125
NFO,NIFTY26DEC24200CE,2026-12-08,NIFTY,option,1300,300,10,0.95,-120|-95|-70|-45|-20|0|20|40|60|80|95|110|120|125|125|125
";
    let table = SpanRiskTable::from_csv(csv).unwrap();
    assert_eq!(table.len(), 2);

    let r_24000 = table.contract_risk(&ce_24000(), d2026_12_08()).unwrap();
    assert_eq!(r_24000.kind, SpanContractKind::Option);
    assert_eq!(r_24000.underlying, "NIFTY");
    assert!(r_24000.risk_array.is_some());

    // Wrong trade date yields None.
    let next_day = NaiveDate::from_ymd_opt(2026, 12, 9).unwrap();
    assert!(table.contract_risk(&ce_24000(), next_day).is_none());

    // Canonical lookup matches tokenized instrument symbol with identical exchange+symbol.
    let tokenized = InstrumentId::try_new(Exchange::Nfo, "nifty26dec24200ce")
        .unwrap()
        .with_token("256265");
    assert!(table.contract_risk(&tokenized, d2026_12_08()).is_some());

    // JSON loader supports numeric and string decimals + futures detection.
    let json = r#"[
      {
        "exchange": "NFO",
        "symbol": "NIFTY26DECFUT",
        "trade_date": "2026-12-08",
        "kind": "futures",
        "span_per_unit": "1800",
        "exposure_per_unit": 450.5,
        "hedge_credit_rate": 0.9
      }
    ]"#;
    let json_table = SpanRiskTable::from_json(json).unwrap();
    let fut = json_table
        .contract_risk(&nifty_fut(), d2026_12_08())
        .unwrap();
    assert_eq!(fut.kind, SpanContractKind::Futures);
    assert_eq!(fut.underlying, "NIFTY");
    assert_eq!(
        fut.span_margin_per_unit + fut.exposure_margin_per_unit,
        dec!(2250.5)
    );

    // Negative margin rate rejected cleanly.
    let bad = "EXCHANGE,SYMBOL,TRADE_DATE,SPAN_PER_UNIT,EXPOSURE_PER_UNIT\nNFO,NIFTY26DECFUT,2026-12-08,-1,100\n";
    assert!(matches!(
        SpanRiskTable::from_csv(bad),
        Err(ExchangeError::Invalid(_))
    ));
}

#[tokio::test]
async fn basket_margin_models_bull_call_spread_and_zerodha_parity() {
    // Parity reference from crates/tantra-exec-zerodha/tests/basket_margin_tests.rs:
    // Buy 75 NIFTY26DEC24000CE @ 120 + Sell 75 NIFTY26DEC24200CE @ 50
    // Scenario 15 net PnL = +75*(-100.00) - 75*(-93.33) = -500.25 (worst scenario loss 500.25)
    // With 100% hedge coverage against long 24000CE, final_margin = 9000 + 500.25 = 9500.25.
    let json = r#"[
      {
        "exchange": "NFO",
        "symbol": "NIFTY26DEC24000CE",
        "trade_date": "2026-12-08",
        "underlying": "NIFTY",
        "kind": "option",
        "span_per_unit": "1200.00",
        "exposure_per_unit": "300.00",
        "som_per_unit": "0",
        "risk_array": [0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,"-100.00"]
      },
      {
        "exchange": "NFO",
        "symbol": "NIFTY26DEC24200CE",
        "trade_date": "2026-12-08",
        "underlying": "NIFTY",
        "kind": "option",
        "span_per_unit": "1300.00",
        "exposure_per_unit": "300.00",
        "som_per_unit": "10.00",
        "risk_array": [0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,"-93.33"]
      }
    ]"#;
    let table = Arc::new(SpanRiskTable::from_json(json).unwrap());
    let ex = PaperExchange::new(dec!(200000)).with_span_margin(table, d2026_12_08());
    let exec = PaperExchangeExecutor::new(ex);

    let basket = vec![
        order(ce_24000(), OrderSide::Buy, dec!(75), dec!(120)),
        order(ce_24200(), OrderSide::Sell, dec!(75), dec!(50)),
    ];
    let est = exec.estimate_basket_margin(&basket).await.unwrap();
    assert_eq!(
        est.per_leg,
        vec![Money::inr(dec!(9000)), Money::inr(dec!(120000))]
    );
    assert_eq!(est.initial_margin, Money::inr(dec!(129000)));
    assert_eq!(est.final_margin, Money::inr(dec!(9500.25)));
    assert_eq!(est.hedge_benefit(), Money::inr(dec!(119499.75)));
}

#[tokio::test]
async fn short_open_blocks_margin_rejects_excess_and_close_releases_margin() {
    let csv = "\
EXCHANGE,SYMBOL,TRADE_DATE,UNDERLYING,KIND,SPAN_PER_UNIT,EXPOSURE_PER_UNIT,HEDGE_CREDIT_RATE
NFO,NIFTY26DEC24000CE,2026-12-08,NIFTY,option,1200,300,0.95
NFO,NIFTY26DEC24200CE,2026-12-08,NIFTY,option,1300,300,0.95
";
    let table = Arc::new(SpanRiskTable::from_csv(csv).unwrap());
    let mut ex = PaperExchange::new(dec!(25000)).with_span_margin(table, d2026_12_08());
    let now = t0();
    seed_bid_ask(&mut ex, ce_24000(), dec!(119), dec!(120), now);
    seed_bid_ask(&mut ex, ce_24200(), dec!(50), dec!(51), now);

    // Step 1: naked short rejected pre-trade, no working order or position created.
    let naked_short = order(ce_24200(), OrderSide::Sell, dec!(75), dec!(50));
    let err = ex.submit_order(naked_short, now).unwrap_err();
    assert!(matches!(
        err,
        ExchangeError::InsufficientMargin {
            required,
            available
        } if required == dec!(120000) && available == dec!(25000)
    ));
    assert!(ex.positions().is_empty());
    assert_eq!(ex.used_margin(), dec!(0));

    // Step 2: buy long hedge 75 24000CE @ 120 (cash 25,000 -> 16,000; blocked margin stays 0).
    let long_buy = order(ce_24000(), OrderSide::Buy, dec!(75), dec!(120));
    ex.submit_order(long_buy, now).unwrap();
    assert_eq!(ex.cash(), dec!(16000));
    assert_eq!(ex.used_margin(), dec!(0));
    assert_eq!(ex.free_cash(), dec!(16000));

    // Step 3: hedged short 75 24200CE @ 50 passes pre-trade margin (needs 6,000 <= 16,000) and fills.
    // Premium credit = 75 * 50 = 3,750 -> cash = 19,750; used_margin = 6,000; free_cash = 13,750.
    let hedged_short = order(ce_24200(), OrderSide::Sell, dec!(75), dec!(50));
    ex.submit_order(hedged_short, now).unwrap();
    assert_eq!(ex.cash(), dec!(19750));
    assert_eq!(ex.used_margin(), dec!(6000));
    assert_eq!(ex.free_cash(), dec!(13750));

    let exec = PaperExchangeExecutor::new(ex);
    let margins = exec.fetch_margins().await.unwrap();
    assert_eq!(margins.used_margin.amount(), dec!(6000));
    assert_eq!(margins.available_cash.amount(), dec!(13750));

    // Step 4: partial buy-to-close 25 of 24200CE @ 51 releases 1/3 of blocked margin (6,000 -> 4,000).
    let partial_cover = order(ce_24200(), OrderSide::Buy, dec!(25), dec!(51));
    exec.place_order(partial_cover).await.unwrap();
    let margins = exec.fetch_margins().await.unwrap();
    assert_eq!(margins.used_margin.amount(), dec!(4000));

    // Step 5: full buy-to-close remaining 50 of 24200CE @ 51 releases 100% (4,000 -> 0).
    let full_cover = order(ce_24200(), OrderSide::Buy, dec!(50), dec!(51));
    exec.place_order(full_cover).await.unwrap();
    let margins = exec.fetch_margins().await.unwrap();
    assert_eq!(margins.used_margin.amount(), dec!(0));

    // Step 6: exceeding remaining hedge (150 short vs 75 long -> 75 naked = 120,000 + 6,000 = 126,000 > cash)
    // is rejected and executor maps InsufficientMargin -> BrokerError::Rejected.
    let excess_short = order(ce_24200(), OrderSide::Sell, dec!(150), dec!(50));
    let err = exec.place_order(excess_short).await.unwrap_err();
    assert!(matches!(err, BrokerError::Rejected(m) if m.contains("insufficient free cash/margin")));
}
