//! Unit tests for Zerodha postback, ticker, and trade-book fee parsing
//! and `FeeSchedulePort` fallback.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use axum::extract::Path;
use axum::routing::get;
use axum::{Json, Router};
use rust_decimal::Decimal;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use tantra_core::ports::{FeeEstimateRequest, FeeSchedulePort, PortResult};
use tantra_core::{Currency, FeeBreakdown, Money};
use tantra_exec_core::{BrokerExecutionEvent, BrokerExecutor, ExecutionStream};
use tantra_exec_zerodha::{
    KiteTickerOrderStream, ZerodhaExecutor, decode_postback_payload_with_fees, postback_checksum,
};

struct FixedFeeEstimator(FeeBreakdown);

impl FeeSchedulePort for FixedFeeEstimator {
    fn schedule_id(&self) -> &str {
        "zerodha-test"
    }

    fn estimate_order_fees(&self, _request: &FeeEstimateRequest) -> PortResult<FeeBreakdown> {
        Ok(self.0)
    }
}

fn inr(s: &str) -> Money {
    Money::inr(Decimal::from_str(s).unwrap())
}

fn sample_breakdown() -> FeeBreakdown {
    FeeBreakdown {
        brokerage: inr("20.00"),
        stt: inr("5.00"),
        exchange_charges: inr("1.50"),
        gst: inr("3.87"),
        stamp_duty: inr("0.50"),
        sebi_charges: inr("0.05"),
        dp_charges: inr("0"),
    }
}

#[test]
fn postback_parses_broker_fees_and_falls_back_to_estimator() {
    let secret = "test_secret";
    let order_id = "220303000000001";
    let ts = "2022-03-03 09:24:25";
    let checksum = postback_checksum(secret, order_id, ts);
    let cid = uuid::Uuid::new_v4();

    // Case 1: Broker payload carries itemized fees.
    let with_fees = json!({
        "order_id": order_id,
        "order_timestamp": ts,
        "checksum": checksum,
        "status": "COMPLETE",
        "filled_quantity": 10,
        "average_price": "150.25",
        "exchange": "NSE",
        "tradingsymbol": "INFY",
        "transaction_type": "BUY",
        "product": "CNC",
        "tag": cid.to_string(),
        "brokerage": "0.00",
        "stt": "1.50",
        "exchange_charges": "0.05",
        "gst": "0.01",
        "stamp_duty": "0.23",
        "sebi_charges": "0.01"
    });
    let mut fills = HashMap::new();
    let est = FixedFeeEstimator(sample_breakdown());
    let events =
        decode_postback_payload_with_fees(&with_fees, secret, &mut fills, None, Some(&est))
            .unwrap();
    assert_eq!(events.len(), 1);
    match &events[0] {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.fee, inr("1.80"));
            assert!(fill.fee_breakdown.is_some());
        }
        other => panic!("expected Fill, got {other:?}"),
    }

    // Case 2: Broker payload omits fees -> estimator supplies statutory fees.
    let without_fees = json!({
        "order_id": "220303000000002",
        "order_timestamp": ts,
        "checksum": postback_checksum(secret, "220303000000002", ts),
        "status": "COMPLETE",
        "filled_quantity": 5,
        "average_price": "200.00",
        "exchange": "NSE",
        "tradingsymbol": "TCS",
        "transaction_type": "SELL",
        "product": "MIS",
        "tag": cid.to_string()
    });
    let events =
        decode_postback_payload_with_fees(&without_fees, secret, &mut fills, None, Some(&est))
            .unwrap();
    match &events[0] {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.fee, inr("30.92"));
            assert_eq!(fill.fee_breakdown, Some(sample_breakdown()));
        }
        other => panic!("expected Fill, got {other:?}"),
    }
}

#[tokio::test]
async fn ticker_stream_parses_broker_fees_and_uses_estimator_fallback() {
    let cid = uuid::Uuid::new_v4();
    let (tx, rx) = mpsc::channel(8);
    let est = Arc::new(FixedFeeEstimator(sample_breakdown()));
    let mut stream = KiteTickerOrderStream::new(rx).with_fee_estimator(est);

    // Frame 1: broker reports scalar `charges`.
    tx.send(
        json!({
            "type": "order",
            "data": [{
                "order_id": "ORD1",
                "exchange": "NSE",
                "tradingsymbol": "SBIN",
                "transaction_type": "BUY",
                "product": "CNC",
                "status": "COMPLETE",
                "filled_quantity": 2,
                "average_price": 600.0,
                "tag": cid.to_string(),
                "charges": "4.50"
            }]
        })
        .to_string(),
    )
    .await
    .unwrap();

    // Frame 2: no fee fields -> estimator fallback.
    tx.send(
        json!({
            "type": "order",
            "data": [{
                "order_id": "ORD2",
                "exchange": "NSE",
                "tradingsymbol": "SBIN",
                "transaction_type": "SELL",
                "product": "MIS",
                "status": "COMPLETE",
                "filled_quantity": 2,
                "average_price": 605.0,
                "tag": cid.to_string()
            }]
        })
        .to_string(),
    )
    .await
    .unwrap();

    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.fee, inr("4.50"));
            assert_eq!(fill.fee_breakdown, None);
        }
        other => panic!("expected Fill, got {other:?}"),
    }

    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.fee, inr("30.92"));
            assert_eq!(fill.fee_breakdown, Some(sample_breakdown()));
        }
        other => panic!("expected Fill, got {other:?}"),
    }
}

#[tokio::test]
async fn fetch_trades_parses_optional_fee_fields() {
    let app = Router::new().route(
        "/orders/:order_id/trades",
        get(|Path(_order_id): Path<String>| async {
            Json(json!({
                "status": "success",
                "data": [{
                    "trade_id": "T100",
                    "order_id": "ORD1",
                    "average_price": "100.50",
                    "quantity": 10,
                    "fill_timestamp": "2022-03-03 09:24:25",
                    "brokerage": "20.00",
                    "stt": "1.00"
                }]
            }))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let exec = ZerodhaExecutor::with_base_url("k", "t", format!("http://{addr}"));
    let trades = exec.fetch_trades("ORD1").await.unwrap();
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].fee, Some(inr("21.00")));
    assert_eq!(
        trades[0].fee_breakdown,
        Some(FeeBreakdown {
            brokerage: inr("20.00"),
            stt: inr("1.00"),
            ..FeeBreakdown::zero(Currency::Inr)
        })
    );
}
