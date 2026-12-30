//! Unit tests for Upstox WS fee parsing and `FeeSchedulePort` fallback.

use std::str::FromStr;
use std::sync::Arc;

use rust_decimal::Decimal;
use serde_json::json;
use tokio::sync::mpsc;

use tantra_core::ports::{FeeEstimateRequest, FeeSchedulePort, PortResult};
use tantra_core::{Currency, FeeBreakdown, Money};
use tantra_exec_core::{BrokerExecutionEvent, ExecutionStream};
use tantra_exec_upstox::UpstoxOrderStream;

struct FixedFeeEstimator(FeeBreakdown);

impl FeeSchedulePort for FixedFeeEstimator {
    fn schedule_id(&self) -> &str {
        "upstox-test"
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
        stt: inr("3.00"),
        exchange_charges: inr("1.00"),
        gst: inr("3.78"),
        stamp_duty: inr("0.30"),
        sebi_charges: inr("0.02"),
        dp_charges: inr("0"),
    }
}

#[tokio::test]
async fn upstox_ws_parses_broker_fees_and_uses_estimator_fallback() {
    let cid = uuid::Uuid::new_v4();
    let (tx, rx) = mpsc::channel(8);
    let est = Arc::new(FixedFeeEstimator(sample_breakdown()));
    let mut stream = UpstoxOrderStream::new(rx).with_fee_estimator(est);

    // Frame 1: broker-reported itemized fees.
    tx.send(
        json!({
            "update_type": "order",
            "order_id": "UP1",
            "exchange": "NSE_EQ",
            "tradingsymbol": "RELIANCE",
            "transaction_type": "BUY",
            "product": "D",
            "status": "complete",
            "filled_quantity": 4,
            "average_price": 2500.0,
            "tag": cid.to_string(),
            "brokerage": "20.00",
            "stt": "10.00"
        })
        .to_string(),
    )
    .await
    .unwrap();

    // Frame 2: no fee fields -> estimator fallback.
    tx.send(
        json!({
            "update_type": "order",
            "order_id": "UP2",
            "exchange": "NSE_EQ",
            "tradingsymbol": "RELIANCE",
            "transaction_type": "SELL",
            "product": "I",
            "status": "complete",
            "filled_quantity": 4,
            "average_price": 2510.0,
            "tag": cid.to_string()
        })
        .to_string(),
    )
    .await
    .unwrap();

    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.fee, inr("30.00"));
            assert_eq!(
                fill.fee_breakdown,
                Some(FeeBreakdown {
                    brokerage: inr("20.00"),
                    stt: inr("10.00"),
                    ..FeeBreakdown::zero(Currency::Inr)
                })
            );
        }
        other => panic!("expected Fill, got {other:?}"),
    }

    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.fee, inr("28.10"));
            assert_eq!(fill.fee_breakdown, Some(sample_breakdown()));
        }
        other => panic!("expected Fill, got {other:?}"),
    }
}
