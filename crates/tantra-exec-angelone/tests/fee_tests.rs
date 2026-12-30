//! Unit tests for Angel One SmartStream fee parsing and `FeeSchedulePort` fallback.

use std::str::FromStr;
use std::sync::Arc;

use rust_decimal::Decimal;
use serde_json::json;
use tokio::sync::mpsc;

use tantra_core::ports::{FeeEstimateRequest, FeeSchedulePort, PortResult};
use tantra_core::{FeeBreakdown, Money};
use tantra_exec_angelone::ws::AngelOneOrderStream;
use tantra_exec_core::{BrokerExecutionEvent, ExecutionStream};

struct FixedFeeEstimator(FeeBreakdown);

impl FeeSchedulePort for FixedFeeEstimator {
    fn schedule_id(&self) -> &str {
        "angelone-test"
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
        stt: inr("2.50"),
        exchange_charges: inr("0.80"),
        gst: inr("3.74"),
        stamp_duty: inr("0.20"),
        sebi_charges: inr("0.01"),
        dp_charges: inr("0"),
    }
}

#[tokio::test]
async fn angelone_ws_parses_broker_fees_and_uses_estimator_fallback() {
    let cid = uuid::Uuid::new_v4();
    let (tx, rx) = mpsc::channel(8);
    let est = Arc::new(FixedFeeEstimator(sample_breakdown()));
    let mut stream = AngelOneOrderStream::new(rx).with_fee_estimator(est);

    // Frame 1: broker-reported scalar fee.
    tx.send(
        json!({
            "orderid": "AO1",
            "exch": "NSE",
            "tradingsymbol": "HDFCBANK",
            "transactiontype": "BUY",
            "producttype": "DELIVERY",
            "status": "complete",
            "filledqty": 3,
            "averageprice": "1600.00",
            "ordertag": cid.to_string(),
            "fee": "18.75"
        })
        .to_string(),
    )
    .await
    .unwrap();

    // Frame 2: no fee fields -> estimator fallback.
    tx.send(
        json!({
            "orderid": "AO2",
            "exch": "NSE",
            "tradingsymbol": "HDFCBANK",
            "transactiontype": "SELL",
            "producttype": "INTRADAY",
            "status": "complete",
            "filledqty": 3,
            "averageprice": "1610.00",
            "ordertag": cid.to_string()
        })
        .to_string(),
    )
    .await
    .unwrap();

    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.fee, inr("18.75"));
            assert_eq!(fill.fee_breakdown, None);
        }
        other => panic!("expected Fill, got {other:?}"),
    }

    match stream.next_event().await.unwrap() {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.fee, inr("27.25"));
            assert_eq!(fill.fee_breakdown, Some(sample_breakdown()));
        }
        other => panic!("expected Fill, got {other:?}"),
    }
}
