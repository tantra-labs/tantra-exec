//! Zerodha postback listener over real loopback HTTP (feature `postback-listener`).

use std::time::Duration;

use reqwest::StatusCode;
use serde_json::{Value, json};

use tantra_exec_core::{BrokerExecutionEvent, ExecutionStream};
use tantra_exec_zerodha::{PostbackConfig, PostbackListener, postback_checksum};

fn client_uuid() -> uuid::Uuid {
    uuid::Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0)
}

fn tagged() -> String {
    tantra_exec_core::OrderTag::encode_uuid_full(client_uuid())
}

fn sample_postback(status: &str, filled: i64, checksum: String) -> Value {
    json!({
        "user_id": "AB1234",
        "unfilled_quantity": 100 - filled,
        "app_id": 1234,
        "checksum": checksum,
        "placed_by": "AB1234",
        "order_id": "220303000308932",
        "exchange_order_id": "1000000001482421",
        "parent_order_id": null,
        "status": status,
        "status_message": null,
        "status_message_raw": null,
        "order_timestamp": "2022-03-03 09:24:25",
        "exchange_update_timestamp": "2022-03-03 09:24:25",
        "exchange_timestamp": "2022-03-03 09:24:25",
        "variety": "regular",
        "exchange": "NSE",
        "tradingsymbol": "SBIN",
        "instrument_token": 779521,
        "order_type": "MARKET",
        "transaction_type": "BUY",
        "validity": "DAY",
        "product": "CNC",
        "quantity": 100,
        "disclosed_quantity": 0,
        "price": 0,
        "trigger_price": 0,
        "average_price": 470.25,
        "filled_quantity": filled,
        "pending_quantity": 100 - filled,
        "cancelled_quantity": 0,
        "market_protection": 0,
        "meta": {},
        "tag": tagged(),
        "guid": "XXXXXX"
    })
}

async fn spawn_listener(secret: &str) -> (String, tantra_exec_core::ChannelExecutionStream) {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
    let config = PostbackConfig::new(addr, secret);
    let (stream, bound) = PostbackListener::spawn(config).await.expect("bind");
    (format!("http://{bound}"), stream)
}

#[tokio::test]
async fn webhook_delivers_fill_and_forgeries_get_rejected() {
    let secret = "SECRET";
    let (base, mut stream) = spawn_listener(secret).await;
    let client = reqwest::Client::new();
    let ts = "2022-03-03 09:24:25";

    // Valid COMPLETE postback → 200 and a Fill event.
    let valid = sample_postback(
        "COMPLETE",
        100,
        postback_checksum(secret, "220303000308932", ts),
    );
    let res = client
        .post(format!("{base}/postback"))
        .json(&valid)
        .send()
        .await
        .expect("post");
    assert_eq!(res.status(), StatusCode::OK);
    let event = tokio::time::timeout(Duration::from_secs(2), stream.next_event())
        .await
        .expect("event within timeout")
        .expect("fill");
    match event {
        BrokerExecutionEvent::Fill(fill) => {
            assert_eq!(fill.order_id, "220303000308932");
            assert_eq!(fill.quantity.value(), rust_decimal::Decimal::from(100));
        }
        other => panic!("expected fill, got {other:?}"),
    }

    // Forged checksum → 403.
    let forged = sample_postback(
        "COMPLETE",
        50,
        postback_checksum("EVIL", "220303000308932", ts),
    );
    let res = client
        .post(format!("{base}/postback"))
        .json(&forged)
        .send()
        .await
        .expect("post");
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    // Missing checksum → 400.
    let mut missing = sample_postback("COMPLETE", 10, "x".into());
    missing.as_object_mut().unwrap().remove("checksum");
    let res = client
        .post(format!("{base}/postback"))
        .json(&missing)
        .send()
        .await
        .expect("post");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Garbage body → 400.
    let res = client
        .post(format!("{base}/postback"))
        .body("not json")
        .header("content-type", "application/json")
        .send()
        .await
        .expect("post");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Unknown route → 404; wrong method → 405.
    let res = client
        .post(format!("{base}/unknown"))
        .body("{}")
        .send()
        .await
        .expect("unknown route");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    let res = client
        .get(format!("{base}/postback"))
        .send()
        .await
        .expect("wrong method");
    assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);

    // Health route serves.
    let res = client
        .get(format!("{base}/health"))
        .send()
        .await
        .expect("health");
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.text().await.unwrap(), "ok");
}
