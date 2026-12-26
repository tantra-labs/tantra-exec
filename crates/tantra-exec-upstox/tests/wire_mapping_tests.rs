//! Upstox v2 wire-token → canonical-enum mapping table tests.
//!
//! Pins the table-driven vocabulary defined in [`tantra_exec_upstox::mapping`]
//! so the ad-hoc match chains they replaced cannot silently regress.

use serde_json::json;
use tantra_core::{Exchange, OrderSide, OrderStatus, OrderType, Price};
use tantra_exec_upstox::mapping;

#[test]
fn order_status_maps_upstox_vocabulary() {
    assert_eq!(mapping::order_status("COMPLETE"), OrderStatus::Filled);
    assert_eq!(mapping::order_status("FILLED"), OrderStatus::Filled);
    assert_eq!(mapping::order_status("REJECTED"), OrderStatus::Rejected);
    assert_eq!(mapping::order_status("CANCELLED"), OrderStatus::Cancelled);
    assert_eq!(mapping::order_status("OPEN"), OrderStatus::New);
    assert_eq!(mapping::order_status("NEW"), OrderStatus::New);
    assert_eq!(
        mapping::order_status("TRIGGER PENDING"),
        OrderStatus::PendingNew
    );
    assert_eq!(
        mapping::order_status("PUT ORDER REQ RECEIVED"),
        OrderStatus::PendingNew
    );
    // Unmapped/transitional statuses fall back to pending-new.
    assert_eq!(
        mapping::order_status("VALIDATION PENDING"),
        OrderStatus::PendingNew
    );
}

#[test]
fn order_status_is_case_insensitive() {
    assert_eq!(mapping::order_status("complete"), OrderStatus::Filled);
    assert_eq!(mapping::order_status("open"), OrderStatus::New);
}

#[test]
fn order_side_maps_buy_and_sell() {
    assert_eq!(mapping::order_side("BUY"), OrderSide::Buy);
    assert_eq!(mapping::order_side("SELL"), OrderSide::Sell);
    // Unmapped transaction types default to Buy.
    assert_eq!(mapping::order_side("SHORT"), OrderSide::Buy);
}

#[test]
fn exchange_maps_segment_tokens() {
    assert_eq!(mapping::exchange("BSE"), Exchange::Bse);
    assert_eq!(mapping::exchange("BSE_EQ"), Exchange::Bse);
    assert_eq!(mapping::exchange("BSE_FO"), Exchange::Bse);
    assert_eq!(mapping::exchange("MCX"), Exchange::Mcx);
    assert_eq!(mapping::exchange("MCX_EQ"), Exchange::Mcx);
    assert_eq!(mapping::exchange("MCX_FO"), Exchange::Mcx);
    assert_eq!(mapping::exchange("NSE_EQ"), Exchange::Nse);
    // Unmapped/unknown segments default to NSE.
    assert_eq!(mapping::exchange("NFO"), Exchange::Nse);
    assert_eq!(mapping::exchange(""), Exchange::Nse);
}

#[test]
fn order_type_maps_shapes_and_prices() {
    let price = Price::from_rupees("470.25").unwrap();
    let trigger = Price::from_rupees("51200").unwrap();

    assert_eq!(
        mapping::order_type("LIMIT", Some(json!("470.25")), None).unwrap(),
        OrderType::Limit(price)
    );
    assert_eq!(
        mapping::order_type("SL-M", None, Some(json!("51200"))).unwrap(),
        OrderType::StopLoss(trigger)
    );
    assert_eq!(
        mapping::order_type("MARKET", None, None).unwrap(),
        OrderType::Market
    );
    // Unmapped order types (AMO scheduling tokens etc.) default to market.
    assert_eq!(
        mapping::order_type("AMO", None, None).unwrap(),
        OrderType::Market
    );
}

#[test]
fn order_type_never_fabricates_missing_prices() {
    assert!(mapping::order_type("LIMIT", None, None).is_err());
    assert!(mapping::order_type("LIMIT", Some(json!("junk")), None).is_err());
    assert!(mapping::order_type("SL-M", Some(json!("1.0")), None).is_err());
    assert!(mapping::order_type("SL", Some(json!("1.0")), None).is_err());
    assert_eq!(
        mapping::order_type("MARKET", Some(json!(0)), Some(json!(0))).unwrap(),
        OrderType::Market
    );
}

#[test]
fn golden_order_mapping_fixture_matches_rust_tables() {
    use tantra_core::{Product, TimeInForce};
    use tantra_exec_core::wiring::OrderTypeKind;

    let raw = include_str!("fixtures/order_mapping.json");
    let doc: serde_json::Value = serde_json::from_str(raw).expect("valid order_mapping.json");
    assert_eq!(doc["broker"], "upstox");

    for (canon, wire) in doc["side"]["outbound"].as_object().unwrap() {
        let side: OrderSide = serde_json::from_value(json!(canon)).unwrap();
        assert_eq!(mapping::outbound_side(side), wire.as_str().unwrap());
    }
    for (wire, canon) in doc["side"]["inbound"].as_object().unwrap() {
        let expected: OrderSide = serde_json::from_value(canon.clone()).unwrap();
        assert_eq!(mapping::try_order_side(wire).unwrap(), expected);
    }
    for bad in doc["side"]["unsupported"].as_array().unwrap() {
        assert!(mapping::try_order_side(bad.as_str().unwrap()).is_err());
    }

    for (canon, wire) in doc["exchange"]["outbound"].as_object().unwrap() {
        let ex: Exchange = serde_json::from_value(json!(canon)).unwrap();
        assert_eq!(
            mapping::outbound_exchange(ex).unwrap(),
            wire.as_str().unwrap()
        );
    }
    for (wire, canon) in doc["exchange"]["inbound"].as_object().unwrap() {
        let expected: Exchange = serde_json::from_value(canon.clone()).unwrap();
        assert_eq!(mapping::try_exchange(wire).unwrap(), expected);
    }
    for bad in doc["exchange"]["unsupported"].as_array().unwrap() {
        assert!(mapping::try_exchange(bad.as_str().unwrap()).is_err());
    }

    let kind_from_str = |s: &str| match s {
        "market" => OrderTypeKind::Market,
        "limit" => OrderTypeKind::Limit,
        "stop_loss" => OrderTypeKind::StopLoss,
        "stop_limit" => OrderTypeKind::StopLimit,
        other => panic!("unknown order_type kind {other}"),
    };
    for (canon, wire) in doc["order_type"]["outbound"].as_object().unwrap() {
        assert_eq!(
            mapping::outbound_order_type(kind_from_str(canon)),
            wire.as_str().unwrap()
        );
    }
    for (wire, canon) in doc["order_type"]["inbound"].as_object().unwrap() {
        let got =
            mapping::try_order_type(wire, Some(json!("100.00")), Some(json!("95.00"))).unwrap();
        let expected = kind_from_str(canon.as_str().unwrap()).into_order_type(
            Price::from_rupees("100.00").unwrap(),
            Price::from_rupees("95.00").unwrap(),
        );
        assert_eq!(got, expected);
    }
    for bad in doc["order_type"]["unsupported"].as_array().unwrap() {
        assert!(mapping::try_order_type(bad.as_str().unwrap(), None, None).is_err());
    }

    for (canon, wire) in doc["product"]["outbound"].as_object().unwrap() {
        let prod: Product = serde_json::from_value(json!(canon)).unwrap();
        assert_eq!(
            mapping::outbound_product(prod).unwrap(),
            wire.as_str().unwrap()
        );
    }
    for (wire, canon) in doc["product"]["inbound"].as_object().unwrap() {
        let expected: Product = serde_json::from_value(canon.clone()).unwrap();
        assert_eq!(mapping::try_product(wire).unwrap(), expected);
    }
    for bad in doc["product"]["unsupported"].as_array().unwrap() {
        let s = bad.as_str().unwrap();
        assert!(mapping::try_product(s).is_err());
        if let Ok(prod) = serde_json::from_value::<Product>(json!(s)) {
            assert!(mapping::outbound_product(prod).is_err());
        }
    }

    for (canon, wire) in doc["tif"]["outbound"].as_object().unwrap() {
        let tif: TimeInForce = serde_json::from_value(json!(canon)).unwrap();
        assert_eq!(mapping::outbound_tif(tif).unwrap(), wire.as_str().unwrap());
    }
    for (wire, canon) in doc["tif"]["inbound"].as_object().unwrap() {
        let expected: TimeInForce = serde_json::from_value(canon.clone()).unwrap();
        assert_eq!(mapping::try_tif(wire).unwrap(), expected);
    }
    for bad in doc["tif"]["unsupported"].as_array().unwrap() {
        let s = bad.as_str().unwrap();
        assert!(mapping::try_tif(s).is_err());
        if let Ok(tif) = serde_json::from_value::<TimeInForce>(json!(s)) {
            assert!(mapping::outbound_tif(tif).is_err());
        }
    }

    for (wire, canon) in doc["status"]["inbound"].as_object().unwrap() {
        let expected: OrderStatus = serde_json::from_value(canon.clone()).unwrap();
        assert_eq!(mapping::try_order_status(wire).unwrap(), expected);
    }
    for bad in doc["status"]["unsupported"].as_array().unwrap() {
        assert!(mapping::try_order_status(bad.as_str().unwrap()).is_err());
    }
}
