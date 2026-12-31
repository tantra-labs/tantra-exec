//! Wire-token → canonical-enum mapping table tests.
//!
//! Every mapped Angel One token decodes to the documented canonical enum and
//! unknown tokens fall back to the documented default (PendingNew for status,
//! Buy for side, Nse for exchange, Market for order type).

use tantra_core::{Exchange, OrderSide, OrderStatus, OrderType, Price};
use tantra_exec_angelone::mapping;
use tantra_exec_core::{Product, ProductCodes};

#[test]
fn order_status_tokens() {
    assert_eq!(mapping::order_status("COMPLETE"), OrderStatus::Filled);
    assert_eq!(mapping::order_status("complete"), OrderStatus::Filled);
    assert_eq!(mapping::order_status("FILLED"), OrderStatus::Filled);
    assert_eq!(mapping::order_status("OPEN"), OrderStatus::New);
    assert_eq!(mapping::order_status("NEW"), OrderStatus::New);
    assert_eq!(mapping::order_status("PENDING"), OrderStatus::PendingNew);
    assert_eq!(
        mapping::order_status("TRIGGER PENDING"),
        OrderStatus::PendingNew
    );
    assert_eq!(mapping::order_status("CANCELLED"), OrderStatus::Cancelled);
    assert_eq!(mapping::order_status("CANCELED"), OrderStatus::Cancelled);
    assert_eq!(mapping::order_status("REJECTED"), OrderStatus::Rejected);
    // Unknown / transitional statuses fall back to PendingNew.
    assert_eq!(mapping::order_status("BOGUS"), OrderStatus::PendingNew);
    assert_eq!(mapping::order_status(""), OrderStatus::PendingNew);
}

#[test]
fn order_side_tokens() {
    assert_eq!(mapping::order_side("BUY"), OrderSide::Buy);
    assert_eq!(mapping::order_side("SELL"), OrderSide::Sell);
    // Unknown transaction types default to Buy (previous match-chain behavior).
    assert_eq!(mapping::order_side("BOGUS"), OrderSide::Buy);
    assert_eq!(mapping::order_side(""), OrderSide::Buy);
}

#[test]
fn exchange_tokens() {
    assert_eq!(mapping::exchange("NSE"), Exchange::Nse);
    assert_eq!(mapping::exchange("BSE"), Exchange::Bse);
    assert_eq!(mapping::exchange("NFO"), Exchange::Nfo);
    assert_eq!(mapping::exchange("MCX"), Exchange::Mcx);
    assert_eq!(mapping::exchange("CDS"), Exchange::Cds);
    assert_eq!(mapping::exchange("BOGUS"), Exchange::Nse);
}

#[test]
fn order_type_tokens_with_exact_prices() {
    let limit = mapping::order_type("LIMIT", Some(serde_json::json!("1450.50")), None).unwrap();
    assert_eq!(
        limit,
        OrderType::Limit(Price::from_rupees("1450.50").unwrap())
    );

    let stop_market =
        mapping::order_type("STOPLOSS_MARKET", None, Some(serde_json::json!("1440.25"))).unwrap();
    assert_eq!(
        stop_market,
        OrderType::StopLoss(Price::from_rupees("1440.25").unwrap())
    );

    let stop_limit = mapping::order_type(
        "STOPLOSS_LIMIT",
        Some(serde_json::json!("1451.00")),
        Some(serde_json::json!("1440.25")),
    )
    .unwrap();
    assert_eq!(
        stop_limit,
        OrderType::StopLimit {
            trigger: Price::from_rupees("1440.25").unwrap(),
            limit: Price::from_rupees("1451.00").unwrap(),
        }
    );

    assert_eq!(
        mapping::order_type("MARKET", None, None).unwrap(),
        OrderType::Market
    );
    assert_eq!(
        mapping::order_type("BOGUS", None, None).unwrap(),
        OrderType::Market
    );
}

#[test]
fn order_type_never_fabricates_missing_prices() {
    assert!(mapping::order_type("LIMIT", None, None).is_err());
    assert!(mapping::order_type("STOPLOSS_MARKET", Some(serde_json::json!("1.0")), None).is_err());
    assert!(mapping::order_type("STOPLOSS_LIMIT", Some(serde_json::json!("1.0")), None).is_err());
    assert_eq!(
        mapping::order_type(
            "MARKET",
            Some(serde_json::json!(0)),
            Some(serde_json::json!(0))
        )
        .unwrap(),
        OrderType::Market
    );
}

#[test]
fn product_type_round_trip() {
    for (token, product) in [
        ("DELIVERY", Product::Delivery),
        ("INTRADAY", Product::Intraday),
        ("CARRYFORWARD", Product::Normal),
        ("MARGIN", Product::Mtf),
    ] {
        assert_eq!(Product::from_angelone(token), Some(product));
        assert_eq!(product.angelone(), Some(token));
    }
    assert_eq!(Product::from_angelone("BOGUS"), None);
}

#[test]
fn golden_order_mapping_fixture_matches_rust_tables() {
    use serde_json::json;
    use tantra_core::TimeInForce;
    use tantra_exec_core::wiring::OrderTypeKind;

    let raw = include_str!("fixtures/order_mapping.json");
    let doc: serde_json::Value = serde_json::from_str(raw).expect("valid order_mapping.json");
    assert_eq!(doc["broker"], "angelone");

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
