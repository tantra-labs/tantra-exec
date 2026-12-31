//! Gap 0022 item 5: incremental VWAP of a partial fill from cumulative broker averages.

use proptest::prelude::*;
use rust_decimal::Decimal;
use tantra_core::Price;
use tantra_exec_core::incremental_fill_price;

fn p(s: &str) -> Price {
    Price::from_rupees(s).unwrap()
}

#[test]
fn table() {
    // First fill: cumulative average is the increment's price.
    assert_eq!(
        incremental_fill_price(0, None, 40, p("100")),
        Some(p("100"))
    );
    // 40 @ 100 then cumulative 100 @ 101 => next 60 averaged 6100/60, not 101.
    let next = incremental_fill_price(40, Some(p("100")), 100, p("101")).unwrap();
    assert_eq!(next.value(), Decimal::from(6100) / Decimal::from(60));
    assert_ne!(next, p("101"), "must not reuse the cumulative average");
    // Same-priced fills keep the price.
    assert_eq!(
        incremental_fill_price(10, Some(p("50")), 30, p("50")),
        Some(p("50"))
    );
    // Unknown prior average (post-reconnect seed): best effort is the cumulative average.
    assert_eq!(incremental_fill_price(10, None, 30, p("55")), Some(p("55")));
    // No new quantity, or inconsistent data producing a non-positive price.
    assert_eq!(incremental_fill_price(30, Some(p("50")), 30, p("50")), None);
    assert_eq!(incremental_fill_price(30, Some(p("50")), 20, p("50")), None);
    assert_eq!(
        incremental_fill_price(10, Some(p("100")), 20, p("40")),
        None
    );
}

proptest! {
    /// Two real fills (q1@a, q2@b) reported cumulatively reproduce b exactly (to rounding).
    #[test]
    fn two_step_fill_recovers_second_leg(
        q1 in 1u64..10_000, q2 in 1u64..10_000,
        a in 1u32..100_000, b in 1u32..100_000,
    ) {
        let a = Decimal::new(a as i64, 2);
        let b = Decimal::new(b as i64, 2);
        let cum = (Decimal::from(q1) * a + Decimal::from(q2) * b) / Decimal::from(q1 + q2);
        let got = incremental_fill_price(
            q1, Some(Price::try_new(a).unwrap()), q1 + q2, Price::try_new(cum).unwrap(),
        ).unwrap();
        // Cumulative average carries limited decimal precision; allow a tiny tolerance.
        let tol = Decimal::new(1, 12) * Decimal::from(q1 + q2) / Decimal::from(q2);
        prop_assert!((got.value() - b).abs() <= tol * b.max(Decimal::ONE));
    }
}
