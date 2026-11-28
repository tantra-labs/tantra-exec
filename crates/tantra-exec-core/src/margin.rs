//! Broker basket-margin preview types.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tantra_core::Money;

use crate::error::BrokerError;

/// Broker basket-margin preview for a set of orders (gap 0013).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BasketMarginEstimate {
    /// Sum of each leg's standalone margin.
    pub initial_margin: Money,
    /// Margin for the basket after spread/hedge benefit.
    pub final_margin: Money,
    /// Per-leg standalone margin, in input order.
    pub per_leg: Vec<Money>,
}

impl BasketMarginEstimate {
    /// Validate and build an estimate.
    ///
    /// All amounts must share one currency and be non-negative. `final <= initial` is not
    /// required: brokers may report a higher final margin when existing positions are considered.
    ///
    /// # Errors
    /// [`BrokerError::InvalidRequest`] on currency mismatch or a negative amount.
    pub fn try_new(
        initial_margin: Money,
        final_margin: Money,
        per_leg: Vec<Money>,
    ) -> Result<Self, BrokerError> {
        let currency = initial_margin.currency();
        for m in [&initial_margin, &final_margin]
            .into_iter()
            .chain(per_leg.iter())
        {
            if m.currency() != currency {
                return Err(BrokerError::InvalidRequest(
                    "basket margin estimate mixes currencies".into(),
                ));
            }
            if m.amount().is_sign_negative() && !m.amount().is_zero() {
                return Err(BrokerError::InvalidRequest(
                    "basket margin estimate contains a negative amount".into(),
                ));
            }
        }
        Ok(Self {
            initial_margin,
            final_margin,
            per_leg,
        })
    }

    /// `initial - final`, floored at zero.
    pub fn hedge_benefit(&self) -> Money {
        let currency = self.initial_margin.currency();
        match self.initial_margin.checked_sub(self.final_margin) {
            Ok(diff) if diff.amount().is_sign_positive() && !diff.amount().is_zero() => diff,
            _ => Money::zero(currency),
        }
    }
}
