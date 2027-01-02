//! L2 pre-broker execution pipeline: SEBI scrip-freeze slicer ([`slicer`])
//! and OTR-aware resilient Smart Order Router ([`router`] / root re-exports).

pub mod cost;
pub mod health;
pub mod otr;
pub mod slicer;
pub mod sor;

/// Canonical router module namespace (`tantra_exec_router::{router, slicer}`).
pub mod router {
    pub use crate::{
        BrokerCostModel, BrokerRegistration, BrokerStatus, CircuitState, HealthConfig,
        HealthTracker, OtrBalanceConfig, OtrLedger, ParentChildOrder, RehydrateReport,
        ResilientRouter, RoutePolicy, RoutedAck, SorConfig, cost, health, otr, sor,
    };
}

pub use cost::BrokerCostModel;
pub use health::{CircuitState, HealthConfig, HealthTracker};
pub use otr::{OtrBalanceConfig, OtrLedger};
pub use sor::{
    BasketExecutionError, BasketExecutionReport, BasketOrderLeg, BrokerRegistration, BrokerStatus,
    ParentChildOrder, RehydrateReport, ResilientRouter, RoutePolicy, RoutedAck, SorConfig,
};
