//! # व्यापार・फल tantra-exec-slicer
//!
//! SEBI scrip-freeze-limit slicing and execution algorithms (plan §3.4, M3).
//!
//! Indian exchanges reject parent orders whose quantity exceeds the scrip freeze
//! limit (e.g. NIFTY 1800, BANKNIFTY 900). This crate decomposes parents into
//! permissible child orders and provides the iceberg and TWAP execution
//! algorithms. Every quantity path is exact `rust_decimal::Decimal` backend
//! arithmetic over integers — no floating point, ever.
//!
//! # Module map
//! - [`freeze`] — [`FreezeLimitSource`] port (backed by [`tantra_risk::SharedRiskEngine`])
//!   and CSV/JSON master-data loader ([`FreezeLimitCatalog`])
//! - [`slice`] — [`FreezeLimitSlicer`]: parent → `N = ⌈Q/Qfreeze⌉` children
//!   with deterministic, synchronized client IDs, plus the placement orchestrator
//! - [`iceberg`] — native (Kite variety `iceberg`) and synthetic iceberg
//!   engines with visible-quantity legging
//! - [`twap`] — time-weighted schedule with deterministic zero-float Gaussian
//!   jitter, injected [`SlicerClock`], crash-resumable [`ParentOrderStore`],
//!   and limit-chase re-pricing
//! - [`jitter`] — deterministic integer jitter source (mulberry32 / Irwin–Hall)
//!
//! # Domain purity
//! Planning functions ([`FreezeLimitSlicer::plan`], [`iceberg::native_leg_count`],
//! [`twap::TwapPlan::build`]) are pure: they take an explicit `start` timestamp,
//! never query the clock, and mutate nothing. Runtime orchestrators
//! ([`slice::place_slice_plan`], [`iceberg::run_synthetic_iceberg`],
//! [`twap::run_twap`], [`twap::run_twap_with`]) drive a
//! [`tantra_exec_core::BrokerExecutor`] + [`tantra_exec_core::ExecutionStream`]
//! pair with injected clock & durable state store.

pub mod freeze;
pub mod iceberg;
pub mod jitter;
pub mod slice;
pub mod twap;

pub use freeze::{
    FreezeLimit, FreezeLimitCatalog, FreezeLimitRecord, FreezeLimitSource, builtin_index_freezes,
};
pub use iceberg::{
    IcebergLegging, MAX_NATIVE_ICEBERG_LEGS, MIN_NATIVE_ICEBERG_LEGS, SyntheticIcebergOutcome,
    display_legs, native_leg_count, place_native_iceberg, run_synthetic_iceberg,
};
pub use jitter::JitterSource;
pub use slice::{
    FreezeLimitSlicer, SliceLeg, SlicePlan, deterministic_leg_client_id, place_slice_plan,
    plan_against_limit,
};
pub use twap::{
    FileParentOrderStore, InMemoryParentOrderStore, ParentLegState, ParentLegStatus,
    ParentOrderState, ParentOrderStore, SlicerClock, SystemSlicerClock, TwapChase, TwapConfig,
    TwapLeg, TwapOutcome, TwapPlan, run_twap, run_twap_with,
};

// Canonical domain re-exports for caller convenience.
pub use tantra_core::{Exchange, OrderRequest, Price, Quantity};
pub use tantra_exec_core::{BrokerError, BrokerExecutor, ExecutionStream};
