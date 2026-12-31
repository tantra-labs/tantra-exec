//! # व्यापार・निष्पादन tantra-exec-core
//!
//! Canonical broker execution interfaces for the व्यापार (tantra-exec) subsystem:
//! exact-decimal domain types, the `BrokerExecutor` trait v2, push-based
//! [`ExecutionStream`], the canonical Indian [`Product`] taxonomy, and the
//! prioritized [`TokenBucketRateLimiter`] queue used to shield every broker
//! adapter from HTTP 429 bans.
//!
//! # Module map
//! - [`bracket`] — bracket-order (SL / multi-target / trailing-stop) contract & tracker
//! - [`types`] — [`Product`], broker health, order snapshots, positions, margins
//! - [`tag`] — shared idempotent wire correlation [`OrderTag`] codec & registry
//! - [`order_norm`] — [`InstrumentSpec`], [`ValidatedOrder`], tick/lot & SEBI algo validation
//! - [`executor`] — [`BrokerExecutor`] trait v2, [`RiskGatedExecutor`], mock adapter
//! - [`stream`] — [`ExecutionStream`] push trait + channel transport
//! - [`ratelimit`] — prioritized token bucket + [`RateLimitedBroker`] wrapper
//! - [`wiring`] — table-driven broker wire-token → canonical-enum mapping
//! - [`decimal`] — exact decimal wire formatting (no floats, ever)
//! - [`error`] — [`BrokerError`] taxonomy

pub mod audit;
pub mod bracket;
pub mod correlation;
pub mod decimal;
pub mod error;
pub mod executor;
pub mod fees;
pub mod fill_price;
pub mod margin;
pub mod order_norm;
pub mod ratelimit;
pub mod reconcile;
pub mod sequencing;
pub mod session_lease;
pub mod sim;
pub mod stream;
pub mod tag;
pub mod telemetry;
pub mod types;
pub mod wire;
pub mod wiring;

pub use audit::{AuditEvent, AuditSink, AuditSinkError, FanOutAuditSink, RiskBreachEvent};
pub use bracket::{
    BracketCapabilities, BracketError, BracketEvent, BracketOrderSpec, BracketTicket,
    BracketTracker, FillRecord, StopUpdate, stop_client_order_id,
};
pub use correlation::{CorrelationKey, InMemoryOrderCorrelationStore, OrderCorrelationStore};
pub use decimal::{format_fixed_exact, quantity_to_u32_exact};
pub use error::BrokerError;
pub use executor::{
    BrokerExecutor, IcebergOrderExecutor, MockBrokerExecutor, RiskGatedExecutor,
    cancel_by_order_id, cancel_request_from_book, modify_by_order_id, resolve_venue_order_id,
    validate_native_legs,
};
pub use fees::{
    FillFeeInput, WireFeeFields, infer_instrument_kind, map_fee_product, prorate_breakdown,
    prorate_money, resolve_fill_fees,
};
pub use fill_price::incremental_fill_price;
pub use margin::BasketMarginEstimate;
pub use order_norm::{
    ALGO_ID_MAX_LEN, InstrumentSpec, TickRounding, ValidatedOrder, normalize_order, round_to_tick,
    validate_algo_id, validate_lot, validate_order, validate_tick_aligned,
};
pub use ratelimit::{
    BrokerRateCatalog, DEFAULT_MAX_WAIT, InMemoryRateLimitStore, RateClass, RateClock,
    RateLimitKey, RateLimitStore, RateLimitedBroker, RateLimiterConfig, RequestPriority,
    TokenBucketRateLimiter, TokioRateClock,
};
pub use reconcile::{EventSource, ReconcilingStream, SourcedEvent};
pub use sequencing::sequence_hedged_spread_legs;
pub use session_lease::InMemorySessionLease;
pub use sim::{SimExecutionPort, SimOpenOrder};
pub use stream::{
    BrokerExecutionEvent, ChannelExecutionStream, ExecutionEventSink, ExecutionStream,
    UnmatchedOrderUpdate, UnmatchedReason,
};
pub use tag::{
    ANGELONE_TAG_MAX_LEN, DecodedOrderTag, KITE_TAG_MAX_LEN, OrderTag, OrderTagRegistry,
    UPSTOX_TAG_MAX_LEN,
};
pub use types::{
    BrokerHealth, BrokerHolding, BrokerMargins, BrokerPosition, BrokerTrade, OrderSnapshot,
    PositionSide, ProductCodes, SessionHealth,
};
pub use wiring::{BrokerEnumMap, OrderTypeKind};

// Canonical domain re-exports (unified strictly on tantra-core).
pub use tantra_core::{
    Exchange, FillReport, InstrumentId, Money, OrderAck, OrderRequest, OrderSide, OrderStatus,
    OrderType, Price, PriceBand, Product, Quantity, TimeInForce,
};
pub use tantra_risk::{RiskEngine, RiskRefusal};
