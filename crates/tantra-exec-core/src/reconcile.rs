//! Order-book reconciliation over a push [`ExecutionStream`].
//!
//! [`ReconcilingStream`] wraps a broker stream. On start, and after every
//! transport reconnect, it diffs the broker order book against what the
//! consumer has already seen and synthesizes the missed fills / terminal
//! events, tagged [`EventSource::Reconciled`]. Fills whose client order id or
//! price cannot be established surface as explicit `Unmatched` events.

use std::collections::{HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use tantra_core::ports::FeeSchedulePort;
use tantra_core::uuid::Uuid;
use tantra_core::{AlgoId, FeeBreakdown, FillReport, Money, OrderStatus, Price, Quantity};

use crate::correlation::{CorrelationKey, OrderCorrelationStore};
use crate::error::BrokerError;
use crate::executor::BrokerExecutor;
use crate::fees::{FillFeeInput, prorate_breakdown, prorate_money, resolve_fill_fees};
use crate::stream::{BrokerExecutionEvent, ExecutionStream, UnmatchedOrderUpdate, UnmatchedReason};
use crate::tag::DecodedOrderTag;
use crate::types::{BrokerTrade, OrderSnapshot};

/// Above this many tracked orders, terminal orders are evicted.
const KNOWN_PRUNE_THRESHOLD: usize = 16_384;
const RECONCILED_NOTE: &str = "reconciled from order book";

/// Where an event came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventSource {
    /// Pushed live by the broker transport.
    Stream,
    /// Synthesized from the broker's own trade book (exact price and time).
    Reconciled,
    /// Derived from an order-book diff (average-price arithmetic); the price
    /// is an estimate because the trade book was unavailable or inconsistent.
    ReconciledEstimate,
}

/// An execution event with its provenance.
#[derive(Debug, Clone)]
pub struct SourcedEvent {
    /// The event.
    pub event: BrokerExecutionEvent,
    /// Its provenance.
    pub source: EventSource,
}

#[derive(Debug, Clone)]
struct KnownOrder {
    status: OrderStatus,
    filled: Decimal,
    /// Sum of `price * quantity` over observed fills.
    notional: Decimal,
    /// False once a stream fill with an unknown (zero) price was folded into
    /// `notional`; a missed-fill price cannot then be derived.
    notional_trusted: bool,
    /// SEBI algo id of the order, learned from stream fills or seeded.
    algo_id: Option<AlgoId>,
}

impl Default for KnownOrder {
    fn default() -> Self {
        Self {
            status: OrderStatus::PendingNew,
            filled: Decimal::ZERO,
            notional: Decimal::ZERO,
            notional_trusted: true,
            algo_id: None,
        }
    }
}

/// Stream wrapper that heals gaps by reconciling against the order book.
pub struct ReconcilingStream<S> {
    inner: S,
    executor: Arc<dyn BrokerExecutor>,
    store: Arc<dyn OrderCorrelationStore>,
    account: String,
    known: HashMap<String, KnownOrder>,
    pending: VecDeque<SourcedEvent>,
    needs_reconcile: bool,
    fee_estimator: Option<Arc<dyn FeeSchedulePort>>,
}

impl<S: ExecutionStream> ReconcilingStream<S> {
    /// Wrap `inner`; the first poll reconciles against the order book.
    pub fn new(
        inner: S,
        executor: Arc<dyn BrokerExecutor>,
        store: Arc<dyn OrderCorrelationStore>,
        account: impl Into<String>,
    ) -> Self {
        Self {
            inner,
            executor,
            store,
            account: account.into(),
            known: HashMap::new(),
            pending: VecDeque::new(),
            needs_reconcile: true,
            fee_estimator: None,
        }
    }

    /// Attach an optional statutory [`FeeSchedulePort`] used to populate
    /// reconciled fill fees when the broker trade book omits them or when
    /// fills are derived from order-book snapshots.
    #[must_use]
    pub fn with_fee_estimator(mut self, estimator: Arc<dyn FeeSchedulePort>) -> Self {
        self.fee_estimator = Some(estimator);
        self
    }

    /// Seed the consumer's persisted view of an order after a restart.
    pub fn seed_known(
        &mut self,
        order_id: impl Into<String>,
        status: OrderStatus,
        filled: Quantity,
        average_price: Option<Price>,
    ) {
        let order_id = order_id.into();
        let filled_d = filled.value();
        let notional = average_price
            .map(|p| p.value() * filled_d)
            .unwrap_or(Decimal::ZERO);
        self.inner.seed_cumulative_fill(&order_id, filled);
        // Keep an algo id seeded before this call (`seed_algo_id`).
        let algo_id = self.known.get(&order_id).and_then(|k| k.algo_id.clone());
        self.known.insert(
            order_id,
            KnownOrder {
                status,
                filled: filled_d,
                notional,
                notional_trusted: true,
                algo_id,
            },
        );
    }

    /// Seed the algo id of an order after a restart; reconciled fills of the
    /// order carry it. Broker tags hold only the client id, so it cannot be
    /// recovered from the order book.
    pub fn seed_algo_id(&mut self, order_id: impl Into<String>, algo_id: AlgoId) {
        self.known.entry(order_id.into()).or_default().algo_id = Some(algo_id);
    }

    fn key(&self, order_id: &str) -> CorrelationKey {
        CorrelationKey::new(self.account.clone(), order_id)
    }

    fn resolve_client(&self, snap: &OrderSnapshot) -> Option<Uuid> {
        if let Some(id) = snap.client_order_id.filter(|id| !id.is_nil()) {
            return Some(id);
        }
        if let Some(id) = snap
            .tag
            .as_deref()
            .and_then(DecodedOrderTag::decode)
            .and_then(|t| t.exact_uuid())
            .filter(|id| !id.is_nil())
        {
            return Some(id);
        }
        match self.store.resolve(&self.key(&snap.order_id)) {
            Ok(id) => id.filter(|id| !id.is_nil()),
            Err(err) => {
                tracing::warn!(%err, order_id = %snap.order_id, "order correlation store resolve failed");
                None
            }
        }
    }

    fn push(&mut self, event: BrokerExecutionEvent) {
        self.push_as(event, EventSource::Reconciled);
    }

    fn push_as(&mut self, event: BrokerExecutionEvent, source: EventSource) {
        self.pending.push_back(SourcedEvent { event, source });
    }

    /// Diff the broker order book against the known view and queue the
    /// missed events. Returns the number of queued events.
    pub async fn reconcile(&mut self) -> Result<usize, BrokerError> {
        let book = self.executor.fetch_order_book().await?;
        let before = self.pending.len();
        let listed: HashSet<String> = book.iter().map(|s| s.order_id.clone()).collect();
        for snap in book {
            // Only our own orders are worth a trade-book read (rate budget).
            let client = self.resolve_client(&snap);
            let trades = match client {
                Some(_) => self.trades_for(&snap).await,
                None => None,
            };
            self.reconcile_one(snap, client, trades);
        }
        // Terminal orders the broker no longer lists cannot be re-diffed.
        self.known
            .retain(|id, k| !(k.status.is_terminal() && !listed.contains(id)));
        // Hard cap: trades a theoretical re-emission (a pruned terminal order
        // still listed by the broker could be re-diffed) for bounded memory;
        // ledger fill-id dedupe is the backstop. Never drops live orders.
        if self.known.len() > KNOWN_PRUNE_THRESHOLD {
            let excess = self.known.len() - KNOWN_PRUNE_THRESHOLD;
            let victims: Vec<String> = self
                .known
                .iter()
                .filter(|(_, k)| k.status.is_terminal())
                .map(|(id, _)| id.clone())
                .take(excess)
                .collect();
            for id in victims {
                self.known.remove(&id);
            }
        }
        Ok(self.pending.len() - before)
    }

    /// The broker's trades of an order whose filled quantity grew, when they
    /// add up exactly to the snapshot; `None` means fall back to the estimate.
    async fn trades_for(&self, snap: &OrderSnapshot) -> Option<Vec<BrokerTrade>> {
        let known = self
            .known
            .get(&snap.order_id)
            .map_or(Decimal::ZERO, |k| k.filled);
        let total = snap.filled_quantity.value();
        if total <= known {
            return None;
        }
        let mut trades = match self.executor.fetch_trades(&snap.order_id).await {
            Ok(t) => t,
            Err(err) => {
                tracing::debug!(%err, order_id = %snap.order_id, "trade book unavailable; deriving fill");
                return None;
            }
        };
        let sum: Decimal = trades.iter().map(|t| t.quantity.value()).sum();
        if sum != total || trades.iter().any(|t| t.quantity.value().is_zero()) {
            return None;
        }
        trades.sort_by(|a, b| {
            a.timestamp
                .cmp(&b.timestamp)
                .then_with(|| a.trade_id.cmp(&b.trade_id))
        });
        Some(trades)
    }

    fn reconcile_one(
        &mut self,
        snap: OrderSnapshot,
        client: Option<Uuid>,
        trades: Option<Vec<BrokerTrade>>,
    ) {
        let key = self.key(&snap.order_id);
        if let Some(id) = client
            && let Err(err) = self.store.record(&key, id)
        {
            tracing::warn!(%err, order_id = %snap.order_id, "order correlation store write failed");
        }
        let mut state = self.known.get(&snap.order_id).cloned().unwrap_or_default();
        let new_filled = snap.filled_quantity.value();

        if new_filled > state.filled {
            let mut advance = true;
            let delta = new_filled - state.filled;
            let unmatched = |reason| {
                BrokerExecutionEvent::Unmatched(UnmatchedOrderUpdate {
                    order_id: snap.order_id.clone(),
                    tag: snap.tag.clone(),
                    status: snap.status,
                    cumulative_filled: snap.filled_quantity,
                    reason,
                    timestamp: snap.timestamp,
                })
            };
            let avg = snap.average_price.map(|p| p.value());
            match client {
                None => {
                    self.push(unmatched(UnmatchedReason::UnknownOrder));
                }
                Some(client_order_id) => {
                    let algo_id = state.algo_id.clone().unwrap_or_else(|| AlgoId::new(""));
                    // The broker order record's product; Delivery when it
                    // reports none (core plan 0009).
                    let product = snap.product.unwrap_or(tantra_core::Product::Delivery);
                    let estimator = self.fee_estimator.as_deref();
                    let make =
                        |price: Price,
                         quantity: Quantity,
                         cumulative: Decimal,
                         ts,
                         broker_fee: Option<Money>,
                         broker_breakdown: Option<FeeBreakdown>| {
                            let (fee, fee_breakdown) = resolve_fill_fees(FillFeeInput {
                                broker_fee,
                                broker_breakdown,
                                estimator,
                                instrument: &snap.instrument,
                                side: snap.side,
                                price,
                                quantity,
                                product,
                            });
                            FillReport {
                                fill_id: format!("{}:{}", snap.order_id, cumulative.normalize()),
                                order_id: snap.order_id.clone(),
                                client_order_id: client_order_id.into(),
                                instrument: snap.instrument.clone(),
                                side: snap.side,
                                price,
                                quantity,
                                algo_id: algo_id.clone(),
                                timestamp: ts,
                                correlation_id: None,
                                client_id: None,
                                account_id: None,
                                fee,
                                fee_breakdown,
                                trace_context: None,
                                product,
                            }
                        };
                    // Exact path: one fill per trade beyond the known quantity.
                    let mut exact: Vec<FillReport> = Vec::new();
                    let mut exact_ok = trades.is_some();
                    let mut exact_notional = Decimal::ZERO;
                    if let Some(trades) = &trades {
                        let mut cum = Decimal::ZERO;
                        for t in trades {
                            exact_notional += t.price.value() * t.quantity.value();
                            let before = cum;
                            cum += t.quantity.value();
                            if cum <= state.filled {
                                continue;
                            }
                            let take = cum - before.max(state.filled);
                            let (trade_fee, trade_bd) = if take == t.quantity.value() {
                                (t.fee, t.fee_breakdown)
                            } else {
                                (
                                    t.fee
                                        .and_then(|f| prorate_money(f, take, t.quantity.value())),
                                    t.fee_breakdown.and_then(|bd| {
                                        prorate_breakdown(bd, take, t.quantity.value())
                                    }),
                                )
                            };
                            match Quantity::try_new(take) {
                                Ok(q) => exact.push(make(
                                    t.price,
                                    q,
                                    cum,
                                    t.timestamp,
                                    trade_fee,
                                    trade_bd,
                                )),
                                Err(_) => {
                                    exact_ok = false;
                                    break;
                                }
                            }
                        }
                    }
                    if exact_ok && !exact.is_empty() {
                        for fill in exact {
                            self.push(BrokerExecutionEvent::Fill(fill));
                        }
                        advance = true;
                        state.notional = exact_notional;
                        state.notional_trusted = true;
                    } else {
                        let derived = avg
                            .filter(|_| state.filled.is_zero() || state.notional_trusted)
                            .and_then(|a| a.checked_mul(new_filled))
                            .and_then(|total| total.checked_sub(state.notional))
                            .and_then(|missed| missed.checked_div(delta))
                            .filter(|p| !p.is_sign_negative())
                            .and_then(|p| Price::try_new(p).ok())
                            .zip(Quantity::try_new(delta).ok());
                        match derived {
                            None => {
                                // No fill emitted: do not advance, so a later
                                // price still yields the fill.
                                advance = false;
                                self.push(unmatched(UnmatchedReason::MissingFillPrice));
                            }
                            Some((price, quantity)) => {
                                let fill =
                                    make(price, quantity, new_filled, snap.timestamp, None, None);
                                self.push_as(
                                    BrokerExecutionEvent::Fill(fill),
                                    EventSource::ReconciledEstimate,
                                );
                                if let Some(a) = avg {
                                    state.notional = a * new_filled;
                                    state.notional_trusted = true;
                                }
                            }
                        }
                    }
                }
            }
            if client.is_none()
                && let Some(a) = avg
            {
                state.notional = a * new_filled;
                state.notional_trusted = true;
            }
            if advance {
                state.filled = new_filled;
                self.inner
                    .seed_cumulative_fill(&snap.order_id, snap.filled_quantity);
            }
        }

        if !state.status.is_terminal() {
            match snap.status {
                OrderStatus::Cancelled => self.push(BrokerExecutionEvent::OrderCancelled {
                    order_id: snap.order_id.clone(),
                    reason: Some(RECONCILED_NOTE.into()),
                }),
                OrderStatus::Expired => self.push(BrokerExecutionEvent::OrderCancelled {
                    order_id: snap.order_id.clone(),
                    reason: Some(format!("expired ({RECONCILED_NOTE})")),
                }),
                OrderStatus::Rejected => self.push(BrokerExecutionEvent::OrderRejected {
                    order_id: Some(snap.order_id.clone()),
                    reason: RECONCILED_NOTE.into(),
                }),
                _ => {}
            }
        }
        state.status = snap.status;
        if snap.status.is_terminal()
            && let Err(err) = self.store.remove(&key)
        {
            tracing::warn!(%err, order_id = %snap.order_id, "order correlation store remove failed");
        }
        self.known.insert(snap.order_id, state);
    }

    /// Drop or trim a live fill already covered by `known` (fill ids carry
    /// the cumulative filled quantity after the fill: `{order_id}:{cum}`).
    fn trim_stream_fill(&self, event: BrokerExecutionEvent) -> Option<BrokerExecutionEvent> {
        let BrokerExecutionEvent::Fill(mut fill) = event else {
            return Some(event);
        };
        let cumulative = fill
            .fill_id
            .rsplit_once(':')
            .and_then(|(_, suffix)| Decimal::from_str(suffix).ok());
        if let (Some(cumulative), Some(known)) = (cumulative, self.known.get(&fill.order_id)) {
            if cumulative <= known.filled {
                return None;
            }
            let fresh = cumulative - known.filled;
            if fill.quantity.value() > fresh {
                match Quantity::try_new(fresh) {
                    Ok(q) => fill.quantity = q,
                    Err(_) => return None,
                }
            }
        }
        Some(BrokerExecutionEvent::Fill(fill))
    }

    fn track_stream_event(&mut self, event: &BrokerExecutionEvent) {
        match event {
            BrokerExecutionEvent::Fill(fill) => {
                let k = self.known.entry(fill.order_id.clone()).or_default();
                if !fill.algo_id.as_str().is_empty() {
                    k.algo_id = Some(fill.algo_id.clone());
                }
                k.filled += fill.quantity.value();
                k.notional += fill.price.value() * fill.quantity.value();
                if fill.price.value().is_zero() {
                    k.notional_trusted = false;
                }
                if !k.status.is_terminal() {
                    k.status = OrderStatus::PartiallyFilled;
                }
                if !fill.client_order_id.is_nil() {
                    let key = CorrelationKey::new(self.account.clone(), fill.order_id.clone());
                    if let Err(err) = self.store.record(&key, fill.client_order_id.as_uuid()) {
                        tracing::warn!(%err, order_id = %key.broker_order_id, "order correlation store write failed");
                    }
                }
            }
            BrokerExecutionEvent::OrderAck(ack) => {
                let k = self.known.entry(ack.order_id.clone()).or_default();
                k.status = ack.status;
                if !ack.client_order_id.is_nil() {
                    let key = CorrelationKey::new(self.account.clone(), ack.order_id.clone());
                    if let Err(err) = self.store.record(&key, ack.client_order_id.as_uuid()) {
                        tracing::warn!(%err, order_id = %key.broker_order_id, "order correlation store write failed");
                    }
                }
            }
            BrokerExecutionEvent::OrderCancelled { order_id, .. } => {
                // Tombstone: keep filled/notional so a later book diff does
                // not re-emit fills already seen.
                self.known.entry(order_id.clone()).or_default().status = OrderStatus::Cancelled;
                if let Err(err) = self.store.remove(&self.key(order_id)) {
                    tracing::warn!(%err, %order_id, "order correlation store remove failed");
                }
            }
            BrokerExecutionEvent::OrderRejected {
                order_id: Some(order_id),
                ..
            } => {
                self.known.entry(order_id.clone()).or_default().status = OrderStatus::Rejected;
                if let Err(err) = self.store.remove(&self.key(order_id)) {
                    tracing::warn!(%err, %order_id, "order correlation store remove failed");
                }
            }
            _ => {}
        }
    }

    async fn run_reconcile(&mut self) -> Result<(), BrokerError> {
        self.needs_reconcile = false;
        if let Err(e) = self.reconcile().await {
            self.needs_reconcile = true;
            return Err(e);
        }
        Ok(())
    }

    /// Next event with provenance. Reconciled events precede live ones.
    pub async fn next_sourced(&mut self) -> Result<SourcedEvent, BrokerError> {
        loop {
            if self.needs_reconcile || self.inner.take_reconnected() {
                self.run_reconcile().await?;
            }
            if let Some(ev) = self.pending.pop_front() {
                return Ok(ev);
            }
            let event = self.inner.next_event().await?;
            let reconnected = self.inner.take_reconnected();
            let event = self.trim_stream_fill(event);
            if let Some(ev) = &event {
                self.track_stream_event(ev);
            }
            if reconnected {
                self.run_reconcile().await?;
                if let Some(event) = event {
                    self.pending.push_back(SourcedEvent {
                        event,
                        source: EventSource::Stream,
                    });
                }
                continue;
            }
            if let Some(event) = event {
                return Ok(SourcedEvent {
                    event,
                    source: EventSource::Stream,
                });
            }
        }
    }
}

#[async_trait]
impl<S: ExecutionStream> ExecutionStream for ReconcilingStream<S> {
    async fn next_event(&mut self) -> Result<BrokerExecutionEvent, BrokerError> {
        self.next_sourced().await.map(|s| s.event)
    }

    fn take_reconnected(&mut self) -> bool {
        self.inner.take_reconnected()
    }

    fn seed_cumulative_fill(&mut self, order_id: &str, cumulative_filled: Quantity) {
        self.inner.seed_cumulative_fill(order_id, cumulative_filled);
    }
}
