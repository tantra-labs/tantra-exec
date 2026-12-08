//! NSE F&O SPAN + exposure margin model and portfolio basket estimator.
//!
//! Pure deterministic `Decimal`-only domain module (zero I/O, zero wall clock).
//! Risk parameters may come either from NSE SPAN CSV/JSON files (per-contract
//! 16-scenario risk arrays or parametric `span + exposure` rates keyed by
//! `(InstrumentId, NaiveDate)`) or via a custom [`SpanMarginProvider`] port.

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;

use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize};

use tantra_core::{Exchange, InstrumentId, OrderSide};

use crate::lifecycle::ExchangeError;

/// Contract family determining buyer-side margin treatment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpanContractKind {
    /// Option contract: buyers pay option premium; writers post SPAN + exposure.
    Option,
    /// Futures contract: both longs and shorts post SPAN + exposure.
    Futures,
}

impl SpanContractKind {
    /// Infer contract kind from a standard Indian derivative symbol (`...CE` / `...PE`).
    #[must_use]
    pub fn infer(instrument: &InstrumentId) -> Self {
        let sym = instrument.symbol();
        if sym.ends_with("CE") || sym.ends_with("PE") {
            Self::Option
        } else {
            Self::Futures
        }
    }
}

/// Risk-parameter record for one F&O contract on one trade date.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpanContractRisk {
    /// Contract identifier (e.g. `NFO:NIFTY26DEC24200CE`).
    pub instrument: InstrumentId,
    /// Trading date (`YYYY-MM-DD`) the risk parameters apply to.
    pub trade_date: NaiveDate,
    /// Underlying group key used to net spread / hedge offsets (e.g. `NIFTY`).
    pub underlying: String,
    /// Option vs Futures buyer-side margin treatment.
    pub kind: SpanContractKind,
    /// Initial SPAN scan risk per unit (INR per share/unit, >= 0).
    pub span_margin_per_unit: Decimal,
    /// SEBI Exposure / ELM charge per unit (INR per share/unit, >= 0).
    pub exposure_margin_per_unit: Decimal,
    /// Minimum SPAN charge per short option unit when scenario net risk is lower (>= 0).
    pub short_option_minimum_per_unit: Decimal,
    /// Fractional spread/hedge discount (`0..=1`) applied when `risk_array` is `None`.
    pub hedge_credit_rate: Decimal,
    /// Optional 16-scenario unit value changes (ΔV per +1 long unit) for exact
    /// linear portfolio SPAN scanning across legs sharing `underlying`.
    pub risk_array: Option<[Decimal; 16]>,
}

/// Port providing NSE SPAN + exposure risk parameters keyed by contract and trade date.
pub trait SpanMarginProvider: Send + Sync {
    /// Look up the risk parameters for `instrument` on `trade_date`.
    fn contract_risk(
        &self,
        instrument: &InstrumentId,
        trade_date: NaiveDate,
    ) -> Option<SpanContractRisk>;
}

/// Canonical `(Exchange, upper-case symbol, trade_date)` fallback key.
fn canonical_key(
    instrument: &InstrumentId,
    trade_date: NaiveDate,
) -> (Exchange, String, NaiveDate) {
    (
        instrument.exchange(),
        instrument.symbol().trim().to_ascii_uppercase(),
        trade_date,
    )
}

/// In-memory [`SpanMarginProvider`] loadable from CSV or JSON risk-parameter files.
#[derive(Debug, Clone, Default)]
pub struct SpanRiskTable {
    exact: HashMap<(InstrumentId, NaiveDate), SpanContractRisk>,
    canonical: HashMap<(Exchange, String, NaiveDate), SpanContractRisk>,
}

impl SpanRiskTable {
    /// Empty SPAN parameter table.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of distinct canonical `(contract, trade_date)` entries loaded.
    #[must_use]
    pub fn len(&self) -> usize {
        self.canonical.len()
    }

    /// True when no risk parameters are loaded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.canonical.is_empty()
    }

    /// Validate and insert one contract risk record.
    pub fn insert(&mut self, mut risk: SpanContractRisk) -> Result<(), ExchangeError> {
        risk.underlying = risk.underlying.trim().to_ascii_uppercase();
        if risk.underlying.is_empty() {
            return Err(ExchangeError::Invalid(
                "SPAN risk record has empty underlying".into(),
            ));
        }
        if risk.span_margin_per_unit < Decimal::ZERO
            || risk.exposure_margin_per_unit < Decimal::ZERO
            || risk.short_option_minimum_per_unit < Decimal::ZERO
        {
            return Err(ExchangeError::Invalid(format!(
                "SPAN margin rates cannot be negative for {}",
                risk.instrument
            )));
        }
        if risk.hedge_credit_rate < Decimal::ZERO || risk.hedge_credit_rate > Decimal::ONE {
            return Err(ExchangeError::Invalid(format!(
                "SPAN hedge_credit_rate {} out of [0, 1] for {}",
                risk.hedge_credit_rate, risk.instrument
            )));
        }
        let key = canonical_key(&risk.instrument, risk.trade_date);
        self.exact
            .insert((risk.instrument.clone(), risk.trade_date), risk.clone());
        self.canonical.insert(key, risk);
        Ok(())
    }

    /// Parse NSE-style SPAN parameter CSV.
    ///
    /// Recognized columns (case-insensitive):
    /// `SYMBOL`/`INSTRUMENT`/`TRADINGSYMBOL`, `EXCHANGE`/`SEGMENT`,
    /// `TRADE_DATE`/`DATE` (`YYYY-MM-DD`), `SPAN_PER_UNIT`/`SPAN`,
    /// `EXPOSURE_PER_UNIT`/`EXPOSURE`/`ELM`, plus optional `UNDERLYING`, `KIND`,
    /// `SOM_PER_UNIT`, `HEDGE_CREDIT_RATE`, and `RISK_ARRAY` (16 `|` or `;` separated decimals).
    pub fn from_csv(text: &str) -> Result<Self, ExchangeError> {
        let mut lines = text.lines();
        let header_line = lines
            .next()
            .ok_or_else(|| ExchangeError::Invalid("SPAN CSV: empty input".into()))?;
        let columns = parse_csv_row(header_line);
        let find = |names: &[&str]| -> Option<usize> {
            columns
                .iter()
                .position(|c| names.iter().any(|n| c.eq_ignore_ascii_case(n)))
        };

        let symbol_col = find(&["symbol", "tradingsymbol", "trading_symbol", "instrument"])
            .ok_or_else(|| ExchangeError::Invalid("SPAN CSV: no SYMBOL column".into()))?;
        let exchange_col = find(&["exchange", "segment"])
            .ok_or_else(|| ExchangeError::Invalid("SPAN CSV: no EXCHANGE column".into()))?;
        let date_col = find(&["trade_date", "date"])
            .ok_or_else(|| ExchangeError::Invalid("SPAN CSV: no TRADE_DATE column".into()))?;
        let span_col = find(&["span_per_unit", "span", "span_margin_per_unit"])
            .ok_or_else(|| ExchangeError::Invalid("SPAN CSV: no SPAN column".into()))?;
        let exposure_col = find(&[
            "exposure_per_unit",
            "exposure",
            "elm",
            "exposure_margin_per_unit",
        ])
        .ok_or_else(|| ExchangeError::Invalid("SPAN CSV: no EXPOSURE column".into()))?;
        let underlying_col = find(&["underlying", "underlying_symbol"]);
        let kind_col = find(&["kind", "instrument_type", "contract_kind"]);
        let som_col = find(&[
            "som_per_unit",
            "short_option_minimum",
            "short_option_minimum_per_unit",
        ]);
        let hedge_col = find(&["hedge_credit_rate", "spread_credit_rate", "hedge_credit"]);
        let array_col = find(&["risk_array", "span_array"]);

        let mut table = Self::new();
        for (idx, line) in lines.enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let row_num = idx + 2;
            let fields = parse_csv_row(line);
            let field = |col: usize, name: &str| -> Result<&str, ExchangeError> {
                fields.get(col).map(|s| s.trim()).ok_or_else(|| {
                    ExchangeError::Invalid(format!("SPAN CSV line {row_num}: missing {name}"))
                })
            };
            let exchange = parse_exchange(field(exchange_col, "exchange")?)?;
            let symbol = field(symbol_col, "symbol")?;
            let instrument = InstrumentId::try_new(exchange, symbol)
                .map_err(|e| ExchangeError::Invalid(format!("SPAN CSV line {row_num}: {e}")))?;
            let trade_date = NaiveDate::parse_from_str(field(date_col, "trade_date")?, "%Y-%m-%d")
                .map_err(|e| {
                    ExchangeError::Invalid(format!("SPAN CSV line {row_num} trade_date: {e}"))
                })?;
            let span_margin_per_unit = parse_decimal(field(span_col, "span_per_unit")?, row_num)?;
            let exposure_margin_per_unit =
                parse_decimal(field(exposure_col, "exposure_per_unit")?, row_num)?;
            let underlying = match underlying_col {
                Some(col) => {
                    let u = field(col, "underlying")?;
                    if u.is_empty() {
                        infer_underlying(instrument.symbol())
                    } else {
                        u.to_ascii_uppercase()
                    }
                }
                None => infer_underlying(instrument.symbol()),
            };
            let kind = match kind_col {
                Some(col) => {
                    let raw = field(col, "kind")?;
                    if raw.is_empty() {
                        SpanContractKind::infer(&instrument)
                    } else {
                        parse_kind(raw, row_num)?
                    }
                }
                None => SpanContractKind::infer(&instrument),
            };
            let short_option_minimum_per_unit = match som_col {
                Some(col) => {
                    let raw = field(col, "som_per_unit")?;
                    if raw.is_empty() {
                        Decimal::ZERO
                    } else {
                        parse_decimal(raw, row_num)?
                    }
                }
                None => Decimal::ZERO,
            };
            let hedge_credit_rate = match hedge_col {
                Some(col) => {
                    let raw = field(col, "hedge_credit_rate")?;
                    if raw.is_empty() {
                        Decimal::ZERO
                    } else {
                        parse_decimal(raw, row_num)?
                    }
                }
                None => Decimal::ZERO,
            };
            let risk_array = match array_col {
                Some(col) => {
                    let raw = field(col, "risk_array")?;
                    if raw.is_empty() {
                        None
                    } else {
                        Some(parse_risk_array(raw, row_num)?)
                    }
                }
                None => None,
            };

            table.insert(SpanContractRisk {
                instrument,
                trade_date,
                underlying,
                kind,
                span_margin_per_unit,
                exposure_margin_per_unit,
                short_option_minimum_per_unit,
                hedge_credit_rate,
                risk_array,
            })?;
        }
        Ok(table)
    }

    /// Parse SPAN contract risk records from JSON array.
    pub fn from_json(text: &str) -> Result<Self, ExchangeError> {
        let records: Vec<JsonSpanRow> = serde_json::from_str(text)
            .map_err(|e| ExchangeError::Invalid(format!("SPAN JSON: {e}")))?;
        let mut table = Self::new();
        for row in records {
            let exchange = parse_exchange(&row.exchange)?;
            let instrument = InstrumentId::try_new(exchange, &row.symbol)
                .map_err(|e| ExchangeError::Invalid(format!("SPAN JSON symbol: {e}")))?;
            let kind = match row.kind.as_deref() {
                Some(raw) => parse_kind(raw, 1)?,
                None => SpanContractKind::infer(&instrument),
            };
            let underlying = row
                .underlying
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| infer_underlying(instrument.symbol()));
            table.insert(SpanContractRisk {
                instrument,
                trade_date: row.trade_date,
                underlying,
                kind,
                span_margin_per_unit: row.span_per_unit,
                exposure_margin_per_unit: row.exposure_per_unit,
                short_option_minimum_per_unit: row.som_per_unit.unwrap_or(Decimal::ZERO),
                hedge_credit_rate: row.hedge_credit_rate.unwrap_or(Decimal::ZERO),
                risk_array: row.risk_array,
            })?;
        }
        Ok(table)
    }
}

impl SpanMarginProvider for SpanRiskTable {
    fn contract_risk(
        &self,
        instrument: &InstrumentId,
        trade_date: NaiveDate,
    ) -> Option<SpanContractRisk> {
        self.exact
            .get(&(instrument.clone(), trade_date))
            .cloned()
            .or_else(|| {
                self.canonical
                    .get(&canonical_key(instrument, trade_date))
                    .cloned()
            })
    }
}

/// One order leg submitted for basket-margin estimation.
#[derive(Debug, Clone)]
pub struct BasketMarginLeg<'a> {
    pub instrument: &'a InstrumentId,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub price: Decimal,
}

/// Exact decimal breakdown matching `BasketMarginEstimate`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BasketMarginBreakdown {
    pub initial_margin: Decimal,
    pub final_margin: Decimal,
    pub per_leg: Vec<Decimal>,
}

/// Compute total blocked initial margin across open portfolio positions using `provider` on `trade_date`.
///
/// Open **long options** do not consume blocked `used_margin` (premium was already paid in cash),
/// though they still contribute scenario / hedge offsets to open **short** positions on the
/// same underlying. Both long and short **futures**, and all short **options**, consume blocked margin.
pub fn compute_portfolio_blocked_margin(
    positions: &HashMap<InstrumentId, Decimal>,
    provider: &dyn SpanMarginProvider,
    trade_date: NaiveDate,
) -> Result<Decimal, ExchangeError> {
    let mut by_underlying: BTreeMap<String, Vec<(InstrumentId, Decimal, SpanContractRisk)>> =
        BTreeMap::new();
    for (inst, &qty) in positions {
        if qty == Decimal::ZERO {
            continue;
        }
        if let Some(risk) = provider.contract_risk(inst, trade_date) {
            by_underlying
                .entry(risk.underlying.clone())
                .or_default()
                .push((inst.clone(), qty, risk));
        } else if qty < Decimal::ZERO {
            return Err(ExchangeError::Invalid(format!(
                "short position on {inst} has no SPAN risk parameters for {trade_date}"
            )));
        }
    }

    let mut total_blocked = Decimal::ZERO;
    for (_, group) in by_underlying {
        total_blocked += compute_underlying_blocked_margin(&group);
    }
    Ok(total_blocked.max(Decimal::ZERO))
}

fn compute_underlying_blocked_margin(
    group: &[(InstrumentId, Decimal, SpanContractRisk)],
) -> Decimal {
    let has_any_short_or_fut = group
        .iter()
        .any(|(_, q, r)| *q < Decimal::ZERO || r.kind == SpanContractKind::Futures);
    if !has_any_short_or_fut {
        return Decimal::ZERO;
    }

    let all_have_arrays = group.iter().all(|(_, _, r)| r.risk_array.is_some());
    if all_have_arrays {
        // Compute net scenario loss across all legs on this underlying.
        let mut worst_loss = Decimal::ZERO;
        for scenario in 0..16 {
            let mut net_pnl = Decimal::ZERO;
            for (_, qty, risk) in group {
                if let Some(arr) = &risk.risk_array {
                    net_pnl += *qty * arr[scenario];
                }
            }
            let scenario_loss = (-net_pnl).max(Decimal::ZERO);
            if scenario_loss > worst_loss {
                worst_loss = scenario_loss;
            }
        }

        // Unhedged short option quantity + net futures exposure.
        let long_hedge_capacity: Decimal = group
            .iter()
            .filter(|(_, q, _)| *q > Decimal::ZERO)
            .map(|(_, q, _)| *q)
            .sum();
        let short_opt_qty: Decimal = group
            .iter()
            .filter(|(_, q, r)| *q < Decimal::ZERO && r.kind == SpanContractKind::Option)
            .map(|(_, q, _)| q.abs())
            .sum();
        let unhedged_short_ratio = if short_opt_qty > Decimal::ZERO {
            ((short_opt_qty - long_hedge_capacity).max(Decimal::ZERO)) / short_opt_qty
        } else {
            Decimal::ZERO
        };

        let mut som_floor = Decimal::ZERO;
        let mut exposure_total = Decimal::ZERO;
        for (_, qty, risk) in group {
            match risk.kind {
                SpanContractKind::Option => {
                    if *qty < Decimal::ZERO {
                        let unhedged = qty.abs() * unhedged_short_ratio;
                        som_floor += unhedged * risk.short_option_minimum_per_unit;
                        exposure_total += unhedged * risk.exposure_margin_per_unit;
                    }
                }
                SpanContractKind::Futures => {
                    exposure_total += qty.abs() * risk.exposure_margin_per_unit;
                }
            }
        }

        return worst_loss.max(som_floor) + exposure_total;
    }

    // Parametric fallback: pair offsetting long qty on same underlying against short/futures legs.
    let mut standalone = Decimal::ZERO;
    let mut long_hedge_pool: Decimal = group
        .iter()
        .filter(|(_, q, _)| *q > Decimal::ZERO)
        .map(|(_, q, _)| *q)
        .sum();
    let mut credit = Decimal::ZERO;

    for (_, qty, risk) in group {
        if *qty == Decimal::ZERO {
            continue;
        }
        let unit_margin = risk.span_margin_per_unit + risk.exposure_margin_per_unit;
        if *qty < Decimal::ZERO {
            let short_qty = qty.abs();
            standalone += short_qty * unit_margin;
            let hedged = long_hedge_pool.min(short_qty);
            if hedged > Decimal::ZERO {
                credit += hedged * unit_margin * risk.hedge_credit_rate;
                long_hedge_pool -= hedged;
            }
        } else if risk.kind == SpanContractKind::Futures {
            standalone += *qty * unit_margin;
        }
    }

    (standalone - credit).max(Decimal::ZERO)
}

/// Estimate initial (sum of standalone legs), final (hedged post-spread), and per-leg
/// margins for a basket of orders on top of `existing_positions`.
pub fn estimate_portfolio_basket_margin(
    existing_positions: &HashMap<InstrumentId, Decimal>,
    basket: &[BasketMarginLeg<'_>],
    provider: Option<&dyn SpanMarginProvider>,
    trade_date: Option<NaiveDate>,
) -> Result<BasketMarginBreakdown, ExchangeError> {
    let mut sim = existing_positions.clone();
    let mut per_leg = Vec::with_capacity(basket.len());
    let mut initial_margin = Decimal::ZERO;
    let mut cash_buy_outflow = Decimal::ZERO;

    for leg in basket {
        let entry = sim.entry(leg.instrument.clone()).or_insert(Decimal::ZERO);
        let prev_qty = *entry;
        let qty = leg.quantity;
        if qty < Decimal::ZERO {
            return Err(ExchangeError::Invalid(format!(
                "basket leg quantity must be non-negative for {}",
                leg.instrument
            )));
        }

        let risk = match (provider, trade_date) {
            (Some(p), Some(d)) => p.contract_risk(leg.instrument, d),
            _ => None,
        };

        let leg_margin = match leg.side {
            OrderSide::Buy => {
                *entry += qty;
                let closing_short = (-prev_qty).max(Decimal::ZERO).min(qty);
                let opening_long = qty - closing_short;
                match &risk {
                    Some(r) if r.kind == SpanContractKind::Futures => {
                        opening_long * (r.span_margin_per_unit + r.exposure_margin_per_unit)
                    }
                    Some(_) => {
                        // Long option buyers pay option premium (whole buy premium on entry).
                        let premium = qty * leg.price;
                        cash_buy_outflow += opening_long * leg.price;
                        premium
                    }
                    None => {
                        let cost = qty * leg.price;
                        cash_buy_outflow += opening_long * leg.price;
                        cost
                    }
                }
            }
            OrderSide::Sell => {
                let closing_long = prev_qty.max(Decimal::ZERO).min(qty);
                let opening_short = qty - closing_long;
                *entry -= qty;
                if opening_short == Decimal::ZERO {
                    Decimal::ZERO
                } else if let Some(r) = &risk {
                    opening_short * (r.span_margin_per_unit + r.exposure_margin_per_unit)
                } else {
                    return Err(ExchangeError::Invalid(format!(
                        "short-opening sell on {}: no SPAN margin provider configured",
                        leg.instrument
                    )));
                }
            }
        };

        initial_margin += leg_margin;
        per_leg.push(leg_margin);
    }

    let final_margin = match (provider, trade_date) {
        (Some(p), Some(d)) => {
            let blocked_before = compute_portfolio_blocked_margin(existing_positions, p, d)?;
            let blocked_after = compute_portfolio_blocked_margin(&sim, p, d)?;
            let incremental_blocked = (blocked_after - blocked_before).max(Decimal::ZERO);
            cash_buy_outflow + incremental_blocked
        }
        _ => initial_margin,
    };

    Ok(BasketMarginBreakdown {
        initial_margin,
        final_margin: final_margin.max(Decimal::ZERO),
        per_leg,
    })
}

/// Required incremental free-cash encumbrance to accept an incoming order.
pub(crate) fn required_order_capital(
    existing_positions: &HashMap<InstrumentId, Decimal>,
    instrument: &InstrumentId,
    side: OrderSide,
    qty: Decimal,
    price: Decimal,
    provider: &dyn SpanMarginProvider,
    trade_date: NaiveDate,
) -> Result<Decimal, ExchangeError> {
    let breakdown = estimate_portfolio_basket_margin(
        existing_positions,
        &[BasketMarginLeg {
            instrument,
            side,
            quantity: qty,
            price,
        }],
        Some(provider),
        Some(trade_date),
    )?;
    Ok(breakdown.final_margin)
}

#[derive(Deserialize)]
struct JsonSpanRow {
    symbol: String,
    exchange: String,
    trade_date: NaiveDate,
    #[serde(default)]
    underlying: Option<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(alias = "span", deserialize_with = "de_decimal")]
    span_per_unit: Decimal,
    #[serde(alias = "exposure", alias = "elm", deserialize_with = "de_decimal")]
    exposure_per_unit: Decimal,
    #[serde(
        default,
        alias = "short_option_minimum",
        deserialize_with = "de_opt_decimal"
    )]
    som_per_unit: Option<Decimal>,
    #[serde(
        default,
        alias = "spread_credit_rate",
        deserialize_with = "de_opt_decimal"
    )]
    hedge_credit_rate: Option<Decimal>,
    #[serde(default)]
    risk_array: Option<[Decimal; 16]>,
}

fn de_decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let v = serde_json::Value::deserialize(d)?;
    value_to_decimal(&v).map_err(serde::de::Error::custom)
}

fn de_opt_decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Decimal>, D::Error> {
    let opt = Option::<serde_json::Value>::deserialize(d)?;
    opt.map(|v| value_to_decimal(&v).map_err(serde::de::Error::custom))
        .transpose()
}

fn value_to_decimal(v: &serde_json::Value) -> Result<Decimal, String> {
    match v {
        serde_json::Value::String(s) => Decimal::from_str(s.trim()).map_err(|e| e.to_string()),
        serde_json::Value::Number(n) => {
            Decimal::from_str(&n.to_string()).map_err(|e| e.to_string())
        }
        other => Err(format!("expected decimal string or number, got {other}")),
    }
}

fn parse_exchange(raw: &str) -> Result<Exchange, ExchangeError> {
    let upper = raw.trim().to_ascii_uppercase();
    if upper == "BFO" {
        return Ok(Exchange::Bse);
    }
    Exchange::from_str(&upper)
        .map_err(|e| ExchangeError::Invalid(format!("SPAN unknown exchange '{raw}': {e}")))
}

fn parse_kind(raw: &str, row: usize) -> Result<SpanContractKind, ExchangeError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "option" | "opt" | "ce" | "pe" | "optidx" | "optstk" => Ok(SpanContractKind::Option),
        "futures" | "fut" | "futidx" | "futstk" => Ok(SpanContractKind::Futures),
        other => Err(ExchangeError::Invalid(format!(
            "SPAN line {row}: unknown contract kind '{other}'"
        ))),
    }
}

fn infer_underlying(symbol: &str) -> String {
    let prefix: String = symbol
        .trim()
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect();
    if prefix.is_empty() {
        symbol.trim().to_ascii_uppercase()
    } else {
        prefix.to_ascii_uppercase()
    }
}

fn parse_decimal(raw: &str, row: usize) -> Result<Decimal, ExchangeError> {
    Decimal::from_str(raw.trim())
        .map_err(|e| ExchangeError::Invalid(format!("SPAN CSV line {row} decimal '{raw}': {e}")))
}

fn parse_risk_array(raw: &str, row: usize) -> Result<[Decimal; 16], ExchangeError> {
    let sep = if raw.contains('|') { '|' } else { ';' };
    let parts: Vec<&str> = raw.split(sep).map(str::trim).collect();
    if parts.len() != 16 {
        return Err(ExchangeError::Invalid(format!(
            "SPAN CSV line {row}: risk_array must have 16 elements, found {}",
            parts.len()
        )));
    }
    let mut out = [Decimal::ZERO; 16];
    for (idx, part) in parts.into_iter().enumerate() {
        out[idx] = parse_decimal(part, row)?;
    }
    Ok(out)
}

fn parse_csv_row(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if in_quotes {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    current.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                current.push(c);
            }
        } else if c == '"' {
            in_quotes = true;
        } else if c == ',' {
            fields.push(current.trim().to_string());
            current.clear();
        } else {
            current.push(c);
        }
    }
    fields.push(current.trim().to_string());
    fields
}
