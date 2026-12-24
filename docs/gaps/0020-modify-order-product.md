# 0020 — Modifying an order sends Delivery as its product

**Status**: open (2026-12-24, found in core plan 0009 Phase 3, `6b4347f`)

## What's stubbed or hardcoded

- `tantra_core::ModifyRequest` has no product. Since adapters lost their adapter-wide product (core plan 0009), the Upstox and Angel One modify paths fall back to `Product::Delivery` (comment citing plan 0009).
- Angel One's modify call requires `producttype`, so modifying an intraday (or carry-forward) order sends `DELIVERY`; the broker may reject it or change the order's product. Upstox's modify payload is checked by the same fallback.

## Why

A price or quantity change must never change an order's product: an intraday order turned into delivery is not squared off and needs full margin.

## How to close it

1. Take the product of the order being modified: from the adapter's or OMS's record of the open order (by broker order id), or add `product` to `ModifyRequest` (a core wire change; batch it with the next schema change).
2. Refuse the modify with a typed error when the product is unknown, instead of guessing.
3. Tests: modifying an `Intraday` order sends `INTRADAY` (Angel One) and the matching Upstox code.
