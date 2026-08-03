# REQUIREMENTS.md — "Pump Radar"

**Real-time early-detection & trade-assist system for Binance USDⓈ-M Futures**

| Field | Value |
|---|---|
| Document version | 1.0 |
| Status | Draft for engineering review |
| Owner | Product / Quant Lead |
| Target stack | Next.js 15 (App Router, TS) · Python 3.12 / FastAPI · TimescaleDB · Redis · ClickHouse (optional) |
| Exchange | Binance USDⓈ-M Perpetual Futures (`fapi`) |
| Primary objective | Surface high-probability upward-momentum candidates **early enough to enter before the main expansion leg**, with a labelled outcome horizon of 8 hours |

> ⚠️ **Read this first.** This document specifies a *decision-support and execution* system, not a guaranteed-profit system. Leveraged perpetual futures can lose more than the initial margin. Every claim about edge in this document is a **hypothesis to be falsified by the backtesting and paper-trading gates in §17**, not an assumption to build on. No component may be enabled for live capital until it has passed those gates. Nothing here constitutes financial advice.

---

## Table of contents

1. [Purpose, goals, non-goals](#1-purpose-goals-non-goals)
2. [Definitions — what counts as a "pump"](#2-definitions--what-counts-as-a-pump)
3. [Functional requirements](#3-functional-requirements)
4. [Non-functional requirements](#4-non-functional-requirements)
5. [Data sources & ingestion](#5-data-sources--ingestion)
6. [Feature engineering — technical indicators](#6-feature-engineering--technical-indicators)
7. [Volume & order flow analysis](#7-volume--order-flow-analysis)
8. [Order book analysis](#8-order-book-analysis)
9. [Derivatives analytics — OI, funding, long/short](#9-derivatives-analytics--oi-funding-longshort)
10. [Liquidation analysis & heatmap](#10-liquidation-analysis--heatmap)
11. [Whale & on-chain monitoring](#11-whale--on-chain-monitoring)
12. [Sentiment & catalyst integration](#12-sentiment--catalyst-integration)
13. [Multi-timeframe confirmation](#13-multi-timeframe-confirmation)
14. [Detection algorithm & scoring methodology](#14-detection-algorithm--scoring-methodology)
15. [Signal lifecycle state machine](#15-signal-lifecycle-state-machine)
16. [Trade logic — entry, TP, SL, sizing, risk](#16-trade-logic--entry-tp-sl-sizing-risk)
17. [Backtesting, validation & promotion gates](#17-backtesting-validation--promotion-gates)
18. [Backend architecture](#18-backend-architecture)
19. [Database design](#19-database-design)
20. [API specification](#20-api-specification)
21. [Real-time WebSocket design](#21-real-time-websocket-design)
22. [Frontend / dashboard requirements](#22-frontend--dashboard-requirements)
23. [Performance & scalability](#23-performance--scalability)
24. [Security, secrets & compliance](#24-security-secrets--compliance)
25. [Observability & operations](#25-observability--operations)
26. [Folder structure](#26-folder-structure)
27. [Implementation roadmap](#27-implementation-roadmap)
28. [Risks, limitations & open questions](#28-risks-limitations--open-questions)
29. [Appendices](#29-appendices)

---

## 1. Purpose, goals, non-goals

### 1.1 Purpose

Continuously monitor every tradable USDⓈ-M perpetual contract on Binance, compute a rolling multi-factor feature vector per symbol, and emit a ranked, confidence-scored stream of **pump candidates** with a complete, pre-computed trade plan (entry zone, invalidation, targets, size, leverage cap) that a trader — or, later, an automated executor — can act on.

### 1.2 Goals

| ID | Goal | Success metric |
|---|---|---|
| G-1 | Detect momentum ignition early | ≥ 60% of emitted `HIGH`-tier signals fire before 25% of the eventual 8h move has been realised |
| G-2 | Useful precision | Precision@10 per day ≥ 0.35 on the triple-barrier label (§2.2) over a 90-day walk-forward window |
| G-3 | Low latency | p95 end-to-end (exchange event → dashboard render) ≤ 1.5 s |
| G-4 | Manage alert fatigue | ≤ 25 `HIGH` + `MEDIUM` signals per 24h across the whole universe |
| G-5 | Risk containment | No single signal can risk more than a configured % of equity; hard daily loss circuit breaker |
| G-6 | Explainability | Every signal exposes a per-factor score breakdown and the exact rule/feature values that triggered it |
| G-7 | Reproducibility | Any historical signal can be replayed bit-for-bit from stored raw data |

### 1.3 Non-goals (v1)

- Spot trading, COIN-M futures, options, or non-Binance venues.
- Short-side / dump detection (architecture must not preclude it — see §28 open questions).
- Market making, latency arbitrage, or any strategy requiring sub-10 ms reaction time. This is a **seconds-scale** system, not an HFT system.
- Fully autonomous live trading in v1. Execution is human-in-the-loop until the §17 gates are cleared.
- **Explicitly out of scope: originating, coordinating, or promoting price movements.** The system is strictly an observer of publicly available market data. Any feature request that involves broadcasting signals to influence price, coordinating entries across users, or interacting with promotion groups is rejected at design review.

---

## 2. Definitions — what counts as a "pump"

This is the single most important section. If the label is wrong, every model, backtest and metric downstream is meaningless.

### 2.1 Vocabulary

| Term | Definition |
|---|---|
| **Universe** | All `TRADING` USDⓈ-M perpetual symbols with `quoteAsset = USDT` or `USDC`, passing the liquidity gate (§14.3). |
| **t₀ (signal time)** | The bar-close timestamp at which the scoring engine emitted a signal. |
| **Ignition** | The first 1m/5m bar where volume and range simultaneously break their recent distributions. |
| **Expansion** | The sustained directional leg following ignition; this is what we want to capture. |
| **Exhaustion** | Momentum deceleration + OI decline + funding spike; exit zone. |
| **Horizon (H)** | 8 hours from t₀. All labelling and evaluation uses this horizon. |
| **R** | One unit of risk = `|entry − stop|` in price terms. |

### 2.2 Label definition (triple-barrier method)

We use the triple-barrier labelling scheme (López de Prado, *Advances in Financial Machine Learning*, ch. 3) because fixed-horizon returns systematically mislabel paths that hit a stop before recovering.

For a candidate at time `t₀` with reference price `P₀ = close(t₀)`:

```
σ  = ATR_pct(1h, 14) at t₀              # volatility normaliser
θ_up   = max(0.05, 3.0 * σ)             # upper barrier, min 5%
θ_dn   = max(0.02, 1.2 * σ)             # lower barrier, min 2%
H      = 8 hours                        # vertical barrier

label = +1  if high(τ)/P₀ - 1 >= θ_up   for some τ in (t₀, t₀+H]
             AND no τ' <= τ with low(τ')/P₀ - 1 <= -θ_dn
label = -1  if the lower barrier is touched first
label =  0  if neither barrier is touched by t₀+H
```

Barrier touches are evaluated on **1-minute bars** using high/low, with the conservative tie-break rule: if a single 1m bar touches both barriers, label as `-1` (assume the adverse move came first). Sub-minute tape may be used for tie-breaking in the ClickHouse-enabled configuration.

### 2.3 "Early enough" criterion

A signal is **early** if, at `t₀`, the realised move from the pump's structural origin is less than 25% of the eventual 8h peak:

```
origin  = lowest low in the 60 minutes preceding ignition
captured_fraction = (P₀ - origin) / (peak_8h - origin)
is_early = captured_fraction <= 0.25
```

`is_early` is an evaluation metric, **not** a live filter (it is only computable in hindsight). It is reported in the analytics dashboard per signal tier.

### 2.4 Exclusions from the label set

Rows are dropped from training/evaluation if any of the following hold at `t₀`:
- Symbol listed < 14 days (no stable baseline distributions).
- A known scheduled catalyst inside the window that the system cannot generalise from (major token unlock, mainnet swap, contract settlement).
- Data-quality flag raised (WS gap > 5 s, > 3 missing 1m bars in the trailing hour).
- The symbol was in `PENDING_TRADING`, `SETTLING`, or on Binance's monitoring/seed tag list.

---

## 3. Functional requirements

Priority: **P0** = MVP blocking, **P1** = required for v1.0 release, **P2** = post-launch.

### 3.1 Market data ingestion

| ID | Requirement | Pri |
|---|---|---|
| FR-1.1 | System SHALL maintain live WebSocket subscriptions for `aggTrade`, `kline_1m`, `bookTicker`, `markPrice@1s`, and `depth@100ms` for every symbol in the universe. | P0 |
| FR-1.2 | System SHALL subscribe to the all-market streams `!forceOrder@arr`, `!markPrice@arr@1s`, and `!ticker@arr`. | P0 |
| FR-1.3 | System SHALL shard subscriptions across multiple WS connections respecting Binance's **200 streams per connection** cap, with ≤ 150 streams per connection to leave headroom. | P0 |
| FR-1.4 | System SHALL maintain a locally reconstructed L2 order book per symbol using the snapshot + diff protocol, validating continuity via `pu == previous.u`; on a gap it SHALL resync from a fresh REST snapshot and mark the book `STALE` until resynced. | P0 |
| FR-1.5 | System SHALL detect and recover from WS disconnects with exponential backoff + jitter, and SHALL proactively recycle connections before Binance's 24h limit. | P0 |
| FR-1.6 | System SHALL backfill any gap in 1m klines via REST on reconnect before resuming feature computation for that symbol. | P0 |
| FR-1.7 | System SHALL poll REST endpoints for open interest history, global/top long-short ratios, taker long-short ratio, and funding history on a scheduler with adaptive intervals and a global weight budget (§5.4). | P0 |
| FR-1.8 | System SHALL refresh `exchangeInfo` every 15 minutes and react to symbol additions/removals/status changes within one cycle. | P0 |
| FR-1.9 | System SHALL ingest spot market data for the same base assets to compute spot-vs-perp divergence. | P1 |
| FR-1.10 | System SHALL persist all raw ingested events durably for replay and backtesting. | P0 |
| FR-1.11 | System SHALL emit a per-symbol, per-stream data-quality score and suppress signals from symbols below threshold. | P1 |

### 3.2 Feature & indicator computation

| ID | Requirement | Pri |
|---|---|---|
| FR-2.1 | System SHALL compute the full indicator set in §6 on 1m, 5m, 15m and 1h timeframes, incrementally (O(1) per update, no full recomputation). | P0 |
| FR-2.2 | Higher timeframes SHALL be derived from 1m bars internally, and reconciled against exchange klines at least hourly; divergence > 1 tick SHALL raise an alert. | P0 |
| FR-2.3 | System SHALL compute features on **closed bars only** for signal generation, with a separate "forming bar" view for the UI clearly labelled as provisional. | P0 |
| FR-2.4 | All rolling statistics SHALL be normalised per-symbol using a trailing baseline (default 30 days, minimum 7 days) so that a $50M-cap altcoin and BTC are comparable. | P0 |
| FR-2.5 | System SHALL compute and persist a versioned feature vector per symbol per bar close, with the feature-set version recorded. | P0 |
| FR-2.6 | System SHALL handle cold-start symbols (< 30d history) by falling back to cross-sectional percentile ranks instead of per-symbol z-scores, and flag them `LOW_CONFIDENCE_BASELINE`. | P1 |

### 3.3 Detection & scoring

| ID | Requirement | Pri |
|---|---|---|
| FR-3.1 | System SHALL compute eight factor sub-scores (§14.1), each normalised to 0–100, per symbol on every 1m close. | P0 |
| FR-3.2 | System SHALL compute a composite score as a configurable weighted aggregate, with weights stored in a versioned strategy profile. | P0 |
| FR-3.3 | System SHALL apply hard veto gates (§14.3); a vetoed symbol SHALL NOT emit a signal regardless of score, and the veto reason SHALL be recorded and viewable. | P0 |
| FR-3.4 | System SHALL apply hysteresis: a signal is emitted only after the score has held above the trigger threshold for N consecutive evaluations (default 2) and SHALL NOT re-emit for the same symbol within a cooldown window (default 45 min) unless the score improves by ≥ 10 points. | P0 |
| FR-3.5 | System SHALL classify signals into tiers `HIGH` / `MEDIUM` / `WATCH` based on calibrated probability, not raw score. | P0 |
| FR-3.6 | System SHALL expose a full score breakdown per signal: each factor's sub-score, weight, contribution, and the top 5 features by contribution. | P0 |
| FR-3.7 | System SHALL support A/B execution of multiple strategy profiles simultaneously in shadow mode, attributing outcomes to each. | P1 |
| FR-3.8 | System SHALL run an ML classifier alongside the rule engine and blend the outputs per §14.5. | P1 |
| FR-3.9 | System SHALL detect and demote signals that appear to be wash-traded or spoof-driven (§8.4, §14.3). | P1 |

### 3.4 Trade planning & risk

| ID | Requirement | Pri |
|---|---|---|
| FR-4.1 | Every emitted signal SHALL carry a complete trade plan: entry type & zone, stop-loss, TP1/TP2/TP3, position size, leverage cap, expected R, max hold time. | P0 |
| FR-4.2 | System SHALL size positions by fixed-fractional risk, never by fixed notional. | P0 |
| FR-4.3 | System SHALL enforce portfolio-level constraints: max concurrent positions, max aggregate risk, max correlated exposure, daily/weekly loss circuit breakers. | P0 |
| FR-4.4 | System SHALL cap leverage such that the estimated liquidation price is at least 3× the stop distance away from entry, and never exceed the symbol's exchange leverage bracket for the intended notional. | P0 |
| FR-4.5 | System SHALL support paper trading mode with realistic fee, funding, slippage and partial-fill modelling. | P0 |
| FR-4.6 | System SHALL support live order placement behind an explicit, separately-authenticated toggle (§24). | P1 |
| FR-4.7 | System SHALL provide a global kill switch that halts new signal emission and optionally flattens open positions. | P0 |
| FR-4.8 | System SHALL track and display realised/unrealised PnL net of fees and accrued funding. | P1 |

### 3.5 Alerting

| ID | Requirement | Pri |
|---|---|---|
| FR-5.1 | System SHALL deliver alerts to in-app toast, browser push, Telegram and Discord webhook, with per-channel tier filters. | P0 |
| FR-5.2 | Alert payloads SHALL include symbol, tier, score, calibrated probability, top 3 reasons, trade plan summary, and a deep link to the signal detail page. | P0 |
| FR-5.3 | System SHALL rate-limit alerts per channel and coalesce alerts for the same symbol. | P0 |
| FR-5.4 | System SHALL send lifecycle updates (invalidated, TP1 hit, stopped, expired) on the same channel as the original alert. | P1 |

### 3.6 Analytics & review

| ID | Requirement | Pri |
|---|---|---|
| FR-6.1 | System SHALL record the outcome of every emitted signal against the §2.2 label after the 8h horizon closes, regardless of whether it was traded. | P0 |
| FR-6.2 | System SHALL provide a performance dashboard: hit rate, precision@k, expectancy in R, profit factor, max drawdown, average time-to-TP1, sliced by tier, factor, symbol, hour-of-day and market regime. | P1 |
| FR-6.3 | System SHALL provide a signal journal with user annotations (taken / skipped / reason). | P2 |
| FR-6.4 | System SHALL provide a backtest runner over stored history with configurable strategy profiles, returning the same metric set. | P1 |
| FR-6.5 | System SHALL monitor feature and prediction drift and alert when the live distribution diverges materially from training. | P2 |

---

## 4. Non-functional requirements

### 4.1 Latency budget

End-to-end p95 ≤ **1500 ms**, decomposed:

| Stage | Budget (p95) |
|---|---|
| Binance WS → ingestor receipt | 250 ms (network, not controllable) |
| Ingestor normalise + publish to bus | 15 ms |
| Bus transit | 10 ms |
| Feature engine incremental update | 80 ms |
| Scoring (rules) | 30 ms |
| Scoring (ML inference, batched) | 120 ms |
| Signal manager + persistence | 60 ms |
| API fan-out to client WS | 40 ms |
| Client parse + render | 150 ms |
| Slack / buffer | 745 ms |

Each stage SHALL emit a histogram metric so the budget is continuously verifiable, not aspirational.

### 4.2 Throughput & capacity

| ID | Requirement |
|---|---|
| NFR-2.1 | Sustain ≥ 500 symbols concurrently (Binance USDⓈ-M currently lists ~400–500 perps; size for 750). |
| NFR-2.2 | Sustain ≥ 40,000 inbound market messages/sec at peak with < 1% queue-depth growth over 10 minutes. |
| NFR-2.3 | Support ≥ 200 concurrent dashboard WebSocket clients per API replica without degrading the latency budget. |
| NFR-2.4 | Feature computation SHALL complete for all 500 symbols within 3 s of a 1m bar close (the "top of minute" thundering herd is the peak load case — stagger and parallelise). |

### 4.3 Availability & correctness

| ID | Requirement |
|---|---|
| NFR-3.1 | 99.5% monthly availability of the detection pipeline (crypto trades 24/7; there is no maintenance window — use rolling deploys). |
| NFR-3.2 | Zero silent data loss: every ingested message is persisted or explicitly accounted for as dropped, with a counter. |
| NFR-3.3 | All processing SHALL be idempotent and keyed by `(symbol, stream, exchange_event_id)`. |
| NFR-3.4 | System SHALL use **exchange event timestamps**, never local wall clock, for all financial logic. Local clock skew SHALL be monitored via NTP and alerted above 250 ms. |
| NFR-3.5 | Recovery Time Objective 5 min; Recovery Point Objective 60 s for raw data. |
| NFR-3.6 | No look-ahead bias: the backtester and the live path SHALL share the same feature-computation code, verified by a golden-replay test that reproduces live signals from stored raw data to bit equality. |

### 4.4 Maintainability & quality

| ID | Requirement |
|---|---|
| NFR-4.1 | Python: strict typing (mypy `--strict` on core packages), Ruff lint+format, Pydantic v2 models at every boundary. |
| NFR-4.2 | TypeScript: `strict: true`, no `any` in `src/`, API types generated from the OpenAPI schema (`openapi-typescript`), WS payloads validated with Zod at runtime. |
| NFR-4.3 | ≥ 80% line coverage on `feature-engine`, `scoring`, and `risk` packages; 100% branch coverage on position sizing and stop-loss calculation. |
| NFR-4.4 | Every indicator SHALL have a unit test with a fixed golden vector cross-checked against an independent implementation (`pandas-ta` / TA-Lib) to within 1e-9. |
| NFR-4.5 | Strategy parameters SHALL be data, not code — versioned rows in the DB, hot-reloadable, with an audit trail of who changed what. |
| NFR-4.6 | All services SHALL be containerised and runnable locally via a single `docker compose up`, seeded with a recorded market-data fixture. |

### 4.5 Usability

| ID | Requirement |
|---|---|
| NFR-5.1 | A trader SHALL be able to go from alert to a complete understanding of *why* in ≤ 10 seconds and two clicks. |
| NFR-5.2 | Dashboard SHALL remain interactive (no frame drops > 50 ms) while streaming 500 symbols. |
| NFR-5.3 | WCAG 2.1 AA: visible keyboard focus, ≥ 4.5:1 contrast for text, colour never the sole carrier of meaning (long/short, up/down must also differ by shape or label). |
| NFR-5.4 | `prefers-reduced-motion` respected; no flashing above 3 Hz. |
| NFR-5.5 | Every screen SHALL show data freshness and connection state; stale data SHALL be visually unmistakable, never silently rendered as current. |

---

## 5. Data sources & ingestion

### 5.1 Binance USDⓈ-M endpoints (primary)

**REST base:** `https://fapi.binance.com` · **Testnet:** `https://testnet.binancefuture.com`

| Endpoint | Use | Poll cadence |
|---|---|---|
| `GET /fapi/v1/exchangeInfo` | Symbol universe, tick/lot filters, status | 15 min |
| `GET /fapi/v1/klines` | Backfill & gap repair | On demand |
| `GET /fapi/v1/depth?limit=1000` | Order book snapshot for resync | On gap / 15 min refresh |
| `GET /fapi/v1/openInterest` | Point-in-time OI | 60 s (top symbols), 5 min (tail) |
| `GET /futures/data/openInterestHist` | OI history (5m/15m/1h/…), last 30 days only | 5 min |
| `GET /futures/data/globalLongShortAccountRatio` | Retail crowd positioning | 5 min |
| `GET /futures/data/topLongShortAccountRatio` | Top-account positioning | 5 min |
| `GET /futures/data/topLongShortPositionRatio` | Top-account position-weighted | 5 min |
| `GET /futures/data/takerlongshortRatio` | Aggressive buy/sell ratio | 5 min |
| `GET /fapi/v1/fundingRate` | Historical funding | 1 h |
| `GET /fapi/v1/premiumIndex` | Mark price, predicted funding, next funding time | Covered by WS |
| `GET /fapi/v1/ticker/24hr` | 24h stats, liquidity gate | Covered by WS |
| `GET /fapi/v1/leverageBracket` (signed) | Maintenance-margin tiers for liquidation math | 24 h |
| `GET /sapi/v1/…` announcements / CMS announcement feed | Listing & delisting catalysts | 60 s |

**WebSocket base:** `wss://fstream.binance.com`

| Stream | Purpose |
|---|---|
| `<sym>@aggTrade` | Tape: CVD, trade-size distribution, whale prints |
| `<sym>@kline_1m` | Canonical bar source |
| `<sym>@bookTicker` | BBO, spread, queue imbalance |
| `<sym>@depth@100ms` | L2 diff for reconstructed book |
| `<sym>@markPrice@1s` | Mark price, index price, current funding rate |
| `!forceOrder@arr` | All-market liquidations |
| `!markPrice@arr@1s` | All-symbol funding/mark sweep (cheap fallback) |
| `!ticker@arr` | All-symbol 24h rollup (cheap fallback) |
| user data stream (`listenKey`) | Order/position/balance events when trading is enabled |

### 5.2 Connection constraints (design must respect these)

- **200 streams max per connection.** Target ≤ 150 for headroom.
- **300 connection attempts per 5 min per IP.** Backoff must be jittered.
- A connection is valid for **24 h**; the server may disconnect at any point after. Implement proactive rotation at ~23 h with make-before-break (open new, subscribe, verify first message, then drain and close old).
- Server sends a **ping frame every ~3 minutes**; client must reply with a pong (within 10 min) or be disconnected. Do not rely on library defaults — assert this explicitly.
- Inbound client messages (subscribe/unsubscribe) limited to **10/sec** per connection.
- REST weight budget is **2400/min per IP** on `fapi`; `/futures/data/*` shares it. Implement a **central token-bucket weight governor** that all pollers must acquire from, with priority classes (gap repair > OI > L/S ratios > cosmetic refresh). Track the `X-MBX-USED-WEIGHT-1M` response header and shed load at 70% utilisation.
- Use a dedicated egress IP or IP pool. If self-hosting, prefer a region with low RTT to Binance's endpoints (Tokyo / AWS `ap-northeast-1` is the conventional choice).

### 5.3 Order book reconstruction protocol (USDⓈ-M variant)

```
1. Open <symbol>@depth@100ms and buffer events.
2. GET /fapi/v1/depth?symbol=X&limit=1000  -> snapshot with lastUpdateId
3. Drop buffered events where u < lastUpdateId
4. First applied event MUST satisfy:  U <= lastUpdateId AND u >= lastUpdateId
5. Every subsequent event MUST satisfy: event.pu == previous_event.u
   -> if not, mark book STALE, discard, and restart from step 1
6. Apply bids/asks; a quantity of 0 removes the level.
```

> Note the futures-specific `pu` (previous final update ID) check — it differs from the spot protocol. Getting this wrong produces a book that looks plausible but drifts, silently corrupting every order-book feature. Add an invariant test: reconstructed best bid/ask must equal `bookTicker` within one tick, checked every 5 s; mismatch raises `BOOK_DIVERGENCE`.

### 5.4 Third-party / secondary sources (all optional, all non-blocking)

| Source | Data | Failure mode |
|---|---|---|
| Coinglass / Hyblock API | Liquidation heatmap, aggregated cross-exchange OI | Degrade to in-house estimator (§10.3) |
| Whale Alert / Arkham / Nansen | Large transfers, exchange netflow, smart-money labels | Factor sub-score → neutral 50 |
| CryptoPanic / NewsAPI / RSS | News headlines | Sentiment sub-score → neutral 50 |
| X (Twitter) API, Telegram, Reddit | Social mention velocity | Sentiment sub-score → neutral 50 |
| DexScreener / GeckoTerminal | DEX volume & liquidity on the base asset | Optional feature → null |
| TokenUnlocks / DefiLlama | Unlock calendar (veto input) | Veto degrades to warning flag |
| Alternative.me | Fear & Greed index | Regime feature → neutral |

**Rule:** no third-party source may sit on the critical path. Each is a sidecar worker writing into Redis/Postgres with a TTL; the scoring engine reads last-known-good and substitutes a neutral value when stale, recording `factor_degraded = true` on the signal.

### 5.5 Data quality gates

Per symbol, maintain a rolling `data_quality ∈ [0,1]`:
- Fraction of expected 1m bars present in trailing 60 min.
- WS gap seconds in trailing 5 min.
- Book staleness fraction.
- Clock skew between exchange event time and receipt time (p95).
- Divergence between derived and exchange klines.

Signals from symbols with `data_quality < 0.9` are downgraded one tier; below `0.75` they are suppressed entirely.

---

## 6. Feature engineering — technical indicators

All indicators are computed **incrementally** (Welford / EMA recurrences / ring buffers), on closed bars, for TF ∈ {1m, 5m, 15m, 1h}, and stored both as raw values and as per-symbol z-scores / percentile ranks against a 30-day trailing baseline.

### 6.1 Trend & momentum

| Indicator | Params | Derived features used in scoring |
|---|---|---|
| **EMA** | 9, 21, 50, 200 | `ema_stack` (bullish alignment 9>21>50>200 as ordinal 0–4), `dist_ema21_atr` (distance in ATR units), `ema9_21_cross_age` (bars since cross), `ema_slope_21` |
| **MACD** | 12, 26, 9 | `macd_hist`, `macd_hist_slope`, `macd_cross_age`, `macd_hist_z` |
| **RSI** | 14 (Wilder) | `rsi`, `rsi_slope`, `rsi_regime` (bull if holding >40 on pullbacks), `rsi_divergence` (§6.5) |
| **Stochastic RSI** | 14,14,3,3 | `stochrsi_k`, cross flag — used only as a confirmation, never a primary |
| **ADX / DMI** | 14 | `adx`, `di_plus - di_minus`, `adx_rising` — trend *strength* filter to separate breakout from chop |
| **ROC** | 5, 15, 60 bars | `roc_n`, `roc_z` |
| **Aroon** | 25 | `aroon_up`, breakout freshness |

### 6.2 Volatility & range

| Indicator | Params | Derived features |
|---|---|---|
| **ATR** | 14 (Wilder) | `atr`, `atr_pct = atr/close`, `atr_pct_percentile_30d`, `atr_expansion = atr(14)/atr(50)` |
| **Bollinger Bands** | 20, 2σ (close) | `bb_percent_b`, `bb_bandwidth = (upper-lower)/mid`, `bb_bandwidth_percentile`, `bb_squeeze = bandwidth_pctile < 20` |
| **Keltner Channels** | EMA20, 1.5×ATR10 | `ttm_squeeze = BB inside KC` (compression), `squeeze_release` (BB exits KC → ignition trigger) |
| **Donchian** | 20, 55 | `donchian_break_20`, `donchian_break_55`, `bars_since_break` |
| **Realized volatility** | Parkinson & Garman-Klass, 30/120 bar | `rv_ratio = rv_30 / rv_120` — volatility regime shift detector |
| **Choppiness Index** | 14 | Chop filter: reject entries when CI > 61.8 on 15m |

The **squeeze → release** transition (`ttm_squeeze` true for ≥ 12 bars, then `bb_bandwidth` expands > 1.5× in ≤ 3 bars) is one of the highest-weight primitives in the ignition sub-score. Compression precedes expansion; this is the mechanical core of "early".

### 6.3 Volume-weighted price references

| Indicator | Definition | Use |
|---|---|---|
| **Rolling VWAP** | 24h rolling, volume-weighted typical price | Mean-reversion reference; `dist_vwap_atr` |
| **VWAP σ-bands** | ±1σ, ±2σ of price around VWAP | `above_vwap_1sd` = participation confirmation |
| **Session VWAP** | Anchored at 00:00 UTC | Intraday reference |
| **Anchored VWAP (AVWAP)** | Anchored at detected ignition bar | Primary dynamic support for pullback entries and trailing invalidation |
| **POC / Value Area** | Volume profile over trailing 24h, 50 price buckets | `dist_to_poc`, `above_value_area_high` = breakout out of balance |

### 6.4 Composite / structural

- **Pivot structure:** rolling swing highs/lows (fractal, 5-bar), `higher_highs_count`, `structure_break_up` (price closes above last swing high).
- **Range compression:** `nr7` / `nr4` (narrowest range of last 7/4 bars) preceding ignition.
- **Gap / wick analysis:** upper-wick ratio of the ignition candle (large upper wick = supply absorption → demote).
- **Relative strength vs BTC:** `rs_btc = return_sym(n) − beta_sym·return_btc(n)`, with rolling beta. Idiosyncratic strength is the signal; beta-driven strength is not.
- **Sector relative strength:** cluster symbols by 30-day return correlation (see §14.6) and compute strength vs cluster median.

### 6.5 Divergence detection

Detect regular and hidden divergence between price and each of {RSI, MACD histogram, CVD, OI}:
- Compare the last two confirmed swing pivots.
- `bearish_divergence` (price HH, indicator LH) on 15m → strong demote / exit trigger.
- `bullish_divergence` on 1h during a pullback → promote (continuation setup).
- CVD divergence is weighted highest — price making highs on falling cumulative delta means the move is being sold into.

---

## 7. Volume & order flow analysis

This is the highest-signal factor group. Price is the effect; flow is the cause.

### 7.1 Volume features

| Feature | Definition | Notes |
|---|---|---|
| `rvol_tf` | `volume(bar) / median(volume, same TF, trailing N bars)` | N = 20 for 1m, 96 for 15m |
| `rvol_tod` | Volume relative to the same **minute-of-day** over the trailing 20 days | Crypto has strong intraday seasonality (Asia/EU/US session opens). Plain RVOL over-fires at 13:30 UTC every day. |
| `vol_z` | Robust z-score using median & MAD, not mean & stdev | Volume is heavy-tailed; MAD is essential |
| `vol_burst` | `sum(vol, last 3 bars) / sum(vol, prior 30 bars) * 10` | Impulse concentration |
| `vol_accel` | Second difference of volume EMA | Detects acceleration, not just level |
| `quote_vol_usd_1m` | Notional turnover | Liquidity gate input |
| `trade_count_z` | Robust z of trade count | Distinguishes many-small (retail/organic) from few-large (single actor) |
| `avg_trade_size_shift` | `avg_size(5m) / avg_size(24h)` | Regime shift in participant type |

### 7.2 Order flow / tape features (from `aggTrade`)

Binance `aggTrade` carries `m` (isBuyerMaker). Aggressor side = **sell** if `m == true`, **buy** if `m == false`.

| Feature | Definition |
|---|---|
| `delta_bar` | `buy_volume − sell_volume` within the bar |
| `cvd` | Cumulative volume delta, session- and rolling-24h-anchored |
| `cvd_slope`, `cvd_z` | Rate and normalised magnitude of delta accumulation |
| `cvd_price_divergence` | Correlation breakdown between CVD and price over trailing 30 bars |
| `taker_buy_ratio` | `takerBuyBaseVolume / volume` — available directly on klines (field 9/10), no tape needed |
| `large_print_count` | Count of aggTrades ≥ `$50k` notional (threshold scaled by symbol's median trade size) |
| `large_print_delta` | Buy-minus-sell notional among large prints only — "who is the size doing?" |
| `whale_participation` | Large-print notional / total notional |
| `absorption` | High volume + small price range + book replenishment → passive absorption; sign it by which side is absorbing |
| `trade_intensity` | Trades/sec vs trailing baseline |
| `buy_run_length` | Longest consecutive-buy-aggressor streak in the bar |

### 7.3 Interpretation rules encoded in scoring

| Pattern | Reading | Score effect |
|---|---|---|
| Price ↑, CVD ↑, RVOL ↑ | Genuine aggressive accumulation | Strong promote |
| Price ↑, CVD flat/↓ | Move driven by thin book / short squeeze, not demand | Demote — fragile |
| Price flat, CVD ↑, OI ↑ | Quiet accumulation under resistance | Promote (pre-ignition) |
| Price ↑ on falling trade count but rising avg size | Single actor pushing price | Demote — manipulation risk |
| Volume spike with upper wick > 60% of range | Supply absorption at highs | Hard demote |

---

## 8. Order book analysis

Computed on the reconstructed L2 book, sampled at 1 Hz and on every 100 ms diff for the fast features.

### 8.1 Static book features

| Feature | Definition |
|---|---|
| `spread_bps` | `(ask − bid) / mid × 10000` |
| `queue_imbalance` | `(bidQty − askQty) / (bidQty + askQty)` at BBO |
| `depth_imbalance_{10,25,50,100}` | Same ratio, cumulating all levels within ±{0.1,0.25,0.5,1.0}% of mid |
| `microprice` | `(bid·askQty + ask·bidQty) / (bidQty + askQty)`; `microprice − mid` is a short-horizon drift predictor |
| `book_slope_bid/ask` | Regression slope of cumulative depth vs price distance — how fast liquidity thickens |
| `depth_usd_25bps` | Notional required to move price 25 bps — the *real* liquidity measure |
| `liquidity_asymmetry` | `depth_usd_ask_50bps / depth_usd_bid_50bps` — **< 0.6 means a thin ceiling: the move is cheap to make** |

### 8.2 Dynamic book features

| Feature | Definition |
|---|---|
| `book_pressure_delta` | Change in `depth_imbalance_50` over trailing 60 s |
| `bid_replenish_rate` | Volume added to bid side / volume consumed, trailing 30 s. > 1 = supportive |
| `ask_erosion_rate` | Rate at which ask-side levels are being pulled (not traded) — **pulled asks ahead of price are a classic pre-move tell** |
| `wall_bid/ask` | Level ≥ 5× the median level size within 1% of mid |
| `wall_persistence` | Fraction of the last 60 s a detected wall has remained on the book |
| `wall_distance_bps` | Distance of nearest significant wall — a nearby persistent ask wall caps upside |

### 8.3 Liquidity vacuum detection

The single most actionable book feature for pump detection:

```
vacuum_score = 0
for band in [0-25bps, 25-50bps, 50-100bps, 100-200bps] above mid:
    depth_usd = cumulative ask notional in band
    baseline  = 20-day median depth for that band, same symbol
    if depth_usd < 0.5 * baseline: vacuum_score += weight[band]
```

A depleted ask ladder above price means a modest amount of aggressive buying produces an outsized price move. Combined with rising CVD and OI, this is the canonical pre-expansion state.

### 8.4 Manipulation filters

| Filter | Detection | Action |
|---|---|---|
| **Spoofing** | Wall with `wall_persistence < 0.3` and cancel-to-fill ratio > 20 at that level | Ignore that wall in all features; increment `spoof_events` |
| **Layering** | ≥ 4 near-identical sizes at consecutive levels appearing/disappearing together | Demote book sub-score |
| **Wash trading** | High volume with `abs(cvd) / volume < 0.05`, near-zero net price change, trade sizes clustered at identical values, trade count / volume ratio far from symbol norm | Hard veto |
| **Quote stuffing** | Diff message rate > 10× baseline with < 1% resulting in trades | Mark book `NOISY`, downweight |

`spoof_events` and `wash_score` are exposed on the signal detail page. A trader should be able to see *"we found this, and here's how much we discounted for it."*

---

## 9. Derivatives analytics — OI, funding, long/short

### 9.1 Open interest

| Feature | Definition |
|---|---|
| `oi_usd` | `openInterest × markPrice` |
| `oi_change_{5m,15m,1h,4h}` | Percentage change |
| `oi_change_z` | Robust z-score vs 30-day baseline |
| `oi_pct_of_24h_vol` | `oi_usd / quoteVolume24h` — crowding relative to liquidity |
| `oi_percentile_30d` | Where current OI sits in its own recent range |
| `oi_price_quadrant` | See below |
| `oi_velocity` | First derivative of OI, in USD/min |

**The OI × price quadrant is the core derivatives primitive:**

| Price | OI | Interpretation | Pump relevance |
|---|---|---|---|
| ↑ | ↑ | New longs entering with conviction | **Bullish — the expansion signature** |
| ↑ | ↓ | Short covering / long profit-taking | Weak — squeeze exhausting, fade risk |
| ↓ | ↑ | New shorts entering | Fuel for a squeeze *if* price reclaims |
| ↓ | ↓ | Long liquidation / deleveraging | Capitulation — possible reset base |

Encode as a categorical with strength = `min(|Δprice_z|, |ΔOI_z|)`.

### 9.2 Funding rate

| Feature | Definition |
|---|---|
| `funding_current` | From `markPrice@1s` (`r` field) |
| `funding_predicted` | From premium index |
| `funding_z_30d` | Normalised vs the symbol's own history — a 0.02% funding is extreme for BTC and trivial for a small-cap |
| `funding_momentum` | Change over last 3 funding periods |
| `funding_annualised` | `rate × periods_per_year` (usually 3/day, but some symbols settle 4h or 1h — read `nextFundingTime`, do not hardcode) |
| `funding_x_oi` | `funding × oi_usd` = aggregate cost being paid per period to hold the crowded side. High = fragile. |
| `basis_bps` | `(mark − index)/index × 10000` |
| `basis_z` | Normalised premium — a rapidly expanding premium is spot-led buying pressure |

**Reading:** slightly positive and *rising* funding alongside rising OI and rising price = healthy trend. Extremely positive funding (> 90th percentile) with OI at a 30-day high = crowded long, the setup for a long squeeze, **not** an entry. This asymmetry must be encoded as a non-monotonic scoring curve, not a linear weight.

### 9.3 Long/short ratios

| Feature | Source | Reading |
|---|---|---|
| `ls_global_accounts` | `globalLongShortAccountRatio` | Retail positioning; contrarian at extremes |
| `ls_top_accounts` | `topLongShortAccountRatio` | Larger accounts |
| `ls_top_positions` | `topLongShortPositionRatio` | Position-weighted — the most informative |
| `smart_dumb_spread` | `ls_top_positions − ls_global_accounts` | **Top traders long while retail is short = highest-quality confirmation** |
| `taker_ls_ratio` | `takerlongshortRatio` | Aggression balance over the period |
| `ls_z` | All of the above, z-scored 30d | |

Note these endpoints are **5-minute granularity and lag by up to 5 minutes**. They are confirmation features, never trigger features. Tag them with their own `as_of` timestamp and never let a stale value masquerade as fresh.

### 9.4 Cross-venue confirmation (P2)

Aggregate OI and funding across Binance / Bybit / OKX. A move where Binance OI rises but other venues do not is venue-specific and less durable. Requires additional connectors; keep behind a feature flag.

---

## 10. Liquidation analysis & heatmap

### 10.1 Realised liquidations (from `!forceOrder@arr`)

Binance pushes force-order events; note the **snapshot caveat**: at most one liquidation order per symbol per second is published, so the stream is a *sample*, not a complete record. Treat magnitudes as a lower bound and say so in the UI.

| Feature | Definition |
|---|---|
| `liq_notional_{1m,5m,15m}` | Sum of liquidated notional, by side |
| `short_liq_ratio` | Short liquidations / total — a short-liquidation cascade is a self-reinforcing upward move |
| `liq_cascade_flag` | ≥ 3 liquidation events within 60 s with monotone price direction |
| `liq_z` | Normalised against symbol's 30-day liquidation distribution |
| `liq_to_oi_ratio` | Liquidated notional / OI — how much of the book just got cleared |

A short-liquidation cascade **in progress** is a confirmation signal but a late entry. A large *cluster of unrealised short liquidation levels just above price* is the early signal — which requires the heatmap.

### 10.2 Liquidation heatmap — requirements

| ID | Requirement |
|---|---|
| FR-10.1 | System SHALL produce a 2-D matrix `(price_bucket × time)` of estimated liquidation-cluster magnitude, separately for long and short positions. |
| FR-10.2 | Price buckets SHALL be `max(tick_size, 0.1% of price)` wide, spanning ±25% of current price, capped at 400 buckets. |
| FR-10.3 | The heatmap SHALL be recomputed at least every 60 s and streamed to subscribed clients. |
| FR-10.4 | The heatmap SHALL expose `nearest_short_cluster_pct` and `cluster_magnitude_usd` as scalar features for the scoring engine. |
| FR-10.5 | The methodology (third-party vs estimated) SHALL be labelled in the UI. Estimates are modelled, not observed — never present them as fact. |

### 10.3 In-house estimator (when no third-party feed)

Binance does not publish a liquidation heatmap. Derive one:

```
For each interval where OI increased by ΔOI:
    attribute ΔOI to positions opened at VWAP of that interval, P_open
    split ΔOI across a leverage cohort distribution L (configurable prior),
      e.g. {5x:0.10, 10x:0.25, 20x:0.30, 25x:0.15, 50x:0.15, 100x:0.05}
    split across side using taker_ls_ratio for that interval

    for each leverage l and side s:
        mmr = maintenance_margin_rate(l, notional)   # from /fapi/v1/leverageBracket
        liq_price_long  = P_open * (1 - 1/l + mmr)
        liq_price_short = P_open * (1 + 1/l - mmr)
        add ΔOI * weight(l) * weight(s) to bucket(liq_price)

Decay:
    - exponential time decay, half-life 12h (positions close/adjust)
    - when price traverses a bucket, remove realised magnitude,
      cross-checked against observed !forceOrder volume
    - renormalise total magnitude to current OI each cycle
```

Calibrate the leverage prior by fitting observed `forceOrder` volume against predicted cluster depletion; store the fitted prior per symbol tier (majors vs small caps have very different leverage profiles).

### 10.4 Scoring use

- `liq_fuel_above` = total estimated short-liquidation magnitude between price and +5%, normalised by OI.
- High fuel + vacuum in the ask ladder + rising CVD = the highest-conviction pre-expansion configuration in this spec.
- Conversely, `liq_fuel_below` within 3% is a **stop-hunt hazard**; widen or restructure the stop, or veto.

---

## 11. Whale & on-chain monitoring

All best-effort, all non-blocking, all sub-score inputs only. Coverage varies enormously by chain and asset — a null must never be scored as a zero.

### 11.1 Exchange flow

| Feature | Definition | Reading |
|---|---|---|
| `exch_netflow_1h_usd` | Inflow − outflow across tracked exchange wallets | Large **inflow** = supply arriving = distribution risk → demote |
| `exch_netflow_z` | Normalised 30d | |
| `exch_outflow_spike` | Outflow > 3σ | Accumulation / withdrawal to cold storage → mild promote |
| `stablecoin_inflow` | USDT/USDC inflow to exchanges | Dry powder, market-wide regime input |

### 11.2 Large transfers & smart money

| Feature | Definition |
|---|---|
| `whale_tx_count_1h` | Transfers ≥ `$1M` (or ≥ 0.5% of circulating supply, whichever is smaller) |
| `whale_net_direction` | Net accumulation vs distribution among labelled large holders |
| `smart_money_flag` | Inflow from wallets labelled as historically profitable (Nansen/Arkham labels) |
| `holder_concentration_change` | Δ in top-100 holder share |
| `new_whale_wallets` | Count of wallets crossing the whale threshold in 24h |

### 11.3 Supply & catalyst events

| Feature | Use |
|---|---|
| `unlock_within_24h`, `unlock_pct_of_supply` | **Veto** if unlock > 2% of circulating supply within 24h |
| `dex_volume_24h_change` | On-chain demand often leads CEX perp moves for small caps |
| `dex_liquidity_usd` | Thin DEX liquidity + big perp OI = manipulation-prone |
| `contract_risk_flags` | Mint function, blacklist, proxy upgradeability |

### 11.4 Caveats to encode

- Attribution of exchange wallets is imperfect and lags. Never treat a whale metric as a trigger.
- Many Binance perp listings have no meaningful on-chain footprint (index-only or multi-chain). `onchain_coverage ∈ {full, partial, none}` must be a first-class field, and the on-chain sub-score weight is redistributed to other factors when coverage is `none` — not defaulted to a neutral value that dilutes the composite.

---

## 12. Sentiment & catalyst integration

### 12.1 Sources & features

| Feature | Source | Definition |
|---|---|---|
| `mention_velocity_z` | X/Twitter, Telegram, Reddit | Mentions in 1h vs 7-day baseline, robust z |
| `mention_accel` | " | Second derivative — acceleration matters more than level |
| `sentiment_score` | FinBERT / CryptoBERT on collected text | Mean polarity, weighted by author reach |
| `sentiment_dispersion` | " | Low dispersion + high velocity = coordinated, treat with suspicion |
| `unique_author_ratio` | " | Low ratio = bot/astroturf → demote, do not promote |
| `news_catalyst` | CryptoPanic / RSS | Classified: listing, partnership, mainnet, unlock, hack, delisting |
| `news_recency_decay` | " | `exp(−Δt / 2h)` |
| `binance_announcement` | Binance CMS feed | New listing / new perp / monitoring tag — highest-value catalyst class |
| `fear_greed` | Alternative.me | Market regime input |
| `google_trends_z` | Google Trends | Slow, P2 only |

### 12.2 Processing pipeline

```
collector (per source) → dedupe (SimHash) → language filter → spam/bot filter
  → entity resolution (ticker + project name + contract address → symbol)
  → sentiment model (batched, GPU optional) → aggregate per symbol per 5 min
  → write to sentiment_events + Redis hot cache (TTL 30 min)
```

**Entity resolution is the hard part.** Tickers collide with English words ($BOME, $NOT, $ID, $ME, $ALL) and across projects. Requirements:
- Maintain an alias table per symbol (ticker, project name, common misspellings, contract addresses, official handles).
- Require `$`-prefix or a co-occurring project name for high-ambiguity tickers.
- Maintain a stop-list of tickers that are unresolvable in free text; for these, only count mentions from curated accounts.
- Log resolution confidence; mentions below 0.7 confidence do not count toward velocity.

### 12.3 Scoring rules

- Sentiment is a **modifier, not a trigger**. Maximum contribution to the composite is capped (default 8 points).
- **A negative catalyst is a veto, not a demotion**: hack, exploit, delisting notice, or regulatory action → immediate hard veto and, if a position is open, an exit alert.
- Coordinated-promotion signature (`mention_velocity_z > 4` AND `unique_author_ratio < 0.3` AND `sentiment_dispersion` low) → **demote and flag `PROMO_SUSPECT`**. This pattern indicates an organised promotion, which historically precedes a sharp reversal that traps late entrants. The system treats it as elevated risk, not opportunity.

---

## 13. Multi-timeframe confirmation

### 13.1 Role of each timeframe

| TF | Role | Must satisfy |
|---|---|---|
| **1h** | *Context.* Is the higher structure permissive? | Close > EMA50(1h) OR reclaiming it; not in the lower half of a 1h downtrend; ADX(1h) not falling below 15 |
| **15m** | *Confirmation.* Is a real trend forming? | EMA9 > EMA21, MACD hist > 0 and rising, RSI 50–75, ADX ≥ 20 |
| **5m** | *Trigger.* Has ignition occurred? | Squeeze release OR Donchian(20) break, RVOL ≥ 3, CVD rising, close in top 35% of bar range |
| **1m** | *Timing & guard.* Precise entry and immediate invalidation. | Not extended > 2.5 ATR(1m) above EMA21(1m); spread within bounds; no exhaustion wick |

### 13.2 Alignment scoring

```
mtf_score = Σ_tf w_tf · align_tf          w = {1h:0.30, 15m:0.30, 5m:0.28, 1m:0.12}
align_tf ∈ [0,1]  (fraction of that TF's conditions satisfied)

mtf_multiplier = 0.75 + 0.45 · mtf_score        # range [0.75, 1.20]
```

Applied multiplicatively to the composite score.

### 13.3 Hard MTF rules

- **1h veto:** if `close(1h) < EMA200(1h)` AND `ema_slope_200(1h) < 0` AND `rs_btc < 0` → cap tier at `WATCH`. Fighting a broken higher structure is the most common way this class of system bleeds.
- **Conflict rule:** if 5m says ignition but 15m MACD histogram is negative and falling, require an additional +8 composite points to emit.
- **Staleness rule:** all TFs must be computed from bars whose close is within `2 × TF` of now, else `MTF_STALE` and suppress.
- **Freshness bonus:** ignition detected on 5m within the last 3 bars → +5; older than 12 bars → −10 (we are late).

---

## 14. Detection algorithm & scoring methodology

### 14.1 Factor sub-scores

Eight factor groups, each producing a 0–100 sub-score. Default weights (must be configurable and versioned):

| # | Factor | Weight | Principal inputs |
|---|---|---|---|
| F1 | **Volume & order flow** | 0.22 | `rvol_tod`, `vol_z`, `cvd_slope`, `taker_buy_ratio`, `large_print_delta`, `vol_accel` |
| F2 | **Derivatives positioning** | 0.20 | `oi_change_z`, `oi_price_quadrant`, `funding_z` (non-monotonic), `smart_dumb_spread`, `basis_z` |
| F3 | **Momentum & trend** | 0.18 | `ema_stack`, `macd_hist_slope`, `rsi_regime`, `adx`, `rs_btc`, `structure_break_up` |
| F4 | **Order book & liquidity** | 0.12 | `vacuum_score`, `depth_imbalance_50`, `ask_erosion_rate`, `liquidity_asymmetry`, `spread_bps` |
| F5 | **Volatility regime** | 0.10 | `ttm_squeeze`, `squeeze_release`, `bb_bandwidth_percentile`, `atr_expansion`, `rv_ratio` |
| F6 | **Liquidation fuel** | 0.08 | `liq_fuel_above`, `short_liq_ratio`, `liq_cascade_flag`, `nearest_short_cluster_pct` |
| F7 | **Sentiment & catalyst** | 0.06 | `mention_accel`, `news_catalyst`, `binance_announcement`, `sentiment_score` |
| F8 | **On-chain & whale** | 0.04 | `exch_netflow_z`, `whale_net_direction`, `smart_money_flag`, `dex_volume_24h_change` |

Weights sum to 1.00. When a factor is `degraded` or `unavailable`, its weight is **redistributed proportionally across available factors** and the signal is tagged with which factors were missing.

### 14.2 Sub-score construction

Each factor sub-score is a bounded weighted sum of normalised feature contributions:

```python
def subscore(features: dict, spec: FactorSpec) -> tuple[float, list[Contribution]]:
    total, contributions = 0.0, []
    for f in spec.features:
        raw = features.get(f.name)
        if raw is None:
            continue                       # missing -> excluded, weight redistributed
        x = f.transform(raw)               # z-score, percentile, or categorical map
        c = f.curve(x)                     # response curve in [-1, 1]
        contributions.append(Contribution(f.name, raw, x, c, f.weight, c * f.weight))
        total += c * f.weight
    norm = sum(f.weight for f in spec.features if features.get(f.name) is not None)
    score = 50.0 + 50.0 * (total / norm if norm else 0.0)   # centre at 50
    return clamp(score, 0, 100), contributions
```

**Response curves** — the choice of curve per feature is where the domain knowledge lives:

| Curve type | Use for | Shape |
|---|---|---|
| `linear_clipped(lo, hi)` | Monotonic-benefit features (`cvd_slope`) | Ramp from −1 to +1 |
| `logistic(k, x0)` | Threshold-like features (`rvol`) | S-curve; below x0 contributes ~nothing |
| `inverted_u(peak, width)` | **Non-monotonic features** (`funding_z`, `rsi`) | Peaks at the healthy zone, falls off on both sides |
| `step(map)` | Categorical (`oi_price_quadrant`, `news_catalyst`) | Discrete values |
| `decay(halflife)` | Recency (`ignition_age`, `news_recency`) | Exponential |

`funding_z` and `rsi` **must** use `inverted_u`. Treating "more is better" for these is the most common modelling error in this domain: it makes the system buy exactly when the crowd is maximally leveraged into the same trade.

### 14.3 Hard veto gates

Evaluated before scoring. Any true → no signal, reason recorded.

| Gate | Condition |
|---|---|
| `LOW_LIQUIDITY` | `quoteVolume24h < $10M` OR `depth_usd_25bps < $30k` |
| `WIDE_SPREAD` | `spread_bps > 8` (rolling 1-min median) |
| `LATE` | `return_4h > 25%` OR `captured_fraction_estimate > 0.4` |
| `EXTENDED` | `rsi(15m) > 82` AND `bb_percent_b(15m) > 1.0` AND `dist_ema21_atr(15m) > 3` |
| `CROWDED_LONG` | `funding_z > 2.5` AND `oi_percentile_30d > 0.95` |
| `BEARISH_HTF` | `close(1h) < EMA200(1h)` AND `ema_slope_200(1h) < 0` AND `rs_btc_1h < 0` |
| `MARKET_RISK_OFF` | BTC return(1h) < −2% OR BTC realised vol at 30d high OR total-market liquidations > 3σ |
| `UNLOCK_RISK` | Token unlock ≥ 2% of supply within 24h |
| `NEGATIVE_CATALYST` | Hack, exploit, delisting notice, monitoring tag, regulatory action |
| `WASH_SUSPECT` | `wash_score > 0.7` |
| `SYMBOL_STATE` | Status ≠ `TRADING`, or listed < 14 days (v1; relax later with cross-sectional baselines) |
| `DATA_QUALITY` | `data_quality < 0.75` OR book `STALE` OR `MTF_STALE` |
| `EXPOSURE_LIMIT` | Portfolio constraint breach (§16.5) |

`LATE`, `EXTENDED` and `CROWDED_LONG` are the gates that keep this a *detection* system rather than a chase system. They will suppress signals during exciting-looking moves. That is the intent.

### 14.4 Composite score

```
base        = Σ_i (w_i × subscore_i)          normalised over available factors
mtf_adj     = base × mtf_multiplier            # §13.2, [0.75, 1.20]
regime_adj  = mtf_adj × regime_multiplier      # §14.6, [0.6, 1.1]
penalties   = spoof_penalty + promo_penalty + degraded_penalty + cold_start_penalty
composite   = clamp(regime_adj − penalties, 0, 100)
```

### 14.5 Calibrated probability & ML blending

Raw composite scores are **not** probabilities and must never be shown as one.

1. **Calibration (P0):** fit isotonic regression mapping `composite → P(label = +1)` on a rolling 90-day window, refit weekly. Display the calibrated probability, keep the score as a secondary sort key.
2. **ML model (P1):** LightGBM binary classifier on the triple-barrier label.
   - Features: the full vector from §6–§13 (~180 features), plus cross-sectional ranks and market-regime context.
   - Validation: **purged, embargoed walk-forward K-fold** (embargo ≥ 8h = one full label horizon) to prevent leakage from overlapping label windows. Standard K-fold on this data leaks and will produce beautiful, worthless metrics.
   - Class imbalance: expect 5–15% positives. Use scale_pos_weight, evaluate with PR-AUC not ROC-AUC.
   - Explainability: SHAP values per prediction, surfaced in the UI alongside the rule breakdown.
3. **Blending (P1):**
   ```
   p_final = α · p_ml + (1 − α) · p_rules       α default 0.5, per-profile configurable
   ```
   With a guard: if `|p_ml − p_rules| > 0.35`, tag `MODEL_DISAGREEMENT` and cap the tier at `MEDIUM`. Disagreement between an interpretable model and a learned one is information, not noise.
4. **Drift:** monitor PSI on the top-20 features and on `p_final`; PSI > 0.25 → alert and freeze auto-promotion of the model.

### 14.6 Market regime & correlation clustering

**Regime classification** (recomputed every 5 min from BTC + ETH + total market):

| Regime | Detection | `regime_multiplier` |
|---|---|---|
| `RISK_ON` | BTC 4h return > 0, BTC realised vol below 60th pctile, positive breadth | 1.10 |
| `NEUTRAL` | Default | 1.00 |
| `CHOPPY` | BTC ADX(1h) < 15, breadth near 0.5 | 0.85 |
| `RISK_OFF` | BTC 1h return < −1.5% OR market-wide liq spike | 0.60 |
| `HALT` | BTC 1h return < −4% OR exchange-wide anomaly | 0 (suppress all) |

**Correlation clustering:** hierarchical clustering on 30-day return correlations, recomputed daily, producing sector groups (L1s, memes, AI, DeFi, RWA, …). Used for (a) relative strength within cluster, (b) portfolio correlation limits, (c) detecting sector-wide rotation (many cluster members igniting simultaneously → *promote* the leaders, *demote* the laggards, which are usually the late chase).

### 14.7 Tiering

| Tier | Condition | Behaviour |
|---|---|---|
| `HIGH` | `p_final ≥ 0.55` AND `composite ≥ 78` AND all confirmations present | Full alert on all channels, trade plan armed |
| `MEDIUM` | `p_final ≥ 0.42` AND `composite ≥ 68` | In-app + Telegram, plan shown, reduced size |
| `WATCH` | `composite ≥ 58` | Dashboard only, no push, added to watchlist |
| `SUPPRESSED` | Vetoed or below threshold | Recorded for analytics, not surfaced by default |

Thresholds are per-profile config and must be **re-derived from calibration after every model refit**, not hardcoded once.

### 14.8 Worked pseudocode — evaluation loop

```python
async def on_bar_close(symbol: str, ts: int) -> Signal | None:
    fv = await feature_store.get(symbol, ts)              # versioned feature vector
    if (veto := veto_gates.evaluate(fv, portfolio, regime)):
        await repo.record_veto(symbol, ts, veto)
        return None

    subs = {f.id: subscore(fv, f) for f in profile.factors}
    base = weighted_average(subs, profile.weights, skip_missing=True)

    composite = clamp(
        base * mtf_multiplier(fv) * regime.multiplier - penalties(fv), 0, 100
    )
    p_rules = calibrator.transform(composite)
    p_ml    = await model.predict_proba(fv) if model.enabled else None
    p_final = blend(p_rules, p_ml, profile.alpha)

    tier = tier_for(p_final, composite, profile)
    if tier is Tier.SUPPRESSED:
        return None
    if not hysteresis.confirm(symbol, composite, profile):   # N consecutive + cooldown
        return None

    plan = trade_planner.build(symbol, fv, portfolio, profile)
    if plan is None:                                          # unsizeable / bad RR
        return None

    return await signal_manager.emit(
        symbol, ts, tier, composite, p_final, subs, plan, fv.version
    )
```

---

## 15. Signal lifecycle state machine

```mermaid
stateDiagram-v2
    [*] --> CANDIDATE: composite >= watch_threshold
    CANDIDATE --> ARMED: hysteresis confirmed + tier >= MEDIUM
    CANDIDATE --> DECAYED: score falls below threshold
    ARMED --> TRIGGERED: entry condition met (breakout confirm / pullback fill)
    ARMED --> INVALIDATED: veto fires, structure breaks, or arm_ttl expires
    TRIGGERED --> IN_TRADE: fill confirmed (paper or live)
    TRIGGERED --> MISSED: price ran beyond max_chase before fill
    IN_TRADE --> PARTIAL: TP1 hit, stop moved to breakeven
    PARTIAL --> CLOSED_WIN: remaining TPs or trail hit
    PARTIAL --> CLOSED_BE: trailed stop hit at/above entry
    IN_TRADE --> CLOSED_LOSS: stop hit
    IN_TRADE --> CLOSED_TIME: max hold elapsed
    IN_TRADE --> CLOSED_EXIT_SIGNAL: exhaustion exit fired
    DECAYED --> [*]
    INVALIDATED --> [*]
    MISSED --> [*]
    CLOSED_WIN --> LABELLED
    CLOSED_LOSS --> LABELLED
    CLOSED_BE --> LABELLED
    CLOSED_TIME --> LABELLED
    CLOSED_EXIT_SIGNAL --> LABELLED
    LABELLED --> [*]: outcome recorded at t0 + 8h
```

**Every transition is persisted to `signal_events` with the triggering feature values.** Post-hoc analysis of *why* signals decayed or were invalidated is as valuable as analysis of the winners, and it is impossible to reconstruct later if not captured at the moment.

Timeouts: `CANDIDATE` TTL 30 min · `ARMED` TTL 20 min · `TRIGGERED` TTL 5 min · `IN_TRADE` max hold 8 h (aligned to the label horizon).

**Outcome labelling runs for every signal regardless of whether it was traded** — including `SUPPRESSED` and vetoed ones. This produces the counterfactual dataset needed to test whether the veto gates are earning their keep or just costing money.

---

## 16. Trade logic — entry, TP, SL, sizing, risk

### 16.1 Entry

Three entry modes; the planner selects based on the ignition profile.

| Mode | When selected | Mechanics |
|---|---|---|
| **A. Breakout confirmation** | Squeeze release or Donchian break with strong CVD | Enter on close of the confirming 5m bar, or on a 1m close above the break level + 0.15 ATR. Market or aggressive limit. |
| **B. Pullback / retest** | Ignition already occurred, price extended > 1.5 ATR | Resting limit at the higher of `AVWAP(ignition)`, `EMA21(5m)`, or the retest of the broken level. Requires the pullback to hold with declining volume. |
| **C. Scaled** | High score but elevated uncertainty | 50% at market, 50% resting at pullback zone. If pullback never fills, position remains half-size — accepted. |

**Entry guards:**
- `max_chase`: cancel/skip if price has moved > `0.5 × ATR(5m)` beyond the planned entry before fill.
- `max_slippage_bps`: 15 bps for majors, 30 bps for small caps; abort if the estimated market-order slippage (computed from the live book, not assumed) exceeds it.
- Entry order sized so that it consumes < 15% of `depth_usd_25bps` — if the plan cannot fit in the book without moving price, it is not a valid plan.
- No entry within 90 s of a funding settlement, or during the first 5 minutes after a `DATA_QUALITY` recovery.

### 16.2 Stop-loss

Compute all candidates, take the **most conservative structurally valid** one:

```python
atr_stop        = entry - k_atr * atr_15m                 # k_atr default 1.5
structure_stop  = last_swing_low_5m - 0.25 * atr_5m
ignition_stop   = ignition_bar_low - 0.15 * atr_5m
avwap_stop      = avwap_ignition - 0.3 * atr_5m

stop = min(atr_stop, structure_stop, ignition_stop, avwap_stop)   # furthest from entry

# floors and ceilings
min_dist = max(3 * spread_bps_price, 0.35 * atr_15m, 2 * tick_size)
max_dist = min(0.035 * entry, 2.5 * atr_15m)      # never risk more than 3.5% price move

stop = clamp_distance(entry, stop, min_dist, max_dist)
```

Rules:
- If `stop` must be clamped to `max_dist` to be acceptable, **reject the trade** — the structure is too wide for the risk model, and forcing it produces a stop that sits in noise.
- If `liq_fuel_below` shows a large long-liquidation cluster between entry and stop, move the stop below that cluster or reject. Placing a stop inside a liquidation pocket is placing it exactly where the market is incentivised to go.
- Stops are **not** placed as resting exchange orders in v1 (they telegraph position and can be hunted on illiquid symbols). Use a monitored stop with a hard exchange-side `STOP_MARKET` at `stop − 0.5 ATR` as a disaster backstop. Document this trade-off explicitly with the trader.

### 16.3 Take-profit & exits

| Level | Target | Action |
|---|---|---|
| TP1 | `entry + 1.0 R` | Close 40%; move stop to breakeven + fees |
| TP2 | `entry + 2.0 R` | Close 30%; trail remainder |
| TP3 | `entry + 3.5 R` or structure (prior HTF resistance, VWAP+2σ, value-area high) | Close 20% |
| Runner | 10% | Chandelier trail: `highest_high_since_entry − 3 × ATR(5m)` |

TP levels snap to the nearest **structural** level within 0.4 R (prior swing high, round number, POC, liquidation cluster edge) — targets sitting just beyond a visible cluster of resting liquidity rarely fill.

**Discretionary exit triggers (any → close remainder):**
- Bearish CVD divergence on 15m while price makes a new high.
- `oi_change_5m < −3%` while price is flat or falling (positions unwinding into strength).
- `funding_z > 3` (the trade has become the crowded trade).
- Liquidation cascade *against* the position.
- `rsi(5m) > 85` with an upper wick > 55% of bar range.
- Time stop: no TP1 within 90 minutes → close at market. Momentum trades that stall usually fail.
- Regime shift to `RISK_OFF` → reduce to 50%; `HALT` → flatten.

### 16.4 Position sizing

```python
risk_amount   = equity * risk_pct                 # default 0.75%, per-tier adjusted
stop_distance = abs(entry - stop)
qty_raw       = risk_amount / stop_distance
qty           = round_to_step(qty_raw, lot_step)  # respect LOT_SIZE / MARKET_LOT_SIZE
notional      = qty * entry

# tier scaling
tier_factor   = {HIGH: 1.0, MEDIUM: 0.6, WATCH: 0.0}[tier]
qty          *= tier_factor

# confidence scaling (optional, half-Kelly style, capped)
edge_factor   = clamp(0.5 + (p_final - 0.5) * 2, 0.5, 1.25)
qty          *= edge_factor

# leverage derivation and safety
leverage_req  = notional / margin_allocated
liq_price     = estimate_liquidation(entry, leverage, side, mmr)
assert abs(entry - liq_price) >= 3 * stop_distance     # else reduce leverage
leverage      = min(leverage, profile.max_leverage, exchange_bracket(notional).max_leverage)

# book capacity
assert notional <= 0.15 * depth_usd_25bps
```

Validate against `PRICE_FILTER`, `LOT_SIZE`, `MARKET_LOT_SIZE`, `MIN_NOTIONAL`, and `PERCENT_PRICE` from `exchangeInfo` before submission. A rejected order due to filter violation is a P0 bug, not a runtime condition.

### 16.5 Portfolio risk constraints

| Constraint | Default | Behaviour on breach |
|---|---|---|
| Max concurrent positions | 5 | New signals downgraded to `WATCH` |
| Max aggregate open risk | 3.0% of equity | Block new entries |
| Max positions per correlation cluster | 2 | Block; suggest the higher-scoring symbol |
| Max notional per symbol | 20% of equity | Cap size |
| Max total notional | 3× equity | Cap size |
| Daily realised loss limit | 3% | **Halt new signals for 24h**, existing positions managed to exit |
| Weekly realised loss limit | 7% | Halt for the week; require manual re-enable |
| Consecutive losses | 4 | Halt 4h, force review; auto-reduce `risk_pct` by 25% for the next 10 trades |
| Max funding cost accrual | 0.15% of notional | Warn; exit if trade is not in profit |

The daily and weekly limits are **hard circuit breakers implemented in the risk engine**, not advisory UI warnings. They cannot be overridden without an explicit, logged, re-authenticated action.

### 16.6 Cost model (must be applied in scoring, planning and backtest)

```
taker_fee   = 0.05%  (VIP0; 0.04% with BNB discount — read from account, do not hardcode)
maker_fee   = 0.02%
round_trip  = entry_fee + exit_fee                     # ~0.10% taker/taker
funding     = Σ over held periods of (rate × notional)  # settles 3×/day for most symbols
slippage    = modelled from live book depth, not a flat assumption
```

**A trade must clear `round_trip + expected_slippage + expected_funding` before it has any edge at all.** For a 1R target on a 1.5% stop, fees alone consume ~7% of the gross. Reject any plan where `expected_value_after_costs <= 0`; surface `net_expected_R` on the signal card so the trader sees the post-cost number, not the gross one.

### 16.7 Execution (P1, gated)

- Order types: `LIMIT` (post-only for pullback entries), `MARKET` (breakout entries), `STOP_MARKET` (backstop), `TAKE_PROFIT_MARKET` (partial TPs), all with `reduceOnly` where appropriate.
- `newClientOrderId` = deterministic UUID derived from `signal_id + leg` for idempotency and reconciliation.
- Position mode: one-way (not hedge) in v1. Margin mode: isolated per symbol.
- Reconcile local state against the user data stream and a periodic `GET /fapi/v2/positionRisk` sweep every 30 s. **Exchange state is the source of truth**; on divergence, halt trading and alert.
- Order rate limits: 300 orders/10 s, 1200/min. Queue and throttle.
- All live-mode actions require the trading toggle (§24.3) and are written to an immutable audit log.

---

## 17. Backtesting, validation & promotion gates

### 17.1 Backtester requirements

| ID | Requirement |
|---|---|
| BT-1 | Event-driven replay of stored raw events in original order and timing, feeding the **same** feature-engine and scoring code as live (shared package, not a reimplementation). |
| BT-2 | Fill simulation against the reconstructed order book: market orders walk the book; limit orders fill only when the book trades through the level plus a queue-position assumption. |
| BT-3 | Model fees, funding accrual at actual settlement times, and exchange filters. |
| BT-4 | Support parameter sweeps and walk-forward optimisation with purged/embargoed splits. |
| BT-5 | Deterministic and seeded; the same inputs produce byte-identical outputs. |
| BT-6 | Report the full metric set (§17.2) with bootstrap confidence intervals, not point estimates. |
| BT-7 | **Golden replay test in CI:** replay a stored 24h window and assert the signals produced match the signals that were produced live, exactly. This is the primary defence against look-ahead bias creeping in. |

### 17.2 Metric set

| Metric | Definition |
|---|---|
| Hit rate | Fraction of signals labelled `+1` |
| Precision@k | Precision of the top-k signals per day by score |
| Expectancy (R) | `mean(R_realised)` net of costs |
| Profit factor | Gross win / gross loss |
| Sharpe / Sortino | On the trade-level return series, annualised |
| Max drawdown | Peak-to-trough on the equity curve |
| Time to TP1 | Distribution, median and p90 |
| Early rate | Fraction with `is_early == true` (§2.3) |
| Adverse excursion | MAE distribution — is the stop sized correctly? |
| Favourable excursion | MFE distribution — are targets leaving money on the table? |
| Veto cost | Realised R of vetoed signals had they been taken (are the gates helping?) |
| Regime slice | All of the above, per market regime |

### 17.3 Promotion gates — a strategy profile may not go live until

1. ≥ 500 labelled signals in walk-forward out-of-sample testing.
2. Out-of-sample expectancy > 0 net of modelled costs, with the **lower** bound of a 95% bootstrap CI also > 0.
3. Performance holds across at least two distinct market regimes.
4. ≥ 30 consecutive days of paper trading in shadow mode with live data, with realised metrics inside the CI of the backtest (a large gap means the fill/slippage model is wrong).
5. Max drawdown in paper trading within the configured tolerance.
6. Golden-replay test green.
7. A documented, signed-off review of the top 20 losing signals — a human must be able to explain what happened in each.

> **Expect gate 4 to fail the first time.** Backtests of momentum systems on crypto perps are systematically optimistic because fills, slippage on small caps, and funding are all modelled generously. Budget the schedule accordingly.

### 17.4 Guarding against the classic failure modes

| Failure mode | Mitigation |
|---|---|
| Look-ahead bias | Shared code path + golden replay; closed bars only; explicit `as_of` on every feature |
| Label leakage across overlapping 8h windows | Purged K-fold with ≥ 8h embargo |
| Survivorship bias | Include delisted symbols in the historical universe with their full history |
| Overfitting to a sweep | Limit parameter count; report deflated Sharpe; hold out a final untouched period |
| Multiple-testing | Track the number of configurations tested; apply a Bonferroni-style haircut to significance claims |
| Regime dependence | Explicit regime slicing; refuse to promote on a single-regime sample |
| Volume/wash contamination in labels | Apply the §8.4 wash filters to the *label* set, not just live |

---

## 18. Backend architecture

### 18.1 Service topology

```
                        ┌──────────────────────────────────────┐
   Binance fapi WS ────▶│  md-ingestor  (N shards, asyncio)    │
   Binance fapi REST ──▶│  · WS pool, book reconstruction      │
                        │  · normalise → protobuf/msgpack      │
                        └───────────────┬──────────────────────┘
                                        │ Redis Streams (hot bus)
                        ┌───────────────▼──────────────────────┐
                        │  feature-engine (M workers, sharded  │
                        │  by symbol hash)                     │
                        │  · incremental indicators, MTF roll  │
                        │  · writes feature vectors            │
                        └───────────────┬──────────────────────┘
                                        │
              ┌─────────────────────────┼──────────────────────────┐
              ▼                         ▼                          ▼
    ┌──────────────────┐    ┌────────────────────┐    ┌────────────────────┐
    │ scoring-engine   │    │ liq-heatmap-worker │    │ sentiment / onchain│
    │ · rules + veto   │    │                    │    │ workers (sidecar)  │
    │ · ML inference   │    └─────────┬──────────┘    └─────────┬──────────┘
    └────────┬─────────┘              │                          │
             │                        └──────────┬───────────────┘
             ▼                                   ▼
    ┌──────────────────┐              ┌────────────────────┐
    │ signal-manager   │◀────────────▶│  Redis (hot state) │
    │ · state machine  │              └────────────────────┘
    │ · hysteresis     │
    └────────┬─────────┘
             ├──────────────▶ risk-engine ──▶ execution-service (gated)
             ├──────────────▶ notifier (Telegram / Discord / push)
             ▼
    ┌──────────────────────────────────────────┐
    │ api-gateway (FastAPI): REST + client WS  │◀──▶ Next.js dashboard
    └──────────────────────────────────────────┘
             │
             ▼
    TimescaleDB  ·  ClickHouse (tape, optional)  ·  S3/MinIO (parquet, models)
```

### 18.2 Service responsibilities

| Service | Responsibility | Scaling |
|---|---|---|
| `md-ingestor` | WS pool management, book reconstruction, REST polling with weight governor, normalisation, raw persistence | Horizontal by symbol shard; each shard owns a disjoint symbol set |
| `feature-engine` | Incremental indicator state, MTF aggregation, feature vector emission | Horizontal by `hash(symbol) % M`; state is per-symbol so sharding is clean |
| `scoring-engine` | Veto gates, sub-scores, composite, calibration, ML inference | Horizontal, stateless; batches ML inference per bar-close tick |
| `signal-manager` | Lifecycle state machine, hysteresis, dedupe, cooldown, persistence | Single writer per symbol (partitioned consumer group) to avoid races |
| `risk-engine` | Sizing, portfolio constraints, circuit breakers | Single instance with leader election — **must** be single-writer for correctness |
| `execution-service` | Order placement, user-data-stream reconciliation | Single instance, leader-elected |
| `api-gateway` | REST, client WS fan-out, auth | Horizontal; WS fan-out via Redis pub/sub so any replica can serve any client |
| `notifier` | Alert delivery, rate limiting, coalescing | Horizontal, idempotent by `(signal_id, channel, event)` |
| `workers` | Sentiment, on-chain, liquidation heatmap, labelling, housekeeping | Independent, Celery/Arq or APScheduler |
| `backtester` | Offline replay | Batch job |

### 18.3 Technology choices & rationale

| Concern | Choice | Why |
|---|---|---|
| Async runtime | `asyncio` + `uvloop` | Mature, and this is an IO-bound problem |
| JSON | `orjson` | 2–5× stdlib; matters at 40k msg/s |
| Serialisation on the bus | msgpack (v1) → protobuf (v2) | Compact, schema-evolvable |
| Message bus | **Redis Streams** (v1) → **Redpanda/Kafka** (v2) | Redis Streams gives consumer groups + replay with one dependency; move when retention or throughput demands it |
| Numeric compute | NumPy + Numba for hot loops; Polars for batch | Avoid pandas in the hot path — object overhead and copy semantics |
| Heavy CPU | Separate worker processes, never in the event loop | A blocking indicator computation stalls every WS connection on that process |
| Time series DB | **TimescaleDB** (Postgres 16 + hypertables, compression, continuous aggregates) | One database for relational + time series; continuous aggregates give free 5m/15m/1h rollups |
| Tape storage | **ClickHouse** (optional, for aggTrades at full fidelity) | Timescale can hold it but ClickHouse is dramatically better for tick-scan analytics |
| Hot state | **Redis** (feature cache, order books, active signals, pub/sub) | Sub-ms reads for the API path |
| Object store | S3 / MinIO | Parquet archives, model artifacts, backtest outputs |
| API | FastAPI + Pydantic v2 + Uvicorn | Native async, OpenAPI generation for typed frontend clients |
| ML | LightGBM + scikit-learn; MLflow for registry | Tabular data; gradient boosting outperforms deep nets here and trains in minutes |
| Scheduler | APScheduler (in-process) or Arq (distributed) | |
| Containerisation | Docker + docker compose (dev) → Kubernetes (prod) | |

**Deliberate non-choices:** no microservice mesh, no gRPC between every component, no Kafka on day one, no deep learning. Each adds operational surface disproportionate to its benefit at this scale. The bottleneck will be data quality and label design, not infrastructure throughput.

### 18.4 Data flow — worked example

```
t=0.000  Binance emits kline_1m close for SOLUSDT
t=0.180  md-ingestor receives, validates seq, publishes to stream md.kline.1m
t=0.195  feature-engine (shard 3) consumes, updates ring buffers,
         recomputes ~180 features incrementally, writes to Redis + publishes feat.SOLUSDT
t=0.270  scoring-engine consumes, runs veto gates -> pass,
         computes 8 sub-scores, composite = 81.4, calibrated p = 0.58
t=0.390  ML inference (batched with other symbols closing this minute) p_ml = 0.61
         p_final = 0.595 -> tier HIGH
t=0.410  signal-manager: hysteresis confirmed (2nd consecutive), no cooldown conflict
t=0.440  risk-engine: portfolio has capacity, size = 0.75% risk, leverage capped at 8x
t=0.470  trade plan built; signal persisted; published to sig.new
t=0.500  api-gateway fans out over client WS; notifier dispatches Telegram
t=0.680  dashboard renders the signal card
```

---

## 19. Database design

### 19.1 TimescaleDB schema (abridged DDL)

```sql
-- ---------- reference ----------
CREATE TABLE symbols (
  symbol            TEXT PRIMARY KEY,
  base_asset        TEXT NOT NULL,
  quote_asset       TEXT NOT NULL,
  status            TEXT NOT NULL,
  onboard_date      TIMESTAMPTZ,
  tick_size         NUMERIC NOT NULL,
  lot_step          NUMERIC NOT NULL,
  min_notional      NUMERIC NOT NULL,
  max_leverage      INT,
  cluster_id        INT,                    -- correlation cluster
  onchain_coverage  TEXT,                   -- full | partial | none
  is_active         BOOLEAN DEFAULT TRUE,
  updated_at        TIMESTAMPTZ DEFAULT now()
);

-- ---------- market data ----------
CREATE TABLE klines_1m (
  symbol       TEXT NOT NULL,
  ts           TIMESTAMPTZ NOT NULL,        -- bar OPEN time, exchange clock
  open         NUMERIC NOT NULL,
  high         NUMERIC NOT NULL,
  low          NUMERIC NOT NULL,
  close        NUMERIC NOT NULL,
  volume       NUMERIC NOT NULL,
  quote_volume NUMERIC NOT NULL,
  trades       INT NOT NULL,
  taker_buy_base  NUMERIC NOT NULL,
  taker_buy_quote NUMERIC NOT NULL,
  is_final     BOOLEAN NOT NULL DEFAULT TRUE,
  PRIMARY KEY (symbol, ts)
);
SELECT create_hypertable('klines_1m','ts', chunk_time_interval => INTERVAL '1 day');
ALTER TABLE klines_1m SET (timescaledb.compress, timescaledb.compress_segmentby='symbol');
SELECT add_compression_policy('klines_1m', INTERVAL '7 days');

-- rollups as continuous aggregates (5m / 15m / 1h) -- one shown
CREATE MATERIALIZED VIEW klines_5m WITH (timescaledb.continuous) AS
SELECT symbol,
       time_bucket('5 minutes', ts) AS ts,
       first(open, ts) AS open, max(high) AS high,
       min(low)  AS low,  last(close, ts) AS close,
       sum(volume) AS volume, sum(quote_volume) AS quote_volume,
       sum(trades) AS trades, sum(taker_buy_base) AS taker_buy_base
FROM klines_1m GROUP BY 1,2;
SELECT add_continuous_aggregate_policy('klines_5m',
  start_offset => INTERVAL '3 hours', end_offset => INTERVAL '1 minute',
  schedule_interval => INTERVAL '1 minute');

CREATE TABLE agg_trades (          -- or ClickHouse; hypertable if kept in Timescale
  symbol TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL,
  agg_id BIGINT NOT NULL, price NUMERIC NOT NULL, qty NUMERIC NOT NULL,
  is_buyer_maker BOOLEAN NOT NULL,
  PRIMARY KEY (symbol, ts, agg_id)
);
SELECT create_hypertable('agg_trades','ts', chunk_time_interval => INTERVAL '6 hours');

CREATE TABLE book_snapshots (      -- top-20 sampled at 1 Hz
  symbol TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL,
  bids JSONB NOT NULL, asks JSONB NOT NULL,
  spread_bps NUMERIC, depth_usd_25bps NUMERIC, imbalance_50 NUMERIC,
  is_stale BOOLEAN DEFAULT FALSE,
  PRIMARY KEY (symbol, ts)
);
SELECT create_hypertable('book_snapshots','ts', chunk_time_interval => INTERVAL '2 hours');

CREATE TABLE open_interest (
  symbol TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL,
  oi NUMERIC NOT NULL, oi_usd NUMERIC NOT NULL, source TEXT NOT NULL,
  PRIMARY KEY (symbol, ts)
);
SELECT create_hypertable('open_interest','ts', chunk_time_interval => INTERVAL '7 days');

CREATE TABLE funding_rates (
  symbol TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL,
  rate NUMERIC NOT NULL, mark_price NUMERIC, index_price NUMERIC,
  next_funding_time TIMESTAMPTZ, interval_hours INT,
  PRIMARY KEY (symbol, ts)
);

CREATE TABLE long_short_ratios (
  symbol TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL, kind TEXT NOT NULL,  -- global|top_acct|top_pos|taker
  long_ratio NUMERIC, short_ratio NUMERIC, ratio NUMERIC,
  PRIMARY KEY (symbol, ts, kind)
);

CREATE TABLE liquidations (
  symbol TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL,
  side TEXT NOT NULL, price NUMERIC NOT NULL, qty NUMERIC NOT NULL,
  notional_usd NUMERIC NOT NULL, order_status TEXT,
  PRIMARY KEY (symbol, ts, side, price, qty)
);
SELECT create_hypertable('liquidations','ts', chunk_time_interval => INTERVAL '1 day');

CREATE TABLE liq_heatmap (
  symbol TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL,
  method TEXT NOT NULL,                       -- estimated | vendor
  buckets JSONB NOT NULL,                     -- [{price_lo, price_hi, long_usd, short_usd}]
  PRIMARY KEY (symbol, ts)
);

-- ---------- derived ----------
CREATE TABLE features (
  symbol TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL, timeframe TEXT NOT NULL,
  feature_version TEXT NOT NULL,
  data JSONB NOT NULL,                        -- flat map of ~180 features
  data_quality NUMERIC NOT NULL,
  PRIMARY KEY (symbol, ts, timeframe)
);
SELECT create_hypertable('features','ts', chunk_time_interval => INTERVAL '1 day');
CREATE INDEX ON features USING GIN (data jsonb_path_ops);

CREATE TABLE signals (
  id              UUID PRIMARY KEY,
  symbol          TEXT NOT NULL REFERENCES symbols(symbol),
  created_at      TIMESTAMPTZ NOT NULL,
  bar_ts          TIMESTAMPTZ NOT NULL,
  profile_id      UUID NOT NULL,
  feature_version TEXT NOT NULL,
  model_version   TEXT,
  tier            TEXT NOT NULL,             -- HIGH | MEDIUM | WATCH | SUPPRESSED
  composite_score NUMERIC NOT NULL,
  p_final         NUMERIC NOT NULL,
  p_rules         NUMERIC, p_ml NUMERIC,
  subscores       JSONB NOT NULL,            -- {factor_id: {score, weight, contributions[]}}
  veto_reasons    TEXT[],
  degraded_factors TEXT[],
  regime          TEXT NOT NULL,
  plan            JSONB NOT NULL,            -- entry/stop/tps/size/leverage/net_expected_R
  state           TEXT NOT NULL,
  outcome_label   SMALLINT,                  -- -1 | 0 | +1, written at t0+8h
  outcome_r       NUMERIC,
  max_favourable  NUMERIC, max_adverse NUMERIC,
  captured_fraction NUMERIC,
  labelled_at     TIMESTAMPTZ
);
CREATE INDEX ON signals (created_at DESC);
CREATE INDEX ON signals (symbol, created_at DESC);
CREATE INDEX ON signals (tier, created_at DESC) WHERE state <> 'SUPPRESSED';

CREATE TABLE signal_events (
  id BIGSERIAL PRIMARY KEY,
  signal_id UUID NOT NULL REFERENCES signals(id),
  ts TIMESTAMPTZ NOT NULL,
  from_state TEXT, to_state TEXT NOT NULL,
  reason TEXT, snapshot JSONB
);
CREATE INDEX ON signal_events (signal_id, ts);

-- ---------- trading ----------
CREATE TABLE positions (
  id UUID PRIMARY KEY, signal_id UUID REFERENCES signals(id),
  symbol TEXT NOT NULL, side TEXT NOT NULL, mode TEXT NOT NULL,   -- paper | live
  opened_at TIMESTAMPTZ NOT NULL, closed_at TIMESTAMPTZ,
  entry_price NUMERIC, qty NUMERIC, leverage NUMERIC,
  stop_price NUMERIC, tp_levels JSONB,
  realised_pnl NUMERIC, fees_paid NUMERIC, funding_paid NUMERIC,
  r_multiple NUMERIC, close_reason TEXT
);

CREATE TABLE orders (
  id UUID PRIMARY KEY, position_id UUID REFERENCES positions(id),
  client_order_id TEXT UNIQUE NOT NULL, exchange_order_id BIGINT,
  symbol TEXT NOT NULL, type TEXT, side TEXT, qty NUMERIC, price NUMERIC,
  status TEXT, filled_qty NUMERIC, avg_price NUMERIC,
  submitted_at TIMESTAMPTZ, updated_at TIMESTAMPTZ, raw JSONB
);

-- ---------- config & governance ----------
CREATE TABLE strategy_profiles (
  id UUID PRIMARY KEY, name TEXT NOT NULL, version INT NOT NULL,
  config JSONB NOT NULL,          -- weights, thresholds, curves, risk params
  is_active BOOLEAN DEFAULT FALSE, is_shadow BOOLEAN DEFAULT FALSE,
  created_by TEXT, created_at TIMESTAMPTZ DEFAULT now(),
  UNIQUE (name, version)
);

CREATE TABLE model_registry (
  id UUID PRIMARY KEY, name TEXT, version TEXT, artifact_uri TEXT,
  trained_at TIMESTAMPTZ, train_window TSTZRANGE,
  metrics JSONB, calibration JSONB, feature_version TEXT,
  status TEXT     -- training | shadow | active | retired
);

CREATE TABLE audit_log (
  id BIGSERIAL PRIMARY KEY, ts TIMESTAMPTZ DEFAULT now(),
  actor TEXT, action TEXT, entity TEXT, entity_id TEXT,
  before JSONB, after JSONB, ip INET
);
```

### 19.2 Retention & lifecycle

| Table | Hot | Compressed | Archive (Parquet → S3) | Delete |
|---|---|---|---|---|
| `klines_1m` | 7 d | 7 d → ∞ | monthly | never |
| `agg_trades` | 3 d | 3–30 d | daily | 90 d |
| `book_snapshots` | 24 h | 1–7 d | — | 7 d |
| `features` | 30 d | 30–180 d | monthly | 1 y |
| `open_interest`, `funding_rates`, `long_short_ratios`, `liquidations` | 30 d | ∞ | monthly | never |
| `signals`, `signal_events`, `positions`, `orders`, `audit_log` | ∞ | — | yearly | never |

### 19.3 Redis key layout

```
book:{symbol}                 HASH   serialized top-N book + seq + stale flag
feat:{symbol}:{tf}            HASH   latest feature vector (TTL 10m)
score:{symbol}                HASH   latest composite, subscores, tier
signal:active:{symbol}        STRING signal_id of the live signal
signals:ranked                ZSET   score-ordered scanner leaderboard
regime:current                STRING
sentiment:{symbol}            HASH   TTL 30m
onchain:{symbol}              HASH   TTL 60m
heatmap:{symbol}              STRING compressed matrix, TTL 5m
weight:budget                 STRING token bucket for REST weight
lock:risk-engine              STRING leader election
stream:md.*, stream.feat.*, stream.sig.*   STREAMS (bus)
pubsub:ws:{topic}             PUB/SUB fan-out to API replicas
```

---

## 20. API specification

Base: `/api/v1`. Auth: JWT bearer (access 15 min, refresh 7 d, rotating). All list endpoints are cursor-paginated. All responses envelope errors as RFC 9457 `application/problem+json`.

### 20.1 Signals & scanner

| Method | Path | Description |
|---|---|---|
| `GET` | `/signals` | Filters: `tier`, `state`, `symbol`, `min_score`, `min_prob`, `since`, `profile_id`, `include_suppressed`. Sort: `score`, `created_at`, `prob`. |
| `GET` | `/signals/{id}` | Full detail: subscores, contributions, SHAP values, plan, event history, feature snapshot |
| `GET` | `/signals/{id}/chart` | OHLCV + overlays + signal markers for the detail chart |
| `POST` | `/signals/{id}/annotate` | `{taken: bool, note: str, tags: []}` |
| `GET` | `/scanner` | Live ranked table of the full universe: symbol, score, tier, key features, veto reasons, sparkline |
| `GET` | `/symbols` / `/symbols/{symbol}` | Universe metadata, liquidity, cluster |
| `GET` | `/symbols/{symbol}/features` | `?tf=5m&since=&fields=` |
| `GET` | `/symbols/{symbol}/orderbook` | Current reconstructed book + derived metrics |
| `GET` | `/symbols/{symbol}/liquidation-heatmap` | Matrix + method label |
| `GET` | `/symbols/{symbol}/derivatives` | OI / funding / LS series |

### 20.2 Market context

| Method | Path | Description |
|---|---|---|
| `GET` | `/market/regime` | Current regime, multiplier, inputs, history |
| `GET` | `/market/breadth` | % of universe above EMA50, advancing/declining, aggregate OI & funding |
| `GET` | `/market/liquidations` | Market-wide liquidation flow |
| `GET` | `/market/clusters` | Correlation clusters and per-cluster strength |

### 20.3 Trading

| Method | Path | Description |
|---|---|---|
| `GET` | `/positions` | Open + historical, `?mode=paper\|live` |
| `POST` | `/positions` | Open from a signal plan (mode-gated) |
| `PATCH` | `/positions/{id}` | Adjust stop / TP / partial close |
| `DELETE` | `/positions/{id}` | Close at market |
| `GET` | `/orders` | Order history and status |
| `POST` | `/trades/simulate` | Dry-run a plan: size, leverage, liq price, slippage estimate, net expected R |
| `GET` | `/risk/status` | Equity, open risk, constraint utilisation, circuit-breaker state |
| `POST` | `/risk/kill-switch` | Halt (requires re-auth; logged) |

### 20.4 Configuration, analytics, backtests

| Method | Path | Description |
|---|---|---|
| `GET`/`POST` | `/profiles` | List / create strategy profiles |
| `GET`/`PATCH` | `/profiles/{id}` | Read / update (creates a new version; never mutates in place) |
| `POST` | `/profiles/{id}/activate` | Promote (enforces §17.3 gates; fails with the unmet gate list) |
| `GET` | `/analytics/performance` | Metric set with slicing params |
| `GET` | `/analytics/factor-attribution` | Which factors are predictive lately |
| `GET` | `/analytics/veto-cost` | Counterfactual value of each gate |
| `GET`/`POST` | `/backtests` | List / launch (async job) |
| `GET` | `/backtests/{id}` | Status + results + equity curve + trade list |
| `GET`/`PUT` | `/alerts/config` | Channels, tier thresholds, quiet hours |
| `GET` | `/health`, `/ready`, `/metrics` | Liveness, readiness, Prometheus |
| `GET` | `/system/status` | Per-stream ingestion health, lag, weight utilisation, data-quality summary |

### 20.5 Response example

```jsonc
// GET /api/v1/signals/6f1c…  (abridged)
{
  "id": "6f1c…", "symbol": "SOLUSDT", "created_at": "2026-08-03T09:14:00Z",
  "tier": "HIGH", "state": "ARMED",
  "composite_score": 81.4, "probability": 0.595,
  "probability_source": {"rules": 0.58, "ml": 0.61, "alpha": 0.5},
  "regime": "RISK_ON", "regime_multiplier": 1.10,
  "mtf": {"h1": 0.83, "m15": 0.91, "m5": 1.0, "m1": 0.75, "multiplier": 1.14},
  "subscores": {
    "volume_flow":   {"score": 88, "weight": 0.22, "contribution": 19.4,
                      "top": [{"f":"rvol_tod","raw":6.2,"z":4.1,"contrib":0.31},
                              {"f":"cvd_slope","raw":1.8e6,"z":3.4,"contrib":0.24}]},
    "derivatives":   {"score": 79, "weight": 0.20, "contribution": 15.8},
    "momentum":      {"score": 74, "weight": 0.18, "contribution": 13.3},
    "orderbook":     {"score": 83, "weight": 0.12, "contribution": 10.0},
    "volatility":    {"score": 91, "weight": 0.10, "contribution": 9.1},
    "liquidation":   {"score": 68, "weight": 0.08, "contribution": 5.4},
    "sentiment":     {"score": 55, "weight": 0.06, "contribution": 3.3, "degraded": true},
    "onchain":       {"score": null,"weight": 0.00, "contribution": 0.0, "unavailable": true}
  },
  "reasons": [
    "Bollinger squeeze released after 18 bars of compression (5m)",
    "Relative volume 6.2× the 20-day same-minute baseline",
    "Open interest +4.1% in 15m with price up 1.8% — new longs, not short covering",
    "Ask-side depth within 50bps is 41% of its 20-day median — thin ceiling"
  ],
  "warnings": ["Sentiment feed stale (last update 41m ago) — weight redistributed"],
  "plan": {
    "entry_mode": "breakout_confirm", "entry": 184.20, "entry_zone": [183.90, 184.60],
    "stop": 181.05, "risk_per_unit": 3.15, "r_pct": 1.71,
    "targets": [{"level":187.35,"r":1.0,"close_pct":40},
                {"level":190.50,"r":2.0,"close_pct":30},
                {"level":195.23,"r":3.5,"close_pct":20}],
    "trail": {"type":"chandelier","atr_mult":3.0,"tf":"5m"},
    "qty": 24.4, "notional_usd": 4494, "leverage": 6,
    "est_liq_price": 158.40, "liq_buffer_r": 8.2,
    "max_hold_minutes": 480, "time_stop_minutes": 90,
    "est_slippage_bps": 4.2, "est_round_trip_cost_bps": 10.0,
    "net_expected_r": 0.34
  },
  "feature_version": "fv-2026.07.3", "model_version": "lgbm-2026.07.28",
  "data_quality": 0.98
}
```

---

## 21. Real-time WebSocket design

### 21.1 Client protocol (`WSS /ws/v1/stream`)

Auth: short-lived ticket obtained from `POST /api/v1/ws/ticket`, passed as `?ticket=`. Never put a JWT in a query string that lands in logs.

**Envelope (server → client):**
```jsonc
{ "v": 1, "type": "data", "topic": "signals", "seq": 918273,
  "ts": 1754212440123, "data": { /* payload */ } }
```

**Client → server:**
```jsonc
{ "op": "subscribe",   "topics": ["signals", "scanner", "symbol:SOLUSDT"] }
{ "op": "unsubscribe", "topics": ["symbol:SOLUSDT"] }
{ "op": "resume",      "topic": "signals", "last_seq": 918200 }
{ "op": "ping" }
```

### 21.2 Topics

| Topic | Payload | Cadence |
|---|---|---|
| `signals` | New signals + state transitions | Event-driven |
| `scanner` | Delta updates to the ranked table | Batched, 1 Hz |
| `symbol:{sym}` | Price, features, book metrics, derivatives | Batched, 2 Hz |
| `symbol:{sym}:book` | Top-20 book | Throttled, 4 Hz |
| `symbol:{sym}:heatmap` | Liquidation matrix | 1 / 60 s |
| `positions` | Position and PnL updates | Event-driven + 1 Hz PnL |
| `market` | Regime, breadth, market-wide liquidations | 0.2 Hz |
| `system` | Ingestion health, data-quality changes | On change |
| `alerts` | Alert deliveries | Event-driven |

### 21.3 Delivery rules

| ID | Requirement |
|---|---|
| WS-1 | Server SHALL batch and coalesce updates per topic on a fixed tick — never forward raw exchange message rates to browsers. A single symbol can emit hundreds of book diffs per second; the UI needs 2–4. |
| WS-2 | Server SHALL send only deltas for `scanner` after an initial snapshot, with a periodic full snapshot every 60 s for self-healing. |
| WS-3 | Every message carries a monotonic per-topic `seq`; clients detect gaps and issue `resume`, falling back to a REST snapshot if the gap exceeds the server buffer (last 500 messages / 60 s). |
| WS-4 | Heartbeat every 15 s; client disconnects and reconnects with jittered backoff after 45 s of silence. |
| WS-5 | Server SHALL enforce a per-connection topic cap (default 40) and a message budget; excess subscriptions are rejected with a clear error, not silently dropped. |
| WS-6 | Backpressure: if a client's send buffer exceeds 1 MB, drop the oldest non-critical topics (`symbol:*:book` first, `signals` last) and notify the client, rather than growing the buffer unbounded. |
| WS-7 | Fan-out SHALL go through Redis pub/sub so any API replica can serve any client, allowing stateless horizontal scaling behind a sticky-session-free load balancer. |
| WS-8 | Compression: `permessage-deflate` enabled; consider msgpack for the `scanner` and `book` topics if bandwidth becomes a constraint. |

---

## 22. Frontend / dashboard requirements

### 22.1 Stack

| Concern | Choice |
|---|---|
| Framework | Next.js 15, App Router, TypeScript strict |
| Rendering | Server Components for shells and static context; Client Components for anything streaming |
| Styling | Tailwind CSS + shadcn/ui primitives, CSS variables for theming |
| Server state | TanStack Query (REST) |
| Realtime state | Custom WS client → Zustand store, with Zod validation at the boundary |
| Charts (price) | `lightweight-charts` (TradingView) — canvas, handles streaming updates without re-render storms |
| Charts (analytics) | Recharts or visx for static/aggregate charts |
| Heatmap | Custom canvas renderer (a 400×N matrix is not a DOM job) |
| Tables | TanStack Table + `react-virtuoso` virtualisation |
| Notifications | `sonner` toasts + Web Push |
| Testing | Vitest + Testing Library; Playwright E2E against a recorded WS fixture |

### 22.2 Screens

**`/` — Command centre**
- Market regime banner (regime, BTC context, breadth, aggregate funding/OI) — the first thing read, because every other number on the page is conditioned on it.
- Live signal feed: newest first, tier-coloured *and* tier-labelled, with score, calibrated probability, symbol, age, and the single strongest reason.
- Top-10 ranked candidates with sparklines.
- Open positions strip with live PnL and distance-to-stop/TP.
- Risk gauge: open risk used, daily loss consumed, circuit-breaker state.
- Connection & data-freshness indicator, always visible.

**`/scanner` — Full universe**
- Virtualised table, all ~500 symbols, live-updating: symbol, composite, probability, tier, RVOL, OI Δ, funding, CVD slope, spread, 1h/4h/24h return, veto reason, data quality.
- Column sorting, multi-filter, saved filter presets, watchlists.
- Row expands to a mini feature panel without navigating away.
- Density toggle (comfortable / compact) — a scanner is read at a glance for hours.

**`/signal/[id]` — Signal detail** (the most important screen)
- Price chart (5m default, TF switcher) with: entry zone, stop, TP levels, AVWAP from ignition, EMA overlay, Bollinger bands, volume + CVD subpanel, signal marker at `t₀`.
- **Score breakdown**: horizontal bars per factor showing score × weight = contribution, expandable to individual feature contributions with raw value, z-score and response-curve position. This is what makes the system trustable — the trader must be able to see the reasoning, not just the verdict.
- SHAP waterfall for the ML component (when active), side by side with the rule breakdown.
- Derivatives panel: OI overlay on price, funding history with z-bands, long/short ratios, smart-vs-dumb spread.
- Order book depth chart + vacuum visualisation (highlight the thin bands above price).
- Liquidation heatmap with the method label and an "estimated" badge where applicable.
- Trade plan card: entry, stop, targets, size, leverage, liquidation price, **net expected R after costs**, with a "Simulate" and (when enabled) "Execute" action.
- Warnings panel: degraded factors, data quality, spoof/promo flags — shown prominently, not hidden in a tooltip.
- Event timeline of state transitions.

**`/positions`** — open/closed table, per-position chart with fills marked, PnL net of fees and funding, R-multiple, close reason, link back to the originating signal.

**`/analytics`** — performance metrics with slicing (tier, factor, regime, hour-of-day, symbol cluster), equity curve, R-distribution histogram, MAE/MFE scatter, calibration reliability plot (predicted vs realised probability — the single best check that the probabilities mean anything), factor attribution over time, veto-cost report.

**`/backtest`** — profile selector, date range, parameter overrides, run queue, results comparison against the live profile.

**`/settings`** — strategy profile editor (weights with live sum validation, thresholds, response-curve previews), risk parameters, alert channels and quiet hours, API key management, universe filters. Every change writes a new profile version and an audit entry.

### 22.3 Interaction & UX requirements

| ID | Requirement |
|---|---|
| UI-1 | New `HIGH` signals SHALL announce with a toast + optional sound, and SHALL NOT steal focus or reorder the row the user is currently interacting with. |
| UI-2 | Streaming numbers SHALL flash-highlight on change (150 ms) and SHALL NOT cause layout shift — use tabular numerals and fixed-width containers. |
| UI-3 | Any value older than its expected cadence SHALL render in a muted "stale" state with the age in seconds. Silently rendering stale data as current is the most dangerous failure this UI can have. |
| UI-4 | Colour SHALL never be the only signal: pair red/green with ▲▼ and explicit labels; tiers carry text labels, not just hue. |
| UI-5 | Keyboard shortcuts: `/` search, `j`/`k` navigate feed, `Enter` open detail, `w` add to watchlist, `Esc` close, `?` shortcut help. |
| UI-6 | The full trade plan SHALL be copyable in one action as text for manual order entry. |
| UI-7 | Mobile: read-only monitoring view (feed, positions, alerts) is required; full scanner and execution are desktop-only. |
| UI-8 | Empty states SHALL explain what will appear and why nothing is there yet ("No signals — 3 candidates are being tracked below the alert threshold"), not just show a placeholder. |
| UI-9 | Error states SHALL name what broke and what to do ("Market data disconnected 12s ago — reconnecting. Prices shown are stale."), in the interface's own voice. |
| UI-10 | A persistent, non-dismissible risk disclosure SHALL appear on any screen with an execution action. |

### 22.4 Frontend performance

| ID | Requirement |
|---|---|
| FE-1 | WS parsing + Zod validation SHALL run in a Web Worker; the main thread receives typed, ready objects. |
| FE-2 | Store updates SHALL be batched to animation frames (`requestAnimationFrame`), never applied per message. |
| FE-3 | Scanner rows SHALL be virtualised and memoised with fine-grained selectors so a single symbol's update re-renders one row, not the table. |
| FE-4 | Price charts SHALL use the canvas library's incremental `update()` API, never full data replacement. |
| FE-5 | Route-level code splitting; heavy panels (heatmap, SHAP, backtest results) lazy-loaded. |
| FE-6 | Targets: LCP < 1.5 s, INP < 200 ms, CLS < 0.1, sustained 60 fps while streaming 500 symbols. |
| FE-7 | Subscribe only to what is visible: the detail page's book/heatmap topics unsubscribe on navigate-away. |

---

## 23. Performance & scalability

### 23.1 Known bottlenecks and mitigations

| Bottleneck | Mitigation |
|---|---|
| **Top-of-minute burst** — 500 symbols close a 1m bar simultaneously | Shard by symbol across M feature workers; stagger non-critical recomputation; pre-allocate buffers; batch ML inference into one call per shard rather than 500 |
| **Order book maintenance** — 500 symbols × 10 diffs/s | Keep books in compact arrays (not dicts of Decimal); use integer ticks internally; consider a Rust/Cython extension if profiling demands it |
| **REST weight exhaustion** | Central token-bucket governor, priority classes, adaptive cadence (poll hot symbols more often), prefer WS-derived data wherever it exists |
| **Python GIL** | Process-per-shard, not thread-per-shard. Never run indicator math on the event loop thread. |
| **JSON parsing** | `orjson`; msgpack/protobuf on the internal bus |
| **Database write amplification** | Batch inserts (COPY), 1–2 s micro-batches, Timescale compression, move tape to ClickHouse |
| **WS fan-out to browsers** | Server-side coalescing, delta encoding, per-topic tick rates, Redis pub/sub fan-out |
| **ML inference latency** | Batch per bar-close tick; keep LightGBM (µs per row) rather than a neural net; ONNX Runtime if needed |

### 23.2 Scaling path

| Stage | Symbols | Topology |
|---|---|---|
| **Dev** | 20 | Single machine, docker compose, Timescale + Redis, one of each service |
| **v1 prod** | 500 | Single beefy VM or small k8s cluster: 2 ingestor shards, 4 feature workers, 2 scoring, 1 signal-manager, 1 risk, 2 API replicas, managed Postgres/Timescale + Redis |
| **Scale-out** | 500 + multi-venue + full tape | k8s with HPA, Redpanda instead of Redis Streams, ClickHouse for tape, read replicas, separate ML inference service |

Indicative v1 prod sizing: 8–16 vCPU / 32 GB for services, 8 vCPU / 32 GB + 1–2 TB NVMe for TimescaleDB, 4 GB Redis. Cost is dominated by storage growth and any paid data vendors, not compute.

### 23.3 Capacity guardrails

- Alert when any consumer group's lag exceeds 5 s or 10,000 messages.
- Alert when REST weight utilisation exceeds 70% sustained.
- Alert when feature computation for a bar close is not complete within 3 s.
- Auto-shed: if lag exceeds a hard threshold, drop `WATCH`-tier evaluation and book-depth features first, preserving `HIGH`/`MEDIUM` detection. Degrade the periphery, never the core.

---

## 24. Security, secrets & compliance

### 24.1 Credentials

| ID | Requirement |
|---|---|
| SEC-1 | Binance API keys SHALL be stored encrypted at rest (envelope encryption via KMS/Vault, or Fernet with a key held outside the DB) and never returned by any API. |
| SEC-2 | Keys SHALL be **IP-whitelisted** on Binance and scoped to the minimum permissions: read-only for the detection path; futures-trading enabled **only** on a separate key used solely by the execution service. Withdrawal permission SHALL never be enabled. |
| SEC-3 | Prefer Ed25519 key authentication where supported over HMAC. |
| SEC-4 | Secrets SHALL never reach the browser, appear in logs, or be committed. Enforce with pre-commit secret scanning and log redaction middleware. |
| SEC-5 | Key rotation procedure documented and exercised quarterly. |

### 24.2 Application security

| ID | Requirement |
|---|---|
| SEC-6 | JWT with short-lived access tokens and rotating refresh tokens; refresh-token reuse detection revokes the family. |
| SEC-7 | Argon2id password hashing; TOTP 2FA mandatory for any account with live trading enabled. |
| SEC-8 | Rate limiting per user and per IP on all endpoints; strict limits on auth and execution endpoints. |
| SEC-9 | Strict CORS allowlist; CSP without `unsafe-inline`; HSTS; secure, `SameSite=Strict`, HttpOnly cookies. |
| SEC-10 | All input validated by Pydantic; parameterised SQL only; no dynamic query construction from user input. |
| SEC-11 | Dependency scanning (`pip-audit`, `npm audit`, Dependabot) in CI; container image scanning (Trivy). |
| SEC-12 | Full audit log for every configuration change, execution action, and kill-switch use: actor, before, after, IP, timestamp. Append-only. |

### 24.3 Live-trading safety controls

| ID | Requirement |
|---|---|
| SEC-13 | Live trading is disabled by default and requires: 2FA re-authentication, an explicit typed confirmation, and a per-session expiry (default 8 h). |
| SEC-14 | A hard maximum notional per order and per day SHALL be enforced server-side, independent of the strategy profile. |
| SEC-15 | The kill switch SHALL be reachable in one click from every screen and SHALL work even if the scoring pipeline is down. |
| SEC-16 | Testnet SHALL be the default target in all non-production environments, with the environment name displayed prominently in the UI at all times. Nobody should ever be uncertain whether they are looking at real money. |
| SEC-17 | Deploys SHALL NOT restart the execution service while positions are open without an explicit drain step that reconciles state first. |

### 24.4 Compliance & legal

| ID | Requirement |
|---|---|
| COMP-1 | The UI SHALL carry a persistent disclaimer that the system is informational, is not investment advice, and that leveraged futures carry a risk of total loss. |
| COMP-2 | The system SHALL operate solely on publicly available exchange and market data. It SHALL NOT implement any feature that coordinates, broadcasts, or promotes trading activity with the effect of influencing price — that is market manipulation, and the design review SHALL reject such requests. |
| COMP-3 | The operator SHALL verify jurisdictional eligibility before enabling live trading. Access to crypto derivatives is restricted or prohibited in a number of jurisdictions, and the position of individual regulators changes — Malaysia's Securities Commission, for instance, has previously listed Binance on its Investor Alert List and ordered it to cease operations for local users. Confirm the current status with the relevant regulator and with Binance's own terms of service before deploying, rather than relying on this document. |
| COMP-4 | Tax reporting export (CSV of all fills, fees, funding, realised PnL with timestamps) SHALL be available. Derivatives gains may be treated as trading income depending on jurisdiction and activity level — consult a qualified tax adviser; the system produces records, not tax positions. |
| COMP-5 | If the system is ever offered to third parties, the operator SHALL take separate legal advice: providing trade signals or managing others' capital can constitute a regulated activity. |
| COMP-6 | Personal data (accounts, annotations, alert destinations) SHALL be handled under a documented retention and deletion policy. |

---

## 25. Observability & operations

### 25.1 Metrics (Prometheus)

| Group | Key metrics |
|---|---|
| Ingestion | `ws_connected{stream}`, `ws_reconnects_total`, `ws_message_lag_seconds` (exchange ts → receipt), `book_resyncs_total`, `book_divergence_total`, `rest_weight_used`, `klines_gap_total` |
| Pipeline | `bus_consumer_lag`, `feature_compute_duration_seconds` (histogram, by shard), `bar_close_completion_seconds`, `scoring_duration_seconds`, `ml_inference_duration_seconds` |
| Signals | `signals_emitted_total{tier}`, `vetoes_total{reason}`, `signal_state_transitions_total{from,to}`, `calibration_error` |
| Trading | `positions_open`, `open_risk_pct`, `daily_pnl_pct`, `circuit_breaker_state`, `order_reject_total{reason}`, `exchange_state_divergence_total` |
| Delivery | `ws_clients_connected`, `ws_send_buffer_bytes`, `alerts_sent_total{channel}`, `api_request_duration_seconds` |
| Data quality | `data_quality_score{symbol}`, `stale_factor_total{factor}`, `clock_skew_ms` |

### 25.2 Logging & tracing

- Structured JSON logs (`structlog`), correlation ID propagated from exchange event → signal → order.
- OpenTelemetry traces across ingestor → feature → scoring → signal → API.
- Sentry for exceptions on both frontend and backend.
- **Decision logs:** for every emitted and every vetoed signal, persist the complete input feature vector and the decision path. When a trade goes wrong at 3 a.m., the ability to reconstruct exactly what the system saw is worth more than any dashboard.

### 25.3 Alerting (operational, distinct from trading alerts)

| Severity | Condition |
|---|---|
| **Critical (page)** | Ingestion down > 60 s · risk-engine down · execution/exchange state divergence · circuit breaker tripped · DB unavailable |
| **Warning** | Consumer lag > 5 s · REST weight > 70% · data quality < 0.9 on > 10% of universe · model drift PSI > 0.25 · third-party feed stale > 30 min |
| **Info** | Deploys, profile changes, model promotions, symbol universe changes |

### 25.4 Runbooks (required deliverables)

WS storm / mass disconnect · order book desync · Binance API outage or maintenance · exchange rate-limit ban (HTTP 418/429) · database full or slow · model rollback · circuit breaker recovery · emergency flatten-all · key compromise.

---

## 26. Folder structure

```
pump-radar/
├─ apps/
│  ├─ web/                              # Next.js 15 dashboard
│  │  ├─ src/
│  │  │  ├─ app/
│  │  │  │  ├─ (dashboard)/
│  │  │  │  │  ├─ page.tsx              # command centre
│  │  │  │  │  ├─ scanner/page.tsx
│  │  │  │  │  ├─ signal/[id]/page.tsx
│  │  │  │  │  ├─ positions/page.tsx
│  │  │  │  │  ├─ analytics/page.tsx
│  │  │  │  │  ├─ backtest/page.tsx
│  │  │  │  │  └─ settings/page.tsx
│  │  │  │  ├─ api/                     # BFF routes (auth proxy only)
│  │  │  │  └─ layout.tsx
│  │  │  ├─ components/
│  │  │  │  ├─ ui/                      # shadcn primitives
│  │  │  │  ├─ signals/                 # SignalCard, SignalFeed, ScoreBreakdown, ReasonList
│  │  │  │  ├─ charts/                  # PriceChart, DepthChart, LiquidationHeatmap, OIOverlay
│  │  │  │  ├─ scanner/                 # ScannerTable, FilterBar, ColumnConfig
│  │  │  │  ├─ trading/                 # TradePlanCard, PositionRow, RiskGauge, KillSwitch
│  │  │  │  └─ system/                  # ConnectionStatus, DataFreshness, RegimeBanner
│  │  │  ├─ lib/
│  │  │  │  ├─ ws/                      # client, worker, reconnect, seq/resume
│  │  │  │  ├─ api/                     # generated OpenAPI client + hooks
│  │  │  │  ├─ format/                  # price/qty/pct/duration formatting
│  │  │  │  └─ schemas/                 # Zod schemas for WS payloads
│  │  │  ├─ stores/                     # Zustand: signals, scanner, positions, system
│  │  │  ├─ workers/                    # ws-parser.worker.ts
│  │  │  └─ types/                      # generated from OpenAPI
│  │  ├─ tests/                         # vitest + playwright
│  │  └─ package.json
│  │
│  └─ api/                              # FastAPI gateway
│     ├─ src/api/
│     │  ├─ main.py
│     │  ├─ deps.py
│     │  ├─ routers/                    # signals, scanner, symbols, market, positions,
│     │  │                              # risk, profiles, analytics, backtests, alerts, system
│     │  ├─ ws/                         # connection manager, topics, fanout, backpressure
│     │  ├─ auth/                       # jwt, 2fa, tickets, rbac
│     │  └─ schemas/                    # pydantic response models
│     └─ tests/
│
├─ services/
│  ├─ ingestor/
│  │  └─ src/ingestor/
│  │     ├─ ws_pool.py                  # sharding, rotation, ping/pong, backoff
│  │     ├─ orderbook.py                # snapshot+diff, pu validation, invariants
│  │     ├─ rest_poller.py
│  │     ├─ weight_governor.py          # token bucket, priority classes
│  │     ├─ normalizer.py
│  │     └─ persistence.py              # batched writers
│  ├─ feature_engine/
│  │  └─ src/feature_engine/
│  │     ├─ indicators/                 # trend.py volatility.py volume.py flow.py book.py
│  │     ├─ rolling/                    # incremental state: ema.py welford.py ring.py quantile.py
│  │     ├─ timeframes.py               # 1m -> 5m/15m/1h aggregation + reconciliation
│  │     ├─ normalization.py            # z-scores, percentiles, cold-start fallbacks
│  │     ├─ divergence.py
│  │     └─ vector.py                   # versioned FeatureVector assembly
│  ├─ scoring/
│  │  └─ src/scoring/
│  │     ├─ factors/                    # one module per factor group F1..F8
│  │     ├─ curves.py                   # linear/logistic/inverted_u/step/decay
│  │     ├─ veto.py
│  │     ├─ mtf.py
│  │     ├─ regime.py
│  │     ├─ calibration.py
│  │     ├─ ml_infer.py
│  │     └─ composite.py
│  ├─ signal_manager/                   # state machine, hysteresis, cooldown, dedupe
│  ├─ risk/                             # sizing, portfolio limits, circuit breakers, kill switch
│  ├─ execution/                        # order builder, exchange client, user-data stream, reconciler
│  ├─ workers/
│  │  ├─ sentiment/                     # collectors, entity resolution, model, aggregator
│  │  ├─ onchain/                       # whale, netflow, unlocks
│  │  ├─ liquidation/                   # heatmap estimator + vendor adapter
│  │  ├─ labeller/                      # triple-barrier outcome writer (t0 + 8h)
│  │  └─ housekeeping/                  # retention, archival, clustering, universe refresh
│  └─ notifier/                         # telegram, discord, webpush, coalescing
│
├─ packages/                            # shared python libs
│  ├─ core/                             # domain models, enums, constants, exceptions
│  ├─ bus/                              # redis streams / kafka abstraction
│  ├─ storage/                          # sqlalchemy models, repos, migrations helpers
│  ├─ binance/                          # typed REST+WS client, filters, leverage brackets
│  └─ config/                           # settings, profile loading, feature flags
│
├─ ml/
│  ├─ notebooks/
│  ├─ datasets/                         # builders: features + triple-barrier labels
│  ├─ training/                         # train.py, purged_cv.py, calibrate.py, tune.py
│  ├─ evaluation/                       # metrics, slicing, drift, SHAP
│  └─ registry/                         # mlflow config, promotion scripts
│
├─ backtest/
│  ├─ engine/                           # event replay, fill model, cost model, portfolio
│  ├─ scenarios/
│  └─ reports/
│
├─ migrations/                          # alembic
├─ infra/
│  ├─ docker/                           # per-service Dockerfiles
│  ├─ compose/                          # docker-compose.{dev,test}.yml
│  ├─ k8s/                              # manifests / helm chart
│  ├─ terraform/
│  └─ grafana/                          # dashboards as code
├─ scripts/                             # backfill, replay, seed, golden-replay
├─ tests/
│  ├─ unit/
│  ├─ integration/
│  ├─ golden/                           # recorded fixtures + expected signals
│  └─ load/                             # locust / k6
├─ docs/
│  ├─ REQUIREMENTS.md                   # this document
│  ├─ ARCHITECTURE.md
│  ├─ RUNBOOKS/
│  ├─ STRATEGY_PROFILES.md
│  └─ ADR/                              # architecture decision records
├─ .github/workflows/
├─ Makefile
├─ pyproject.toml                       # uv / poetry workspace
└─ README.md
```

---

## 27. Implementation roadmap

Estimates assume 2 backend engineers, 1 frontend engineer, 1 quant/data scientist (part-time), with DevOps shared.

| Phase | Duration | Deliverables | Exit criteria |
|---|---|---|---|
| **0 — Foundations** | 2 wk | Monorepo, CI, docker compose, Timescale + Redis, typed Binance client, config/profile loading, observability skeleton | `docker compose up` gives a running skeleton with metrics and a green CI |
| **1 — Ingestion** | 2–3 wk | WS pool with sharding + rotation, order book reconstruction with `pu` validation, REST pollers + weight governor, batched persistence, backfill, data-quality scoring | 500 symbols ingested for 72 h with zero unexplained gaps; book matches `bookTicker` continuously |
| **2 — Feature engine** | 3 wk | All §6–§9 indicators, incremental state, MTF aggregation, normalisation, feature vectors persisted, golden vector tests vs TA-Lib | All 500 symbols' features complete within 3 s of bar close; indicator parity to 1e-9 |
| **3 — Rule scoring & signals** | 2–3 wk | Factor sub-scores, response curves, veto gates, MTF multiplier, regime, composite, hysteresis, lifecycle state machine, signal persistence, labelling worker | Signals emitting live; every signal fully explainable; outcomes labelled at t₀+8h |
| **4 — API & dashboard MVP** | 3 wk | FastAPI REST + client WS, auth, Next.js command centre + scanner + signal detail, price chart, score breakdown | A trader can watch the feed, open a signal, and understand it in under 10 s |
| **5 — Derivatives depth, heatmap, sentiment** | 3 wk | Liquidation heatmap (estimator + vendor adapter), full OI/funding/LS panels, sentiment and on-chain workers with degradation handling | Heatmap streams and feeds F6; degraded-factor handling verified by chaos-testing feed outages |
| **6 — Backtester & calibration** | 3–4 wk | Event replay sharing live code, fill/cost/funding models, metric suite, isotonic calibration, golden-replay CI test, analytics screen | Golden replay green; calibration reliability plot within tolerance |
| **7 — Risk engine & paper trading** | 2 wk | Sizing, portfolio constraints, circuit breakers, kill switch, paper execution with realistic fills, positions screen | 30-day paper run begins; risk limits provably enforced under test |
| **8 — ML layer** | 3–4 wk | Dataset builder, LightGBM training, purged/embargoed walk-forward, SHAP, MLflow registry, shadow inference, drift monitoring | Out-of-sample PR-AUC beats the rule baseline with CI separation; runs in shadow |
| **9 — Live execution (gated)** | 2 wk | Order builder, exchange client, user-data reconciliation, 2FA-gated live toggle, audit log, runbooks | §17.3 gates all passed and signed off; testnet end-to-end verified |
| **10 — Hardening & scale** | ongoing | k8s, HPA, load tests, chaos drills, cost tuning, multi-venue OI | NFR targets met under load test at 750-symbol capacity |

**Critical path:** Phases 1 → 2 → 3 → 6. Do not build the ML layer before the backtester exists; a model you cannot honestly validate is worse than no model, because it is persuasive. Phase 4 can run in parallel with 3 against mocked signal payloads.

**Suggested MVP cut (≈10 weeks):** Phases 0–4 plus the labelling worker. That produces a working, explainable, rule-based detector with a live dashboard and honest outcome tracking — enough to learn whether the core hypothesis has any merit before investing in ML and execution.

---

## 28. Risks, limitations & open questions

### 28.1 What this system can and cannot do

**Can:** systematically monitor 500 symbols at a granularity no human can; detect statistically unusual configurations of volume, flow, positioning and volatility within seconds; enforce consistent risk; keep an honest, complete record of every prediction and outcome.

**Cannot:** know the future. Most sharp altcoin moves are driven by information the system cannot see — an unannounced listing, a coordinated buy, a whale's private decision. A substantial fraction of detectable "pumps" will remain undetectable in advance from market data alone. The realistic goal is a modest, positive, cost-adjusted expectancy, not high accuracy.

### 28.2 Principal risks

| Risk | Impact | Mitigation |
|---|---|---|
| **Backtest overfitting** | System looks profitable, loses money live | Purged/embargoed CV, promotion gates, paper-trading requirement, limited parameter count |
| **Regime dependence** | Edge exists only in bull conditions | Regime slicing mandatory in evaluation; regime multiplier; refuse single-regime promotion |
| **Adverse selection** | The signals that are easiest to detect are the ones already being front-run | Measure `is_early`; if it collapses, the edge is gone — treat as a kill criterion, not a tuning problem |
| **Exhaust liquidity on small caps** | Slippage destroys modelled edge | Book-capacity check in sizing; liquidity veto; measure realised vs modelled slippage continuously |
| **Manipulated markets** | Detecting a manipulation is not the same as profiting from one; the operator can be the exit liquidity | Wash/spoof/promo filters; `PROMO_SUSPECT` demotion; hard `LATE` gate |
| **Exchange risk** | API changes, outages, rate-limit bans, delistings | Version-pinned client, contract tests against testnet, graceful degradation, runbooks |
| **Funding rate erosion** | Long-held positions bleed | Funding in the cost model and in exit triggers; max accrual limit |
| **Correlation blow-up** | Five "independent" positions are one bet on BTC | Cluster limits; regime halt; aggregate risk cap |
| **Operational error** | A bad deploy while positions are open | Drain step, reconciliation, kill switch, testnet default |
| **Overconfidence in the UI** | A confident-looking score invites oversized bets | Show calibrated probability, net-of-cost expectancy, and warnings prominently; never present a score as a certainty |

### 28.3 Open questions for the team

1. **Short side.** The same machinery detects dumps. Is the plan to add it in v2, and does that change the data model now (side as a first-class field rather than an implicit long)? Recommendation: make `side` explicit from day one even though v1 is long-only.
2. **Vendor spend.** Coinglass/Nansen/Twitter API costs are non-trivial and recurring. Which are funded, and what does the system do when they lapse mid-month?
3. **Capital and symbol tier.** The liquidity veto threshold should be derived from the actual account size. What is it? A $5k account and a $500k account want very different universes.
4. **Latency siting.** Is co-location near Binance endpoints in scope, or is a general cloud region acceptable? At seconds-scale it probably is, but it should be a decision, not an accident.
5. **Multi-user.** Is this single-operator or a product? That changes auth, data isolation, per-user risk state, and — significantly — the regulatory picture (COMP-5).
6. **8-hour horizon.** Is 8 h the right label horizon, or is it a starting assumption? Recommendation: label at 2 h, 4 h, 8 h and 24 h simultaneously from day one; the cost is negligible and the comparison is highly informative.
7. **Kill criteria.** What result would cause the team to stop? Define it now, in writing, before anyone is emotionally invested in the system. Suggested: no positive out-of-sample expectancy after 90 days of paper trading across two regimes.

---

## 29. Appendices

### 29.1 Appendix A — Feature dictionary

Maintained as `docs/FEATURES.md`, generated from code. Each entry: name, module, timeframe(s), formula, unit, normalisation method, response curve, factor group, weight, availability conditions, introduced-in feature version. **The feature dictionary is a required deliverable, not documentation debt** — it is what makes a signal auditable a year later.

### 29.2 Appendix B — Default strategy profile (`profile-default-v1.json`, abridged)

```jsonc
{
  "name": "default", "version": 1,
  "universe": { "min_quote_volume_24h_usd": 10000000, "min_depth_25bps_usd": 30000,
                "max_spread_bps": 8, "min_listing_age_days": 14, "quote_assets": ["USDT"] },
  "weights": { "volume_flow": 0.22, "derivatives": 0.20, "momentum": 0.18,
               "orderbook": 0.12, "volatility": 0.10, "liquidation": 0.08,
               "sentiment": 0.06, "onchain": 0.04 },
  "thresholds": { "watch": 58, "medium": 68, "high": 78,
                  "prob_medium": 0.42, "prob_high": 0.55 },
  "hysteresis": { "consecutive_confirmations": 2, "cooldown_minutes": 45,
                  "reemit_score_delta": 10 },
  "mtf": { "weights": {"1h":0.30,"15m":0.30,"5m":0.28,"1m":0.12},
           "multiplier_range": [0.75, 1.20] },
  "vetoes": { "max_return_4h": 0.25, "max_rsi_15m": 82, "max_funding_z": 2.5,
              "max_oi_percentile": 0.95, "min_data_quality": 0.75,
              "unlock_pct_threshold": 0.02 },
  "risk": { "risk_pct_per_trade": 0.0075, "max_concurrent": 5,
            "max_aggregate_risk_pct": 0.03, "max_per_cluster": 2,
            "max_leverage": 10, "liq_buffer_multiple": 3.0,
            "daily_loss_limit_pct": 0.03, "weekly_loss_limit_pct": 0.07,
            "consecutive_loss_halt": 4 },
  "trade": { "entry_modes": ["breakout_confirm","pullback","scaled"],
             "atr_stop_multiple": 1.5, "max_stop_pct": 0.035,
             "targets_r": [1.0, 2.0, 3.5], "target_close_pct": [40, 30, 20],
             "trail": {"type":"chandelier","atr_multiple":3.0,"timeframe":"5m"},
             "time_stop_minutes": 90, "max_hold_minutes": 480,
             "max_slippage_bps": 15, "max_book_consumption": 0.15 },
  "ml": { "enabled": false, "alpha": 0.5, "disagreement_cap": 0.35 },
  "label": { "horizon_hours": 8, "theta_up_min": 0.05, "theta_up_atr_mult": 3.0,
             "theta_down_min": 0.02, "theta_down_atr_mult": 1.2 }
}
```

### 29.3 Appendix C — Environment variables

```
# app
ENV=dev|staging|prod
BINANCE_ENV=testnet|mainnet          # displayed in the UI at all times
LOG_LEVEL=INFO

# exchange
BINANCE_REST_BASE=https://fapi.binance.com
BINANCE_WS_BASE=wss://fstream.binance.com
BINANCE_READ_API_KEY / BINANCE_READ_API_SECRET
BINANCE_TRADE_API_KEY / BINANCE_TRADE_API_SECRET     # separate key, IP-whitelisted
BINANCE_MAX_STREAMS_PER_CONN=150
BINANCE_WEIGHT_BUDGET_PER_MIN=2400
BINANCE_WEIGHT_SHED_THRESHOLD=0.70

# storage
DATABASE_URL / CLICKHOUSE_URL / REDIS_URL / S3_ENDPOINT + credentials

# ml
MLFLOW_TRACKING_URI / MODEL_VERSION / ML_ENABLED=false

# vendors (all optional)
COINGLASS_API_KEY / NANSEN_API_KEY / ARKHAM_API_KEY
CRYPTOPANIC_API_KEY / TWITTER_BEARER_TOKEN / TELEGRAM_BOT_TOKEN
DISCORD_WEBHOOK_URL

# safety
LIVE_TRADING_ENABLED=false
MAX_ORDER_NOTIONAL_USD=...
MAX_DAILY_NOTIONAL_USD=...
KILL_SWITCH_ENABLED=true
```

### 29.4 Appendix D — Glossary

| Term | Meaning |
|---|---|
| **AVWAP** | Anchored VWAP — VWAP computed from a chosen anchor bar rather than a fixed session |
| **Basis** | Difference between perpetual mark price and spot index price |
| **CVD** | Cumulative Volume Delta — running sum of aggressive buy minus aggressive sell volume |
| **Funding rate** | Periodic payment between longs and shorts that tethers perp price to spot |
| **MAE / MFE** | Maximum Adverse / Favourable Excursion during a trade |
| **MMR** | Maintenance Margin Rate — determines liquidation price |
| **OI** | Open Interest — total outstanding contracts |
| **PSI** | Population Stability Index — distribution drift measure |
| **R** | One unit of risk (entry-to-stop distance) |
| **RVOL** | Relative volume versus a baseline |
| **Triple barrier** | Labelling method with upper, lower, and time barriers |
| **TTM Squeeze** | Bollinger Bands contained inside Keltner Channels — volatility compression |
| **Vacuum** | Depleted resting liquidity on one side of the book |

### 29.5 Appendix E — References

- López de Prado, M. *Advances in Financial Machine Learning* (2018) — triple-barrier labelling, purged cross-validation, sample weighting.
- Binance USDⓈ-M Futures API documentation — endpoints, stream formats, rate limits, order book maintenance, leverage brackets.
- Harris, L. *Trading and Exchanges* — market microstructure, order book dynamics.
- Bandy, H. *Quantitative Technical Analysis* — walk-forward validation, position sizing.

---

## Document sign-off

| Role | Name | Date | Notes |
|---|---|---|---|
| Product owner | | | |
| Backend lead | | | |
| Frontend lead | | | |
| Quant / data science | | | |
| Security review | | | |

**Change log**

| Version | Date | Author | Change |
|---|---|---|---|
| 1.0 | 2026-08-03 | — | Initial specification |
