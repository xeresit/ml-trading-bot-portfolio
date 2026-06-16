# Seed Dominator — System Architecture

> **Portfolio documentation.** This document describes the internal architecture, module interfaces, and data flow of the Seed Dominator trading system. No trading logic, signal definitions, model weights, or API credentials are disclosed.

---

## Table of Contents

1. [Design Philosophy](#1-design-philosophy)
2. [Async Event Loop Model](#2-async-event-loop-model)
3. [Module Interface Map](#3-module-interface-map)
4. [Data Engine — Deep Dive](#4-data-engine--deep-dive)
5. [Analysis Engine — Deep Dive](#5-analysis-engine--deep-dive)
6. [Risk Manager — Deep Dive](#6-risk-manager--deep-dive)
7. [Execution Engine — Deep Dive](#7-execution-engine--deep-dive)
8. [Telegram Controller — Deep Dive](#8-telegram-controller--deep-dive)
9. [Memory Logger](#9-memory-logger)
10. [State Machine](#10-state-machine)
11. [Error Handling Strategy](#11-error-handling-strategy)
12. [Full Data Flow Diagram](#12-full-data-flow-diagram)
13. [Key Architectural Decisions](#13-key-architectural-decisions)

---

## 1. Design Philosophy

Seed Dominator was built around three hard constraints:

**1. Capital preservation over alpha.** The risk manager is the single most important module. Every other module can be swapped or retuned; the risk manager's constraints are non-negotiable. No trade enters the execution engine without a valid, pre-calculated stop-loss.

**2. Async-first for market data integrity.** Crypto markets move in milliseconds. A synchronous architecture that blocks on HTTP calls would miss price events or act on stale data. The entire system runs in a single `asyncio` event loop. WebSocket streams feed the data cache without blocking signal computation.

**3. Observable at all times.** The system is autonomous but not unsupervised. Every significant event — trade entry, exit, stop hit, error, daily summary — surfaces immediately via Telegram. The operator has full visibility and override capability at any time without SSH-ing into the server.

---

## 2. Async Event Loop Model

The system runs as a single Python process with one `asyncio` event loop. All I/O — WebSocket streams, REST API calls, Telegram messages — is non-blocking. CPU-bound tasks (ML inference) are short enough that they do not require executor offloading at the current trade frequency.

```
asyncio Event Loop
│
├── [Task] WebSocket listener — Binance kline streams
│         Runs continuously, feeds data cache on each candle close
│
├── [Task] Signal scanner — periodic analysis sweep
│         Wakes every N seconds, reads cache, runs ML pipeline
│
├── [Task] Position monitor — open trade watcher
│         Wakes every N seconds, checks fill status and PnL
│
├── [Task] Telegram polling — command listener
│         Long-poll loop, dispatches commands to bot_core
│
└── [Task] Daily summary — scheduled cron-style task
          Fires once at configured time, posts PnL report to Telegram
```

Task coordination uses `asyncio.gather` for parallel startup and individual `asyncio.sleep` yields to prevent CPU starvation between sweeps.

---

## 3. Module Interface Map

```
                      ┌─────────────────────────┐
                      │        BOT CORE          │
                      │   (Central Orchestrator) │
                      └─────────────┬───────────┘
                                    │
        ┌───────────────────────────┼───────────────────────────┐
        │                           │                           │
        ▼                           ▼                           ▼
┌───────────────┐         ┌─────────────────┐        ┌──────────────────┐
│  DATA ENGINE  │──────►  │ ANALYSIS ENGINE │        │ TELEGRAM CTRLR   │
│               │  OHLCV  │                 │        │                  │
│ Binance WS    │  cache  │ Indicator calc  │        │ Inbound commands │
│ REST fallback │         │ Feature eng.    │        │ Outbound alerts  │
│ Kline cache   │         │ ML inference    │        │                  │
└───────────────┘         │ Score fusion    │        └──────────────────┘
                          └────────┬────────┘
                                   │ Signal (BUY / NO_TRADE)
                                   ▼
                          ┌─────────────────┐
                          │  RISK MANAGER   │
                          │                 │
                          │ Position sizing │
                          │ SL/TP calc      │
                          │ Drawdown check  │
                          │ Exposure check  │
                          └────────┬────────┘
                                   │ Approved OrderSpec
                                   ▼
                          ┌─────────────────┐
                          │ EXECUTION ENGINE│
                          │                 │
                          │ Order placement │
                          │ Fill tracking   │
                          │ SL/TP placement │
                          │ Slippage guard  │
                          └────────┬────────┘
                                   │
                                   ▼
                          ┌─────────────────┐
                          │  MEMORY LOGGER  │
                          │                 │
                          │ Trade records   │
                          │ Signal history  │
                          │ Error log       │
                          └─────────────────┘
```

**Module communication is one-directional.** Modules do not hold references to each other — `bot_core` passes data between them. This makes individual modules independently testable.

---

## 4. Data Engine — Deep Dive

### Responsibilities
- Maintain live OHLCV (Open/High/Low/Close/Volume) data for all watched symbols across all 5 timeframes
- Deliver a consistent, always-fresh data snapshot to the analysis engine on demand

### WebSocket Stream Management
```
Binance WebSocket Multiplexed Stream
│
├── btcusdt@kline_1m   ──► cache['BTC/USDT']['1m'] update
├── btcusdt@kline_5m   ──► cache['BTC/USDT']['5m'] update
├── btcusdt@kline_15m  ──► cache['BTC/USDT']['15m'] update
├── btcusdt@kline_1h   ──► cache['BTC/USDT']['1h'] update
├── btcusdt@kline_4h   ──► cache['BTC/USDT']['4h'] update
├── ethusdt@kline_1m   ──► cache['ETH/USDT']['1m'] update
│   ... (all watched symbols × 5 timeframes)
│
└── Reconnection handler:
    On disconnect → exponential backoff → reconnect → re-subscribe
    Missed candles during downtime → REST API backfill
```

### Cache Structure
```python
# Conceptual structure — not actual code
cache = {
    "BTC/USDT": {
        "1m":  DataFrame(columns=["open","high","low","close","volume"], rows=500),
        "5m":  DataFrame(..., rows=200),
        "15m": DataFrame(..., rows=200),
        "1h":  DataFrame(..., rows=200),
        "4h":  DataFrame(..., rows=100),
    },
    "ETH/USDT": { ... },
    # ... all watched symbols
}
```

### Startup Bootstrap
On first launch, the REST API fetches historical klines for the configured lookback period before the WebSocket stream begins. This ensures the ML models have a full feature window from the first signal sweep.

---

## 5. Analysis Engine — Deep Dive

### Pipeline Stages

```
Stage 1: INDICATOR COMPUTATION
──────────────────────────────
For each symbol, for each timeframe:
  Input:  OHLCV DataFrame (from data_engine cache)
  Output: Indicator DataFrame (same index, additional columns)

  Computed: momentum indicators · volatility bands · volume metrics
            trend strength · oscillators · price action features
  Library:  pandas-ta (vectorized, applied to full DataFrame)

Stage 2: FEATURE ENGINEERING
──────────────────────────────
For each symbol:
  Input:  5 × Indicator DataFrames (one per timeframe)
  Output: Single feature vector (latest row of each, concatenated)

  Cross-TF features: alignment scores between timeframes
  Derived features:  ratios, z-scores, rolling percentile ranks
  Output shape:      1D array of N features per symbol

Stage 3: ML ENSEMBLE INFERENCE
──────────────────────────────
Input:  Feature vector (1D array)

Model A — XGBoost:
  Gradient boosted tree ensemble
  Trained on labeled historical trade outcomes
  Output: probability score [0.0 – 1.0]

Model B — LightGBM:
  Fast gradient boosting (leaf-wise tree growth)
  Trained on same labeled dataset
  Output: probability score [0.0 – 1.0]

Model C — Random Forest (scikit-learn):
  Bagged decision tree ensemble
  Orthogonal approach to XGBoost/LightGBM
  Output: probability score [0.0 – 1.0]

Stage 4: SCORE FUSION
──────────────────────────────
Input:  3 × probability scores

Method: weighted average
  w_xgb × score_xgb + w_lgb × score_lgb + w_rf × score_rf
  ──────────────────────────────────────────────────────────
                    w_xgb + w_lgb + w_rf

Weights tuned during backtesting on held-out outcome data.
Output: fused_score [0.0 – 1.0]

Stage 5: SIGNAL DECISION
──────────────────────────────
Input:  fused_score, current_mode

Mode thresholds (illustrative, not actual values):
  Smart mode:    fused_score ≥ T_conservative  → BUY
  Moonshot mode: fused_score ≥ T_aggressive    → BUY
  Bounce mode:   separate bounce_score pipeline → BUY

Output: Signal(action=BUY|NO_TRADE, symbol, score, mode)
```

---

## 6. Risk Manager — Deep Dive

The risk manager is the system's safety layer. It receives a `Signal` and returns either an `ApprovedOrderSpec` or a `RejectionReason`. **It never raises exceptions — all failure cases return structured rejections.**

### Decision Tree

```
RECEIVE Signal(BUY, symbol, score)
          │
          ▼
[1] Daily drawdown check
    current_drawdown > max_daily_drawdown?
          │ YES → REJECT("Daily drawdown limit reached")
          │ NO  ↓
          ▼
[2] Max concurrent positions check
    open_positions >= max_positions?
          │ YES → REJECT("Max concurrent positions open")
          │ NO  ↓
          ▼
[3] Symbol exposure check
    already_in_trade(symbol)?
          │ YES → REJECT("Already in trade for symbol")
          │ NO  ↓
          ▼
[4] Available balance check
    available_balance < min_trade_capital?
          │ YES → REJECT("Insufficient balance")
          │ NO  ↓
          ▼
[5] Stop-loss calculation
    sl_price = compute_stop_loss(symbol, mode)
    sl_distance_pct = |current_price - sl_price| / current_price
          │
          ▼
[6] Position size calculation
    risk_amount = available_balance × per_trade_risk_pct
    qty = risk_amount / (current_price × sl_distance_pct)
    qty = floor_to_lot_size(qty)  # Binance lot size compliance
          │
          ▼
[7] Take-profit calculation
    tp_price = compute_take_profit(symbol, mode, sl_distance_pct)
          │
          ▼
[8] Minimum R:R check
    rr_ratio = (tp_price - current_price) / (current_price - sl_price)
    rr_ratio < min_rr_ratio?
          │ YES → REJECT("Insufficient risk:reward ratio")
          │ NO  ↓
          ▼
APPROVE → OrderSpec(symbol, qty, sl_price, tp_price, mode)
```

---

## 7. Execution Engine — Deep Dive

### Order Placement Flow

```
RECEIVE ApprovedOrderSpec
          │
          ▼
[1] Place MARKET BUY order (entry)
    binance.create_order(symbol, MARKET, BUY, qty)
          │
          ▼
[2] Await fill confirmation (WebSocket order update stream)
    On FILLED event:
      actual_fill_price = order['avgPrice']
      actual_qty = order['executedQty']
          │
          ▼
[3] Slippage guard
    slippage = |actual_fill_price - expected_price| / expected_price
    slippage > max_slippage_pct?
          │ YES → Place immediate MARKET SELL (close at loss)
          │       Log slippage rejection
          │ NO  ↓
          ▼
[4] Place STOP-LOSS order
    binance.create_order(symbol, STOP_MARKET, SELL, actual_qty,
                         stopPrice=sl_price)
          │
          ▼
[5] Place TAKE-PROFIT order
    binance.create_order(symbol, TAKE_PROFIT_MARKET, SELL, actual_qty,
                         stopPrice=tp_price)
          │
          ▼
[6] Register in open_trades registry
    Notify telegram_controller → "Trade Entered" alert
    Write to memory_logger
```

### In-Flight Order Registry

```python
# Conceptual structure
open_trades = {
    "BTC/USDT": {
        "entry_price": float,
        "qty": float,
        "sl_order_id": str,
        "tp_order_id": str,
        "sl_price": float,
        "tp_price": float,
        "mode": str,
        "entry_time": datetime,
        "entry_score": float,
    }
}
```

---

## 8. Telegram Controller — Deep Dive

### Alert Types (Outbound)

| Event | Message Contents |
|---|---|
| Trade Entered | Symbol, side, entry price, SL price, TP price, position size, mode, ML score |
| Take-Profit Hit | Symbol, exit price, profit amount, profit %, hold duration |
| Stop-Loss Hit | Symbol, exit price, loss amount, loss %, hold duration |
| Manual Flatten | Symbol, exit price, PnL, reason: "operator command" |
| Daily Summary | Trades today, wins, losses, win rate, realized PnL, current balance |
| Error | Module name, error type, brief description |

### Command Dispatch

```
Telegram update received
          │
          ▼
[Auth check] chat_id in WHITELIST?
          │ NO  → silently ignore
          │ YES ↓
          ▼
[Parse command]
          │
          ├── /start    → bot_core.start_trading()
          ├── /stop     → bot_core.pause_trading()
          ├── /status   → bot_core.get_status_report()
          ├── /mode X   → bot_core.set_mode(X)
          ├── /balance  → data_engine.get_balance()
          ├── /trades   → execution_engine.get_open_trades()
          ├── /pnl      → memory_logger.get_todays_pnl()
          ├── /history  → memory_logger.get_recent_trades(n=10)
          └── /flatten  → execution_engine.flatten_all_positions()
```

---

## 9. Memory Logger

All trade lifecycle events are persisted to JSON flat files. No database is used — the trade frequency does not warrant database overhead, and flat files are trivially readable and portable.

### Log Files

```
logs/
├── trades/
│   ├── trades_2025-01.json     All trade entries and exits for Jan 2025
│   ├── trades_2025-02.json     ...
│   └── trades_YYYY-MM.json
│
├── signals/
│   └── signals_YYYY-MM.json    All signals generated (BUY and NO_TRADE)
│                               Used for ongoing model evaluation
│
├── errors/
│   └── errors_YYYY-MM.json     All caught exceptions with stack trace
│
└── sessions/
    └── sessions.json           Bot start/stop events with timestamps
```

### Trade Record Schema (Illustrative)

```json
{
  "trade_id": "uuid",
  "symbol": "BTC/USDT",
  "mode": "Smart",
  "entry_time": "ISO8601",
  "exit_time": "ISO8601",
  "entry_price": 0.0,
  "exit_price": 0.0,
  "qty": 0.0,
  "sl_price": 0.0,
  "tp_price": 0.0,
  "exit_reason": "TAKE_PROFIT | STOP_LOSS | MANUAL",
  "pnl_usdt": 0.0,
  "pnl_pct": 0.0,
  "hold_duration_seconds": 0,
  "ml_score_at_entry": 0.0
}
```

---

## 10. State Machine

`bot_core` implements an explicit state machine for the trading lifecycle per symbol:

```
        ┌─────────────────────────────────────────┐
        │                  IDLE                   │
        │     Scanning market, no positions        │
        └──────────────────┬──────────────────────┘
                           │ Signal(BUY) generated
                           ▼
        ┌─────────────────────────────────────────┐
        │            RISK_CHECKING                │
        │     Risk manager evaluating signal      │
        └──────────────┬──────────────────────────┘
                       │                    │
               APPROVED │                   │ REJECTED
                       │                   ▼
                       │          ┌─────────────────┐
                       │          │   IDLE          │
                       │          │ (continue scan) │
                       │          └─────────────────┘
                       ▼
        ┌─────────────────────────────────────────┐
        │              ENTERING                   │
        │     Placing and confirming entry order  │
        └──────────────────┬──────────────────────┘
                           │ Fill confirmed
                           ▼
        ┌─────────────────────────────────────────┐
        │             IN_TRADE                    │
        │   SL and TP orders live on exchange     │
        │   Position monitor active               │
        └───────┬──────────────────┬──────────────┘
                │                  │
           TP triggered       SL triggered
           or /flatten        or /flatten
                │                  │
                ▼                  ▼
        ┌─────────────────────────────────────────┐
        │              EXITING                    │
        │   Awaiting exit fill confirmation       │
        └──────────────────┬──────────────────────┘
                           │ Exit fill confirmed
                           ▼
        ┌─────────────────────────────────────────┐
        │              LOGGING                    │
        │   Write trade record · Send Telegram    │
        └──────────────────┬──────────────────────┘
                           │
                           ▼
                         IDLE
```

---

## 11. Error Handling Strategy

Every module follows the same error handling contract:

- **Network errors** (WebSocket disconnect, REST timeout): caught at module boundary, logged, trigger reconnect with exponential backoff. Bot continues operating.
- **Exchange errors** (invalid order, insufficient balance, lot size violation): caught, logged, rejected order surfaced to `bot_core` as `ExecutionFailure`. Telegram alert sent. Bot continues operating.
- **Unexpected exceptions**: caught at `bot_core` event loop level, full traceback logged, Telegram error alert sent. Bot pauses for configured cooldown period, then resumes.
- **Fatal errors** (config missing, API key invalid): raised to top level, systemd captures exit code, restarts after delay.

**No exception is silently swallowed.** Every caught exception is logged with full context.

---

## 12. Full Data Flow Diagram

```
BINANCE EXCHANGE
      │
      │ WebSocket streams (kline updates)
      ▼
┌─────────────────────────────────────────────────────────────────────┐
│ DATA ENGINE                                                         │
│                                                                     │
│  WS Handler ──► candle close event ──► update OHLCV cache          │
│                                              │                      │
│                                    cache[symbol][timeframe]         │
└──────────────────────────────────────────────┬──────────────────────┘
                                               │ read cache
                                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│ ANALYSIS ENGINE                                                     │
│                                                                     │
│  [1m cache]  → indicators → feature_slice_1m                       │
│  [5m cache]  → indicators → feature_slice_5m                       │
│  [15m cache] → indicators → feature_slice_15m  ─► feature_vector   │
│  [1h cache]  → indicators → feature_slice_1h       │               │
│  [4h cache]  → indicators → feature_slice_4h        │               │
│                                                     ▼               │
│                                    XGBoost.predict(feature_vector)  │
│                                    LightGBM.predict(feature_vector) │
│                                    RF.predict(feature_vector)       │
│                                              │                      │
│                                    weighted_fusion(scores)          │
│                                              │                      │
│                                    fused_score ≥ threshold?         │
│                                              │                      │
└──────────────────────────────────────────────┼──────────────────────┘
                                               │ Signal(BUY)
                                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│ RISK MANAGER                                                        │
│                                                                     │
│  drawdown_ok? → positions_ok? → balance_ok?                        │
│  → compute_sl() → compute_qty() → compute_tp() → check_rr()       │
│                                                                     │
└──────────────────────────────────────────────┬──────────────────────┘
                                               │ ApprovedOrderSpec
                                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│ EXECUTION ENGINE                                                    │
│                                                                     │
│  place_entry() → await_fill() → slippage_check()                   │
│  → place_sl_order() → place_tp_order()                             │
│  → register_in_open_trades()                                       │
│                                                                     │
└──────────────────┬──────────────────────────────────────────────────┘
                   │                                │
                   │ trade event                    │ trade event
                   ▼                                ▼
┌──────────────────────────┐         ┌──────────────────────────────┐
│  MEMORY LOGGER           │         │  TELEGRAM CONTROLLER         │
│                          │         │                              │
│  Write trade record      │         │  Send entry/exit alert       │
│  Update signal log       │         │  Send daily summary          │
│  Log any errors          │         │  Receive operator commands   │
└──────────────────────────┘         └──────────────────────────────┘
```

---

## 13. Key Architectural Decisions

### Why asyncio over threading?
Crypto trading involves high-frequency I/O: WebSocket streams for multiple symbols across multiple timeframes simultaneously, REST API calls for order management, and Telegram polling. Threading introduces lock complexity and GIL contention. `asyncio` provides cooperative multitasking with a single thread — far simpler to reason about, debug, and maintain for an I/O-bound workload.

### Why three ML models instead of one?
Ensemble diversity reduces overfitting. XGBoost and LightGBM are similar architectures (gradient boosting) but differ in tree growth strategy (depth-first vs. leaf-wise). Random Forest is a fully orthogonal approach (bagging vs. boosting). When all three models agree, the signal has survived three independent filtering lenses. When they disagree, the fused score naturally falls below the threshold without any special handling.

### Why flat-file logging over a database?
The system runs on a single server with no DevOps team. SQLite was considered but rejected — a corrupted database file at 3 AM during a live position is a worse failure mode than a corrupted JSON file. Flat JSON files are append-only (corruption only affects the last write), human-readable without tooling, and trivially backed up with `cp`. At the trade volumes this bot operates at, there is no performance case for a database.

### Why market orders instead of limit orders for entry?
Limit orders require a second WebSocket subscription per open limit order to track fill status, partial fill accumulation logic, and a cancellation/retry loop if the price moves away. Market orders fill immediately. The slippage guard provides the downside protection: if actual fill price deviates too far from expected, the trade is closed immediately. The implementation simplicity and fill certainty of market orders outweighs the marginal cost of occasional spread.

### Why systemd over Docker?
The bot runs on a single Linux VM. Docker would add container overhead, image management, and volume mount complexity with zero benefit. `systemd` provides automatic restart on crash, log capture via `journalctl`, and dependency ordering (wait for network before starting bot) with zero additional runtime footprint.

---

*XERES IT · [xeres.tech](https://xeres.tech)*
