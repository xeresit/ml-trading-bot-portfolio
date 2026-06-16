# Seed Dominator — ML-Powered Crypto Trading Bot

> **Portfolio showcase only.** Proprietary source code, trading signals, model weights, and API credentials are not published. This repository documents the architecture, design decisions, and system overview of a production trading system built by [XERES IT](https://xeres.tech).

---

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python)](https://www.python.org/)
[![XGBoost](https://img.shields.io/badge/XGBoost-2.x-FF6600)](https://xgboost.readthedocs.io/)
[![LightGBM](https://img.shields.io/badge/LightGBM-4.x-02A86B)](https://lightgbm.readthedocs.io/)
[![Binance](https://img.shields.io/badge/Exchange-Binance%20Spot-F0B90B?logo=binance)](https://www.binance.com/)
[![Telegram](https://img.shields.io/badge/Control-Telegram%20Bot-26A5E4?logo=telegram)](https://core.telegram.org/bots)
[![Status](https://img.shields.io/badge/Status-Live%20Trading-brightgreen)]()

---

## Overview

**Seed Dominator** is an asynchronous, ML-ensemble-powered crypto trading bot operating on Binance spot markets. It combines a multi-timeframe technical analysis pipeline with an ensemble of gradient boosting and tree-based models to identify high-probability trade setups across three distinct strategy modes.

The system is designed for active capital preservation and growth on small-to-medium accounts. It is fully autonomous once deployed, with real-time monitoring and manual override delivered via a Telegram control interface.

---

## Key Metrics

| Metric | Value |
|---|---|
| Commits | 121 |
| Language | Python 3.11 |
| Exchange | Binance Spot |
| ML Models | XGBoost · LightGBM · Random Forest |
| Trading Modes | 3 (Smart / Moonshot / Bounce) |
| Timeframes Analyzed | 5 (1m · 5m · 15m · 1h · 4h) |
| Core Modules | 6 |
| Control Interface | Telegram Bot |
| Architecture | Async (asyncio) event loop |
| Deployment | Linux server · systemd service |

---

## Trading Modes

### Smart Mode (Default)
Conservative, ensemble-voted entries. All three ML models must agree above a configurable confidence threshold before a trade is entered. Designed for consistent, lower-drawdown performance. Suitable as the primary operating mode.

### Moonshot Mode
Higher-risk, higher-reward setups targeting larger price moves. Relaxed consensus requirements allow single high-confidence model signals through. Position sizing is adjusted upward for qualifying setups. Suitable for designated growth allocation.

### Bounce Mode
Mean-reversion strategy targeting oversold conditions after sharp drops. Uses a separate signal pipeline focused on short-term price exhaustion patterns. Operates independently of the trend-following logic in Smart and Moonshot modes.

---

## System Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        TELEGRAM CONTROLLER                          │
│              Command Interface · Alerts · Status Reports            │
│        /start  /stop  /status  /mode  /balance  /trades  /pnl      │
└──────────────────────────────────┬──────────────────────────────────┘
                                   │ Commands & Alerts
                                   ▼
┌─────────────────────────────────────────────────────────────────────┐
│                           BOT CORE                                  │
│              Async Event Loop (asyncio) · State Machine             │
│         Orchestrates all modules · Manages trading lifecycle        │
└───┬───────────────┬──────────────┬──────────────┬───────────────────┘
    │               │              │              │
    ▼               ▼              ▼              ▼
┌────────┐   ┌───────────┐  ┌──────────┐  ┌───────────────┐
│  DATA  │   │ ANALYSIS  │  │   RISK   │  │   EXECUTION   │
│ ENGINE │   │  ENGINE   │  │ MANAGER  │  │    ENGINE     │
│        │   │           │  │          │  │               │
│Binance │   │Multi-TF   │  │Position  │  │Order routing  │
│WebSocket   │indicator  │  │sizing    │  │Fill tracking  │
│OHLCV   │   │pipeline   │  │Drawdown  │  │Partial fills  │
│streams │   │ML ensemble│  │limits    │  │Retry logic    │
│Kline   │   │Signal gen │  │Stop-loss │  │Slippage guard │
│cache   │   │Score fusion  │Take-profit  └───────────────┘
└────────┘   └───────────┘  └──────────┘

                    ▲ All modules write to ▼
┌─────────────────────────────────────────────────────────────────────┐
│                        MEMORY LOGGER                                │
│      Trade outcomes · Signal history · PnL records · Errors        │
│      JSON flat-file persistence · Session summaries                 │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Module Overview

### `bot_core`
The central orchestrator. Runs the main `asyncio` event loop and coordinates all other modules. Implements the top-level trading state machine: `IDLE → SCANNING → SIGNAL_FOUND → ENTERING → IN_TRADE → EXITING → IDLE`. Handles graceful shutdown, error recovery, and mode switching at runtime.

### `data_engine`
Manages all market data ingestion from Binance. Maintains persistent WebSocket connections for real-time kline (candlestick) streams across all watched symbols and timeframes. Implements an in-memory OHLCV cache with configurable lookback, and handles reconnection logic on stream interruption. REST API fallback for historical data bootstrapping on startup.

### `analysis_engine`
The signal generation core. A multi-stage pipeline:
1. **Indicator Computation** — Technical indicators computed per timeframe (momentum, volatility, volume, trend)
2. **Feature Engineering** — Indicators cross-referenced across timeframes into a unified feature vector per symbol
3. **ML Ensemble Inference** — Feature vector passed to XGBoost, LightGBM, and Random Forest models independently
4. **Score Fusion** — Individual model confidence scores combined using a weighted voting scheme
5. **Signal Decision** — Fused score compared against mode-specific threshold to produce BUY / NO_TRADE decision

### `risk_manager`
Enforces all capital protection rules before any trade is executed. Computes position size based on current balance, per-trade risk percentage, and distance to stop-loss. Enforces daily drawdown limits, maximum concurrent positions, and per-symbol exposure caps. Calculates and validates stop-loss and take-profit levels before returning an approved order spec to `execution_engine`. No trade bypasses this module.

### `execution_engine`
Handles all Binance order lifecycle operations. Places market or limit orders, tracks fills via WebSocket order updates, manages partial fill accumulation, and enforces a slippage guard (cancels and retries if fill price deviates beyond threshold). Implements take-profit and stop-loss placement after entry confirmation. Maintains an in-flight order registry.

### `telegram_controller`
Full bidirectional Telegram bot interface. Sends trade alerts (entry, exit, stop-loss hit, take-profit hit), daily PnL summaries, and error notifications. Accepts operator commands at runtime: start/stop trading, switch modes, query balance, list open trades, retrieve recent trade history, and trigger emergency position flatten. All commands are authenticated by chat ID whitelist.

---

## Multi-Timeframe Analysis

The analysis engine processes five timeframes simultaneously and fuses signals across them:

```
Symbol: BTC/USDT (example)

 1m  ──► [Indicator Layer] ──► feature slice (short-term momentum)
 5m  ──► [Indicator Layer] ──► feature slice (entry timing)
15m  ──► [Indicator Layer] ──► feature slice (intraday trend)
 1h  ──► [Indicator Layer] ──► feature slice (session structure)
 4h  ──► [Indicator Layer] ──► feature slice (macro trend)
                                       │
                                       ▼
                           [Feature Concatenation]
                           Unified 5-TF feature vector
                                       │
                                       ▼
                    ┌──────────────────┼──────────────────┐
                    ▼                  ▼                  ▼
               [XGBoost]        [LightGBM]       [Random Forest]
               score: 0.81      score: 0.76       score: 0.79
                    │                  │                  │
                    └──────────────────┼──────────────────┘
                                       ▼
                              [Weighted Fusion]
                              fused_score: 0.79
                                       │
                              threshold: 0.72 (Smart)
                                       │
                                       ▼
                                  ► BUY SIGNAL
```

---

## Trade Lifecycle

```
  MARKET DATA (WebSocket stream)
         │
         ▼
  [DATA ENGINE: update OHLCV cache]
         │
         ▼
  [ANALYSIS ENGINE: recompute indicators + run ML inference]
         │
         ├── score < threshold ──► NO_TRADE (continue scanning)
         │
         └── score ≥ threshold ──► SIGNAL GENERATED
                                         │
                                         ▼
                                  [RISK MANAGER]
                                  Validate capital rules
                                  Compute position size
                                  Set SL / TP levels
                                         │
                                         ├── Risk check FAIL ──► SKIP TRADE
                                         │
                                         └── Risk check PASS ──► ORDER SPEC
                                                                      │
                                                                      ▼
                                                          [EXECUTION ENGINE]
                                                          Place entry order
                                                          Confirm fill
                                                          Place SL + TP orders
                                                                      │
                                                                      ▼
                                                          [TELEGRAM ALERT]
                                                          "Trade entered: BTC/USDT
                                                           Entry: $67,420
                                                           SL: $66,800 | TP: $68,500"
                                                                      │
                                                          [MEMORY LOGGER]
                                                          Record trade entry
                                                                      │
                                                         ┌────────────┴────────────┐
                                                         ▼                        ▼
                                                   [TP HIT]                  [SL HIT]
                                                  Close long               Close long
                                                  Log outcome              Log outcome
                                                  Send alert               Send alert
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | Python 3.11 |
| Async Runtime | asyncio |
| Exchange API | python-binance (REST + WebSocket) |
| ML — Gradient Boosting | XGBoost 2.x |
| ML — Fast Gradient Boosting | LightGBM 4.x |
| ML — Ensemble | scikit-learn (Random Forest) |
| Numerical Computing | NumPy · Pandas |
| Technical Indicators | pandas-ta |
| Telegram Interface | python-telegram-bot |
| Data Persistence | JSON flat-file logging |
| Configuration | .env + dotenv |
| Deployment | Linux systemd service |

---

## Telegram Command Reference

| Command | Description |
|---|---|
| `/start` | Activate trading loop |
| `/stop` | Pause trading (holds open positions) |
| `/status` | Current mode, open trades, today's PnL |
| `/mode smart` | Switch to Smart (conservative) mode |
| `/mode moonshot` | Switch to Moonshot (aggressive) mode |
| `/mode bounce` | Switch to Bounce (mean-reversion) mode |
| `/balance` | Current USDT balance |
| `/trades` | List all open positions |
| `/pnl` | Today's realized PnL summary |
| `/history` | Recent closed trade log |
| `/flatten` | Emergency: close all open positions immediately |

---

## Security Design

- API keys are loaded from environment variables only — never hardcoded or logged
- Telegram commands authenticated by chat ID whitelist — unauthorized IDs are silently ignored
- Binance API key restricted to **spot trading only** — no withdrawal permissions granted
- All sensitive config in `.env` file excluded from version control
- Memory logs contain trade metadata only — no keys, no raw payloads

---

## About the Builder

**XERES IT** ([xeres.tech](https://xeres.tech)) is a software studio that designs and builds bespoke business systems, automation tools, and AI-powered applications for SMEs and agencies across South and Southeast Asia.

---

*This repository is a portfolio showcase. No proprietary source code, trained model weights, signal logic, or API credentials are published here.*
