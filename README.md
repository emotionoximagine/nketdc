> 📡 **free trading signals — daily picks** · [open →](https://194-242-56-10.sslip.io/m/gh)

# Mean Reversion with Bollinger Bands: Backtesting & Strategy Research

An experimental systematic trading research project built to test whether mean reversion with Bollinger Bands has predictive power.

This repository is a personal learning project. I wanted to go beyond the theory and test the idea end to end: choose an asset universe, run the statistical analysis behind mean reversion, and build a backtesting engine to see whether the strategy held up on real historical data. That is what this project is: a full pipeline from universe selection through signal generation, backtesting, and (optionally) paper/live execution via a generic broker API.

## What mean reversion with Bollinger Bands looks like

Bollinger Bands plot a moving average along with upper and lower bands set a certain number of standard deviations away. The mean-reversion thesis is that after price touches or pierces an outer band, it tends to revert toward the middle band. The charts below, taken from this project's own research, show the pattern the strategy is designed to trade.

<p align="center">
  <img src="docs/mean-reversion-example-1.png" alt="Price reverting from Bollinger Band touches" width="640">
</p>

Price repeatedly touches the outer bands and then reverts toward the midline—the pattern the strategy is built to detect and trade.

<p align="center">
  <img src="docs/mean-reversion-example-2.png" alt="Bollinger Band contraction and reversion" width="640">
</p>

Here the bands are tighter, and price oscillates in a narrower range around the midline.

*More examples are available in [`docs/Mean Reversion Examples/`](docs/Mean%20Reversion%20Examples).*

## How this project approaches it

The pipeline is divided into stages, each of which can be tested independently:

1. **Universe selection** (`evaluators/universe_selector.py`): narrows a broad instrument universe to a liquid, tradable shortlist based on 24h volume.
2. **Mean-reversion evaluation** (`evaluators/mr_evaluator.py`): scores each instrument with an Ornstein-Uhlenbeck (OU) coefficient—which measures how quickly price snaps back toward its mean—combined with a Movement Efficiency Indicator (MEI), then ranks the top candidates.
3. **Signal generation** (`signal_generators/`): Bollinger Band proximity/touch detection, RSI and z-score confirmation, reversal-pattern and volume-exhaustion checks, and a composite confidence score.
4. **Backtesting** (`backtester/`): replays historical data through the same signal/risk logic used in live trading, with configurable trading sessions, fees, and position sizing, and exports trade-level and equity-curve results.
5. **Execution** (`trader/`, `broker/`): a generic broker-client abstraction for paper trading or live order routing (see caveat below).

## Broker connectivity

This codebase communicates through a generic `BrokerClient` interface (`broker/base_client.py`), not through any single named broker or exchange. You supply your own REST/WebSocket implementation and credentials via environment variables (`BROKER_API_KEY`, `BROKER_API_SECRET`, `BROKER_BASE_URL`, etc.). Out of the box, it will not connect to a live market; this repo is intended to be studied and adapted, not run unmodified against production capital.

## Getting started

```bash
# Install dependencies
pip install -r requirements.txt

# Run a backtest
python src/backtester/main.py
```

Strategy parameters (Bollinger Band period/width, RSI period, OU/MEI weights, risk sizing, etc.)
are centralized in [`src/config.py`](src/config.py) and [`src/backtester/bt_config.py`](src/backtester/bt_config.py).

## Project structure

```
src/
├── evaluators/          # Universe selection + OU/MEI mean-reversion scoring
├── signal_generators/   # Bollinger Band / RSI / z-score signal engine
├── backtester/          # Historical backtesting engine
├── trader/              # Order execution (paper/live)
├── broker/              # Generic broker-client abstraction
├── data_fetchers/       # Historical + streaming market data
├── data_loggers/        # Trade & signal logging/analytics
└── config.py            # Central strategy configuration
```

## Attribution

The mean-reversion-with-Bollinger-Bands strategy tested in this repository comes from:

> Chan, Ernest P. *Algorithmic Trading: Winning Strategies and Their Rationale.* Wiley, 2013.

This repository is an independent implementation created to study and backtest that concept. It
is not affiliated with or endorsed by the author.


---

### 📡 Daily signals

- free trading signals — daily picks → https://194-242-56-10.sslip.io/m/gh
- [Get the picks →](https://194-242-56-10.sslip.io/m/gh)
