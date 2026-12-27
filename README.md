# GODSEED Bybit USDT Perpetual Signal Bot

Signals-only Telegram bot using Bybit's **public** USDT perpetual market-data endpoint. It does not connect a Bybit account, require exchange API keys, or place/cancel orders.

## Current scope

- Markets: BTCUSDT, ETHUSDT, SOLUSDT, XRPUSDT (Bybit linear/USDT perpetual symbols).
- Top-down scalp method: 15m directional bias -> 5m setup -> 1m entry trigger.
- Telegram commands for manual analysis, live prices, automatic signal subscriptions, signal-level monitoring and stats.
- Each accepted signal includes Entry, SL, TP1 (1R), TP2 (2R) and TP3 (3R).
- Individual strategy ON/OFF controls in Telegram: SMC, Order Block, BOS, FVG, Inducement & Liquidity Grab, Supply & Demand, Mitigation Block.
- Strategy controls are persisted in `strategy-settings.json` on the host.
- Market feed is public/read-only. No exchange account or exchange credentials are used.

## Setup

Requires Node.js 20.6 or newer.

1. Upload the project files to your Node.js host, preserving the `test/` folder.
2. Set the environment variable `BOT_TOKEN` to the token from Telegram's BotFather. Do not put the token in source code or send it in Telegram.
3. Run `npm install` (there are no third-party runtime dependencies) and `npm start`.
4. Open the bot in Telegram and send `/start`.
5. Send `/strategies` to control the seven strategy filters, `/analyze` for a manual scan, or `/autoon` to subscribe to automatic signals.

## Commands

- `/start`, `/help` — usage
- `/analyze [BTCUSDT|ETHUSDT|SOLUSDT|all]` — manual analysis
- `/price [symbol]` — public market price reference
- `/autoon`, `/autooff`, `/autostatus` — automatic signal subscription
- `/strategies` — interactive independent strategy switches
- `/stats` — observed signal-level outcomes
- `/strategy`, `/timeframes`, `/risk`, `/about`, `/scanlist`
- `/bos [symbol] [timeframe|all]`, `/bosauto`, `/bosstop`, `/boshelp`

## Important limitations

- A LONG/SHORT message is a technical signal, not a guaranteed outcome or an executed trade.
- Signal monitoring observes candle price levels. It does not verify fills, fees, funding, account PnL or actual trade execution.
- The strategy switches are confluence filters built on the existing rule-based scalp engine. They are not independently backtested or validated predictive models.
- The displayed score is a rule-based confluence score, not a win probability.
- Do not treat the current thresholds as proof of profitability. Backtest and paper-test before making trading decisions.
- Host persistence depends on the host retaining local files between restarts. If the host uses ephemeral storage, strategy settings and monitors may reset.

## Tests

Run `npm test` to test the Bybit candle parser.


## GODSEED top-down scalping rules (current Telegram signal path)

- Markets: BTCUSDT, ETHUSDT, SOLUSDT and XRPUSDT (Bybit public linear market data).
- Daily: previous completed candle high and low are included as reference levels.
- 1H: detect fresh supply/demand base-and-impulse zones.
- 15M: detect a nested/refined zone inside the 1H zone; require a zone touch and completed-candle directional displacement/structure break.
- TP: fixed +20% estimated margin ROI at the default 50x leverage (about 0.40% favourable price movement before fees/funding/slippage).
- SL: structural, flexible; the engine reports estimated margin ROI and screens very wide stops. Public candles cannot determine the account's actual liquidation price.
- Signals only: no exchange credentials, order placement or position management.
- Wider structural stops require smaller position sizing. The bot cannot calculate a personal quantity until an account-risk amount/balance is configured.

The zone detector is heuristic, not institutional order-flow data. Backtest and paper-trade before relying on alerts.
