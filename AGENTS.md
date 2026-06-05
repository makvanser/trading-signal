# AGENTS.md

Context date: 2026-06-05.

Purpose: instructions for agents continuing work on V22, especially OpenClaw real-data testing. This is a research trading script, not financial advice. Do not enable live orders.

## Scope

These instructions apply to the repository root and all project files included with this document. Run commands from the repository root.

## Safety Rules

- Do not enable real trading or live orders.
- Keep `allow_live_orders=false`.
- Do not edit `config.json` unless tests clearly justify the change.
- Do not delete cache, state, or report files unless the task explicitly requires it or the test command already resets its own state.
- Preserve current strategy behavior unless improving it is the explicit task.
- Report exact commands and exact results.

## Project Files

- `run_signal.py` - live/dry-run signal monitor.
- `backtest_pnl.py` - PnL backtest on historical candles.
- `run_variant_matrix.py` - strategy variant runner.
- `walk_forward_filter.py` - walk-forward audit for `symbol:side:hour` filters.
- `config.json` - current saved strategy mode.
- `state/risk_stop.json` - live/dry-run risk-stop state.
- `state_backtest/risk_stop.json` - backtest risk-stop state.

## Current Implementation

MTF scalp-flow mode is enabled and exclusive:

- trigger timeframe: `1m`
- context timeframe: `5m`
- higher context timeframe: `15m`
- `mtf_scalp_mode.enabled=true`
- `mtf_scalp_mode.exclusive=true`

Implemented filters:

- 1m/5m/15m multi-timeframe context.
- Spread filter.
- Book imbalance filter.
- Taker buy/sell ratio filter.
- ATR bounds.
- VWAP distance filter.
- Session/hour filter.
- Symbol allowlist.
- Symbol-side-hour denylist.

Implemented risk model:

- Fee and slippage are modeled through cost/risk.
- Entries are blocked when reward/risk or reward/cost is too weak.
- Current parameters:
  - `max_cost_to_risk=0.7`
  - `min_net_rr=1.1`
  - `min_reward_to_cost=2.0`
  - `max_risk_distance_pct=0.0`

Implemented risk-stop:

- `risk_stop.enabled=true`
- `max_daily_loss_pct=1.0`
- `max_daily_losses=4`
- `max_consecutive_losses=3`
- `cooldown_hours=24`

Risk-stop code locations:

- `run_signal.py`: `risk_stop_allows(...)`, `record_risk_stop_outcome(...)`
- `backtest_pnl.py`: redirects risk-stop state to `state_backtest` and records simulated trade outcomes.

## Current Saved Mode

Current `config.json` MTF block:

```json
"mtf_scalp_mode": {
  "enabled": true,
  "exclusive": true,
  "cooldown_seconds": 0,
  "confidence": 66,
  "active_hours_utc": [4, 9, 13, 18, 20],
  "allowed_symbols": ["DOGEUSDT", "AVAXUSDT", "SOLUSDT", "ETHUSDT", "ADAUSDT", "TONUSDT"],
  "disabled_long_symbols": ["TONUSDT"],
  "disabled_symbol_side_hours": ["TONUSDT:SHORT:4", "TONUSDT:SHORT:13"],
  "max_spread_bps": 4,
  "min_book_imbalance_long": 0.08,
  "min_book_imbalance_short": 0.08,
  "min_taker_ratio_long": 0.52,
  "max_taker_ratio_short": 0.48,
  "min_atr_pct_1m": 0.015,
  "max_atr_pct_1m": 0.45,
  "max_vwap_distance_atr": 2.8,
  "stop_atr_mult": 0.8,
  "take_atr_mult": 1.15,
  "take2_atr_mult": 1.75,
  "min_stop_pct": 0.0018,
  "min_take_stop_ratio": 1.15,
  "max_cost_to_risk": 0.7,
  "min_net_rr": 1.1,
  "min_reward_to_cost": 2.0,
  "max_risk_distance_pct": 0.0
}
```

## Baseline Results

Cost model:

- `fee_rate=0.0002`
- `slippage_bps=5`
- `leverage=3`
- `entry_delay=30s`
- `initial_balance=1000`

Main symbol universe:

```text
TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT
```

30d baseline, end `2026-06-04T08:00:00Z`:

- signals: `107`
- wins/losses: `86/21`
- win-rate: `80.37%`
- net PnL: `+22.621018`
- ROI: `+2.262102%`
- max DD: `0.2623%`

10d baseline, same end and symbols:

- signals: `42`
- wins/losses: `35/7`
- win-rate: `83.33%`
- net PnL: `+8.900633`
- max DD: `0.1294%`

Rejected stricter risk-stop test:

- `max_daily_losses=3`
- `max_consecutive_losses=2`
- 30d net PnL dropped to about `+19.68`
- drawdown did not improve enough to justify lower PnL.

## Required Smoke Checks

Run:

```powershell
python -m py_compile run_signal.py backtest_pnl.py run_variant_matrix.py walk_forward_filter.py
python run_signal.py --self-test
python run_signal.py --once
```

Expected:

- compilation succeeds;
- self-test passes;
- `run_signal.py --once` does not crash;
- live endpoints work;
- no live orders are sent.

## Two-Day Cron Test

If the task is to run a 2-day real-data monitor test, set up cron jobs on the server. Use the actual deployed repository path as `PROJECT_ROOT`; do not hardcode local workstation paths in this file.

Before installing cron:

```bash
cd "$PROJECT_ROOT"
python -m py_compile run_signal.py backtest_pnl.py run_variant_matrix.py walk_forward_filter.py
python run_signal.py --self-test
python run_signal.py --once
mkdir -p logs state reports
```

Cron requirements:

- Keep `allow_live_orders=false`.
- Run only dry-run monitoring.
- Use `flock` so a slow run cannot overlap with the next run.
- Append stdout/stderr to log files.
- Add a separate health/check cron job.
- After 48 hours, inspect logs, state, reports, signal count, errors, and risk-stop state.

Recommended cron entries:

```cron
* * * * * cd "$PROJECT_ROOT" && /usr/bin/flock -n state/run_signal.lock /usr/bin/python3 run_signal.py --once >> logs/cron_run_signal.log 2>&1
*/15 * * * * cd "$PROJECT_ROOT" && /usr/bin/flock -n state/agent_check.lock /usr/bin/python3 run_signal.py --once >> logs/cron_agent_check.log 2>&1
```

If cron does not expand `$PROJECT_ROOT`, replace it with the absolute server path during installation. Do not commit that server-specific path into the repository.

The monitoring cron runs every minute. The check cron runs every 15 minutes and should verify that the script still starts, endpoints still respond, and no live orders are being sent. If a stronger check script is added later, replace the second cron command with that checker.

During the 2-day test, the agent must check at least:

- `logs/cron_run_signal.log`
- `logs/cron_agent_check.log`
- `state/risk_stop.json`
- signal output for `WAIT`, `WATCH`, `TRIGGER`, warnings, and errors
- whether risk-stop paused the strategy
- whether any symbol is consistently failing endpoint/data checks

At the end of 48 hours, the agent must report:

1. Cron entries installed.
2. Start/end timestamps of the 2-day run.
3. Total number of checks/runs.
4. Number of `TRIGGER`, `WATCH`, and `WAIT` outputs, if available from logs.
5. Any crashes, API errors, timeout errors, or malformed outputs.
6. Current `risk_stop` state.
7. Whether the strategy produced enough signals for live monitoring quality review.
8. Whether any config changes are recommended, with exact parameters.

## Main Real-Data Backtests

Run 30d:

```powershell
python backtest_pnl.py --days 30 --end 2026-06-04T08:00:00Z --symbols TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT --delays 30 --leverage 3 --step 1
```

Run 10d:

```powershell
python backtest_pnl.py --days 10 --end 2026-06-04T08:00:00Z --symbols TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT --delays 30 --leverage 3 --step 1
```

Compare with the baseline above. If numbers differ, check:

- real Binance data may have changed or cache may differ;
- `risk_stop` must be enabled;
- `config.json` must match the saved mode;
- `state_backtest/risk_stop.json` should be reset by `_clear_state()` before a backtest run.

## Stress Tests

Entry delay robustness:

```powershell
python backtest_pnl.py --days 30 --end 2026-06-04T08:00:00Z --symbols TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT --delays 15,30,60,120 --leverage 3 --step 1
```

Leverage robustness:

```powershell
python backtest_pnl.py --days 30 --end 2026-06-04T08:00:00Z --symbols TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT --delays 30 --leverage 1,2,3 --step 1
```

If `--leverage 1,2,3` is not supported, run three separate commands:

```powershell
python backtest_pnl.py --days 30 --end 2026-06-04T08:00:00Z --symbols TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT --delays 30 --leverage 1 --step 1
python backtest_pnl.py --days 30 --end 2026-06-04T08:00:00Z --symbols TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT --delays 30 --leverage 2 --step 1
python backtest_pnl.py --days 30 --end 2026-06-04T08:00:00Z --symbols TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT --delays 30 --leverage 3 --step 1
```

## Walk-Forward Checks

Primary:

```powershell
python walk_forward_filter.py --train-days 20 --test-days 10 --end 2026-06-04T08:00:00Z --symbols TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT --delays 30 --leverage 3 --step 1
```

Secondary:

```powershell
python walk_forward_filter.py --train-days 10 --test-days 5 --end 2026-06-04T08:00:00Z --symbols TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT --delays 30 --leverage 3 --step 1
```

Last known walk-forward:

- train 20d: `2026-05-05` to `2026-05-25`
- test 10d: to `2026-06-04`
- derived disabled: `["ADAUSDT:SHORT:18", "TONUSDT:SHORT:13"]`
- current config disabled: `["TONUSDT:SHORT:4", "TONUSDT:SHORT:13"]`
- train: `84` signals, net `+11.069611`, win-rate `70.24%`
- test with auto filter: `44` signals, net `+8.199507`, max DD `0.1293`
- current saved config on same 10d was better: `42` signals, net `+8.900633`

Conclusion: do not change the current config based on one walk-forward window only. Change filters only if multiple independent windows confirm improvement.

## Report Format

After running tests, report:

1. Commands that were executed.
2. Data used: period, symbols, delay, leverage, fee/slippage.
3. Results table:
   - count
   - wins/losses
   - win-rate
   - net PnL
   - ROI
   - max drawdown
4. Differences from baseline.
5. Whether `config.json` should be changed.
6. If changes are proposed, list exact parameters and explain why.

## Strategy Change Rules

Do not modify `config.json` if an improvement appears only on one short window.

A candidate change is acceptable only if:

- net PnL is better than the current baseline;
- max drawdown is not worse, or the worse drawdown is justified by clearly better PnL;
- signal count remains high enough, preferably at least 10 signals/day on the expanded symbol universe;
- it works on 30d and at least one walk-forward test window;
- stress tests with `60s` and `120s` entry delay do not destroy performance.

## Next Improvement Ideas

1. Symbol-level risk-stop: disable only one symbol after a loss streak.
2. Side-level risk-stop: separate LONG and SHORT limits.
3. Equity-peak guard: daily stop from local equity high, not only from initial balance.
4. Post-loss adaptation: after SL, raise confidence/flow thresholds for 1-3 hours.
5. Rejection log: save which filter blocked each potential entry.
6. Stronger cost model: fee x1.5 and slippage x2.
7. Paper/live monitoring for 3-7 days with all `WAIT/WATCH/TRIGGER` snapshots saved.
