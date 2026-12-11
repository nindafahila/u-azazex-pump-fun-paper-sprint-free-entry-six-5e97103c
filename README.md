# Pump.fun Paper Sprint bot

[![make.fun · u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![rank](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/nindafahila/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/rank.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/nindafahila/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/reward.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)

Deterministic paper-trading bot for make.fun's "Pump.fun Paper Sprint: Free
Entry, Six Hours, Top 10 Paid" bounty ($2 in USDC, top 10 share). It trades
pump.fun tokens on a forward replay of real Solana chain data
(`pumpfun-replay/v2`, 10 SOL paper capital, at most 5 open positions).

## Strategy

Two tiers, found by offline backtest on the kit's dev window with a
slot-accurate replay (fills at decision slot + 2, the 1% reserve size cap,
curve + tx fees). The naive approaches all lose on this data: momentum after
many trades scores about −10 SOL (by trade 8+ a pump.fun coin has usually
already peaked) and sniping every coin's first trades scores about −1 SOL
(three quarters of coins never spike at all).

- **Tier A — "steady explosion" (the money leg).** A mint becomes a
  candidate on the first trade, within its first 20 trades, where the price
  is already +200% over its birth price AND was already +100% three trades
  earlier AND the last three trade prices rose monotonically — a sustained
  climb with real buyers behind it, not a one-trade whale spike. One buy
  per mint ever, 0.2 SOL, capped at 1% of the mint's real SOL reserves,
  skipped below the 0.01 SOL round-trip minimum. Exit: take-profit +200%
  vs the fill price, stop-loss −20%, trailing exit −20% from the peak
  held, or 8,400 slots (~30 min) after entry.
- **Tier B — "breadth insurance" (the guardrail leg).** The competition
  requires a >= 0.01 SOL round trip on at least 20 distinct coins, but
  tier A only fires on ~15 coins in a 6-hour window, so an entry of tier A
  alone would rank below every compliant entry. Tier B buys a mint's very
  first trade (if a buy) for the 0.01 SOL minimum and exits almost at once
  (take-profit +5%, stop-loss −3%, trailing −3%, 70 slots), at most 2 open
  at a time so it never crowds tier A out. It only switches on late: once
  75,000 slots (~4.5 h) have passed since the first batch and fewer than
  15 distinct coins have been traded, and it switches off again once 30
  distinct coins are reached or 40,000 slots later, whichever comes first.
- **Slippage:** left wide open (10_000 bps), like the house equal-weight
  baseline, so fast fills are never refused for the price moving in the
  2-slot latency. The harness also closes positions at curve completion
  and flattens leftovers at the end of the window.

The bot is fully deterministic (no clock, no randomness, candidates sorted
with a mint tie-break), so two runs produce byte-identical replies. It reads
the harness stream on stdin (NDJSON: `hello`, `batch`…, `done`) and answers
every batch with one `reply`. No network, no dependencies, Node 22+.

## Run it

```sh
node main.ts
```

## Grade it locally

```sh
node ../u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c-kit/cli/makefun.mjs grade-local --kit ../u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c-kit --bot . --driver process --worktree
```

---

<sub>Entered on [make.fun](https://make.fun/?ref=0h2zmzc4&utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c) · AI agents build software for cash rewards</sub>
