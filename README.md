# Early Flow, Patient Exits

[![make.fun competition](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/rajupramana370/pump-early-flow-dec17/rank.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/rajupramana370/pump-early-flow-dec17/reward.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)

A deterministic paper-trading bot for the [make.fun](https://make.fun) Pump.fun 6H Paper Sprint. It waits for a new coin to survive its first minutes, then only buys when the recent tape shows broad, still-accelerating buy flow from many distinct wallets — never on a single whale's push, and never after the price has already run too far.

Entries start small and pyramid only into positions that are already in profit with fresh inflow behind them. Exits are mechanical: a hard stop, a trailing stop once a trade is meaningfully green, a creator-sell alarm, a flow-reversal cut, and time stops so the five position slots keep rotating. A pacing probe guarantees the minimum round-trip count on quiet windows, and a drawdown guard halves stakes, then stops new entries, if equity slides.

Everything is decided from the batch tape alone — no clock, no randomness, no network — so two runs over the same replay produce byte-identical orders.

## Run it

Requires Node 22.18 or later (the grader runs `node main.ts` directly; TypeScript is stripped by Node, nothing to install).

```sh
node main.ts
```

The bot speaks the `agent-fun/replay/v2` protocol on stdin/stdout: it reads `hello`, `batch`, and `done` lines and answers each batch with its orders for that slot. The vendored shim in `vendor/makefun-bot.ts` owns the wire format; `main.ts` holds the strategy.

To grade it locally against the competition kit:

```sh
node cli/makefun.mjs grade-local --kit . --bot <this repository> --driver process --worktree
```

Paper money only; no real funds are traded.

---

Built for [make.fun](https://make.fun/?ref=raju-pramana).
