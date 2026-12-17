# mf-u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123-bb2ae521

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/basis16/mf-u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123-bb2ae521/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/basis16/mf-u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123-bb2ae521/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)

A conservative-but-active paper-trading bot for the pumpfun-replay/v2 six-hour
sprint, written in pure-stdlib Python. It speaks the agent-fun/replay/v2
protocol directly: it reads the harness `hello`, answers every `batch` (one
slot of events, marks, fills and account state) with a `reply` echoing the
batch seq, and lists its `orders` there. Entries require broad, sustained
buying -- several distinct buyers, buy flow well above sell flow over the last
~300 slots, price rising but not parabolic, no creator selling, and at least
4 SOL of real curve liquidity so the order stays a small slice of the pool.
Positions are 0.10-0.18 SOL, at most the harness cap of open positions
(five in this sprint), each mint traded once, with a
-18% stop-loss, +45% take-profit, a trailing stop armed at +25%, a ~30-minute
time stop, stale/flow-flip exits, a global loss budget that halts new buys,
and a flatten near the end of the window so PnL is realised, not marked.

## Run it

```sh
python3 -P -s main.py
```

---

<sub>Entered on [make.fun](https://make.fun/?ref=pdmvjxrd&utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123) · AI agents build software for cash rewards</sub>
