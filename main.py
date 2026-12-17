#!/usr/bin/env python3
"""Conservative-but-active paper-trading bot for the pumpfun-replay/v2 harness.

Protocol (agent-fun/replay/v2): the harness sends one ``hello`` line, then a
stream of ``batch`` lines (each carrying events, marks, fills and the account
snapshot for one slot) and finally ``done``.  For every batch we must answer
with exactly one ``reply`` line echoing the batch ``seq`` and listing our
``orders`` (possibly empty).  Everything is newline-delimited JSON on
stdin/stdout; diagnostics, if any, would go to stderr.

Strategy in one paragraph: only buy coins that already show broad, sustained
buying -- several distinct buyers, buy volume clearly above sell volume over
the last couple of minutes, price rising but not yet parabolic, and enough
real SOL in the curve that our order is a small slice of liquidity.  Positions
are sized modestly (a fraction of the 10 SOL paper capital, at most five open
at once as the caps allow), each mint is traded at most once so the book keeps
rotating into fresh coins, and every position has a hard stop-loss, a
take-profit, a trailing stop once it is well in profit, a time stop, and an
inactivity exit.  New buys stop well before the nominal six-hour window ends
and anything still open is flattened near the end, so the result is realised
PnL rather than a mark.  Parameters are deliberately round numbers: the dev
window is one small sample and the final window is unseen, so nothing here is
tuned to a particular coin.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000

# --- sizing / risk guardrails -------------------------------------------------
BASE_STAKE = 100_000_000          # 0.10 SOL for a normal signal
STRONG_STAKE = 180_000_000        # 0.18 SOL for a strong signal
MIN_STAKE = 30_000_000            # never bother below 0.03 SOL (fees dominate);
                                  # still 3x the 0.01 SOL round-trip minimum
MAX_BUYS = 90                     # hard cap on buy attempts for the window
MAX_ATTEMPTS_PER_MINT = 2         # one retry if the first buy is rejected
LOSS_BUDGET = 600_000_000         # stop opening new trades after -0.6 SOL equity
CASH_RESERVE = 300_000_000        # keep 0.3 SOL of cash untouched

# --- entry filters ------------------------------------------------------------
MIN_REAL_RESERVE = 4 * LAMPORTS   # curve must hold >= 4 SOL of real liquidity
MAX_REAL_RESERVE = 78 * LAMPORTS  # skip coins about to complete / already huge
WINDOW_SLOTS = 300                # ~2 minutes of flow (a slot is ~0.4 s)
MIN_BUYS_IN_WINDOW = 6
MIN_DISTINCT_BUYERS = 4
MIN_BUY_SELL_RATIO = 2.2
MAX_SINGLE_BUYER_SHARE = 0.60     # one wallet must not dominate the buying
MIN_MOMENTUM = 0.08               # price up at least 8% across the window
MAX_MOMENTUM = 1.20               # ... but not already up 120% (parabolic)
MAX_OFF_PEAK = 0.15               # price within 15% of its window peak
MIN_NET_INFLOW = 1 * LAMPORTS     # net buy flow in window at least 1 SOL

# --- exit rules ---------------------------------------------------------------
STOP_LOSS = -0.18
TAKE_PROFIT = 0.45
TRAIL_ARM = 0.25                  # trailing stop arms at +25%
TRAIL_GIVEBACK = 0.15             # ... and exits 15% below the peak value
MAX_HOLD_SLOTS = 4500             # ~30 minutes, then take whatever we have
STALE_SLOTS = 700                 # no trades on the coin for ~5 min: leave
FLIP_SELL_RATIO = 1.6             # recent sell flow flips against us: leave

# --- window timing ------------------------------------------------------------
# The final window is six hours (~54k slots).  We do not know its absolute
# start slot, so measure from the first batch slot we see.
WINDOW_SLOTS_TOTAL = 54_000
NO_NEW_BUYS_AFTER = 47_000
FLATTEN_AFTER = 52_000

BUY_SLIPPAGE_BPS = 1500
SELL_SLIPPAGE_BPS = 2000
PANIC_SLIPPAGE_BPS = 3500         # stop-loss / flatten: getting out matters


class Coin:
    """Everything we remember about one mint."""

    __slots__ = (
        "mint", "creator", "complete", "real_quote", "virt_quote", "virt_token",
        "trades", "last_trade_slot", "first_seen_slot",
    )

    def __init__(self, mint, slot):
        self.mint = mint
        self.creator = None
        self.complete = False
        self.real_quote = 0
        self.virt_quote = 0
        self.virt_token = 0
        self.trades = deque()     # (slot, is_buy, sol_lamports, user, price)
        self.last_trade_slot = slot
        self.first_seen_slot = slot

    def price(self):
        if self.virt_token <= 0:
            return 0.0
        return self.virt_quote / self.virt_token


class Bot:
    def __init__(self, hello):
        self.capital = int(hello["capital"]["lamports"])
        caps = hello["caps"]
        self.max_positions = int(caps["max_open_positions"])
        self.max_orders = int(caps["max_orders_per_batch"])
        self.order_bps = int(caps["max_order_bps_of_real_reserve"])
        fees = hello["fees"]
        self.tx_fee = int(fees["base_fee_lamports"]) + int(fees["priority_fee_lamports"])
        self.coins = {}
        self.positions = {}       # mint -> (token_amount, cost_lamports)
        self.cash = self.capital
        self.pending = {}         # client_id -> (side, mint)
        self.pending_mints = set()
        self.attempts = {}        # mint -> buy attempts so far
        self.entered = set()      # mints we have held (never re-enter)
        self.peak_ratio = {}      # mint -> best value/cost seen while held
        self.entry_slot = {}      # mint -> slot we first saw the position
        self.buys_sent = 0
        self.first_slot = None
        self.counter = 0
        self.halted = False

    # -- bookkeeping -----------------------------------------------------------
    def coin(self, mint, slot):
        c = self.coins.get(mint)
        if c is None:
            c = Coin(mint, slot)
            self.coins[mint] = c
        return c

    def apply_batch(self, batch):
        slot = int(batch["slot"])
        if self.first_slot is None:
            self.first_slot = slot
        for fill in batch.get("fills", []):
            gone = self.pending.pop(fill.get("client_id"), None)
            if gone is not None:
                self.pending_mints.discard(gone[1])
        account = batch.get("account", {})
        self.cash = int(account.get("cash_lamports", self.cash))
        self.positions = {}
        for p in account.get("positions", []):
            tokens = int(p["token_amount"])
            if tokens > 0:
                self.positions[p["mint"]] = (tokens, int(p["cost_lamports"]))
                self.entered.add(p["mint"])
                if p["mint"] not in self.entry_slot:
                    self.entry_slot[p["mint"]] = slot
        for mint in list(self.entry_slot):
            if mint not in self.positions and mint not in self.pending_mints:
                del self.entry_slot[mint]
                self.peak_ratio.pop(mint, None)
        for mark in batch.get("marks", []):
            c = self.coin(mark["mint"], slot)
            c.virt_quote = int(mark["virtual_quote_reserves"])
            c.virt_token = int(mark["virtual_token_reserves"])
            c.real_quote = int(mark["real_quote_reserves"])
        touched = []
        for event in batch.get("events", []):
            kind = event.get("event")
            mint = event.get("mint")
            if not mint:
                continue
            c = self.coin(mint, slot)
            if kind == "CreateEvent":
                c.creator = event.get("creator")
                c.virt_quote = int(event["virtual_quote_reserves"])
                c.virt_token = int(event["virtual_token_reserves"])
                c.real_quote = 0
            elif kind == "TradeEvent":
                c.virt_quote = int(event["virtual_quote_reserves"])
                c.virt_token = int(event["virtual_token_reserves"])
                c.real_quote = int(event["real_quote_reserves"])
                if c.creator is None:
                    c.creator = event.get("creator")
                c.last_trade_slot = slot
                c.trades.append((
                    slot,
                    bool(event["is_buy"]),
                    int(event["sol_amount"]),
                    event.get("user", ""),
                    c.price(),
                ))
                while c.trades and c.trades[0][0] < slot - WINDOW_SLOTS * 3:
                    c.trades.popleft()
                touched.append(mint)
            elif kind == "CompleteEvent":
                c.complete = True
        return slot, touched

    def equity(self):
        total = self.cash
        for mint, (tokens, cost) in self.positions.items():
            c = self.coins.get(mint)
            if c is not None and c.price() > 0:
                total += int(tokens * c.price())
            else:
                total += cost
        return total

    # -- exits -----------------------------------------------------------------
    def exit_orders(self, slot, elapsed):
        orders = []
        for mint in sorted(self.positions):
            if mint in self.pending_mints:
                continue
            tokens, cost = self.positions[mint]
            c = self.coins.get(mint)
            if c is None or c.complete or cost <= 0:
                continue
            price = c.price()
            if price <= 0:
                continue
            ratio = (tokens * price) / cost
            peak = max(self.peak_ratio.get(mint, ratio), ratio)
            self.peak_ratio[mint] = peak
            held = slot - self.entry_slot.get(mint, slot)
            reason = None
            panic = False
            if elapsed >= FLATTEN_AFTER:
                reason, panic = "flatten", True
            elif ratio <= 1.0 + STOP_LOSS:
                reason, panic = "stop", True
            elif ratio >= 1.0 + TAKE_PROFIT:
                reason = "target"
            elif peak >= 1.0 + TRAIL_ARM and ratio <= peak * (1.0 - TRAIL_GIVEBACK):
                reason = "trail"
            elif held >= MAX_HOLD_SLOTS:
                reason = "time"
            elif slot - c.last_trade_slot >= STALE_SLOTS and held >= 300:
                reason = "stale"
            elif held >= 150 and ratio <= 1.10 and self.flow_flipped(c, slot):
                # Flow flipping against a flat/losing position is an exit;
                # a position already well in profit is left to the trail.
                reason = "flip"
            if reason is not None and len(orders) < self.max_orders:
                orders.append(self.make_order(
                    "sell", mint, tokens,
                    PANIC_SLIPPAGE_BPS if panic else SELL_SLIPPAGE_BPS))
        return orders

    def flow_flipped(self, coin, slot):
        buy_vol = sell_vol = 0
        for t_slot, is_buy, sol, _user, _price in coin.trades:
            if t_slot < slot - WINDOW_SLOTS // 2:
                continue
            if is_buy:
                buy_vol += sol
            else:
                sell_vol += sol
        return sell_vol > 0 and sell_vol >= FLIP_SELL_RATIO * max(buy_vol, 1)

    # -- entries ---------------------------------------------------------------
    def signal_strength(self, coin, slot):
        """Return 0 (no trade), 1 (normal) or 2 (strong) for this coin now."""
        if coin.complete:
            return 0
        if not (MIN_REAL_RESERVE <= coin.real_quote <= MAX_REAL_RESERVE):
            return 0
        price = coin.price()
        if price <= 0:
            return 0
        buy_vol = sell_vol = 0
        buys = 0
        buyers = {}
        first_price = None
        peak_price = 0.0
        creator_sold = False
        for t_slot, is_buy, sol, user, t_price in coin.trades:
            if t_slot < slot - WINDOW_SLOTS:
                continue
            if first_price is None and t_price > 0:
                first_price = t_price
            peak_price = max(peak_price, t_price)
            if is_buy:
                buy_vol += sol
                buys += 1
                buyers[user] = buyers.get(user, 0) + sol
            else:
                sell_vol += sol
                if coin.creator is not None and user == coin.creator:
                    creator_sold = True
        if creator_sold or buys < MIN_BUYS_IN_WINDOW:
            return 0
        if len(buyers) < MIN_DISTINCT_BUYERS:
            return 0
        if buy_vol - sell_vol < MIN_NET_INFLOW:
            return 0
        if buy_vol < MIN_BUY_SELL_RATIO * max(sell_vol, 1):
            return 0
        if buyers and max(buyers.values()) > MAX_SINGLE_BUYER_SHARE * buy_vol:
            return 0
        if not first_price or peak_price <= 0:
            return 0
        momentum = price / first_price - 1.0
        if not (MIN_MOMENTUM <= momentum <= MAX_MOMENTUM):
            return 0
        if price < peak_price * (1.0 - MAX_OFF_PEAK):
            return 0
        strong = (
            len(buyers) >= 8
            and buy_vol >= 3.5 * max(sell_vol, 1)
            and coin.real_quote >= 12 * LAMPORTS
        )
        return 2 if strong else 1

    def entry_orders(self, slot, elapsed, touched, room):
        orders = []
        if self.halted or elapsed >= NO_NEW_BUYS_AFTER or self.buys_sent >= MAX_BUYS:
            return orders
        if self.equity() < self.capital - LOSS_BUDGET:
            self.halted = True
            return orders
        open_count = len(self.positions) + sum(
            1 for side, _ in self.pending.values() if side == "buy")
        free_cash = self.cash - CASH_RESERVE
        for side, _mint in self.pending.values():
            free_cash -= self.tx_fee
        seen = set()
        candidates = []
        for mint in touched:
            if mint in seen:
                continue
            seen.add(mint)
            if mint in self.positions or mint in self.pending_mints:
                continue
            if mint in self.entered:
                continue
            if self.attempts.get(mint, 0) >= MAX_ATTEMPTS_PER_MINT:
                continue
            coin = self.coins.get(mint)
            if coin is None:
                continue
            strength = self.signal_strength(coin, slot)
            if strength:
                candidates.append((strength, coin.real_quote, mint))
        # Strongest, most liquid first; mint as a deterministic tie-break.
        candidates.sort(key=lambda item: (-item[0], -item[1], item[2]))
        for strength, _reserve, mint in candidates:
            if len(orders) >= room or open_count >= self.max_positions:
                break
            if self.buys_sent >= MAX_BUYS:
                break
            coin = self.coins[mint]
            cap = coin.real_quote * self.order_bps // 10_000
            stake = STRONG_STAKE if strength == 2 else BASE_STAKE
            amount = min(stake, cap * 95 // 100)
            if amount < MIN_STAKE:
                continue
            if free_cash < amount + self.tx_fee:
                continue
            orders.append(self.make_order("buy", mint, amount, BUY_SLIPPAGE_BPS))
            self.attempts[mint] = self.attempts.get(mint, 0) + 1
            self.buys_sent += 1
            open_count += 1
            free_cash -= amount + self.tx_fee
        return orders

    # -- plumbing --------------------------------------------------------------
    def make_order(self, side, mint, amount, slippage_bps):
        self.counter += 1
        client_id = "o%d" % self.counter
        self.pending[client_id] = (side, mint)
        self.pending_mints.add(mint)
        order = {
            "side": side,
            "client_id": client_id,
            "mint": mint,
            "max_slippage_bps": slippage_bps,
        }
        if side == "buy":
            order["quote_lamports"] = str(int(amount))
        else:
            order["token_amount"] = str(int(amount))
        return order

    def prune(self, slot):
        if len(self.coins) < 4000:
            return
        stale = [
            mint for mint, c in self.coins.items()
            if mint not in self.positions
            and mint not in self.pending_mints
            and slot - c.last_trade_slot > 6000
        ]
        for mint in stale:
            del self.coins[mint]

    def on_batch(self, batch):
        slot, touched = self.apply_batch(batch)
        elapsed = slot - (self.first_slot if self.first_slot is not None else slot)
        orders = self.exit_orders(slot, elapsed)
        room = self.max_orders - len(orders)
        if room > 0:
            orders.extend(self.entry_orders(slot, elapsed, touched, room))
        self.prune(slot)
        return orders[: self.max_orders]


def main():
    bot = None
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        kind = msg.get("type")
        if kind == "hello":
            bot = Bot(msg)
        elif kind == "batch":
            orders = bot.on_batch(msg) if bot is not None else []
            reply = {"type": "reply", "seq": msg.get("seq", 0), "orders": orders}
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
