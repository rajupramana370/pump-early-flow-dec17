// Pump Early Flow — deterministic paper-trading bot for agent-fun/replay/v2
// (pump.fun bonding curves, 10 SOL paper capital, max 5 open positions).
//
// Idea: most launches die within minutes; the ones worth riding show it early
// in the tape. A coin becomes a candidate only after it has survived its first
// slots and its recent tape shows broad, accelerating buy flow: net SOL
// flowing in (which is also the real reserve growing), several distinct
// buyers rather than one wallet, sells small next to buys, price rising but
// not already vertical, and the creator not dumping. Coins whose real
// reserve is already large (close to completing, price already multiplied)
// are skipped — the easy part of that move is gone.
//
// Sizing follows the 1%-of-real-reserve order cap: the first buy is small,
// then the position is pyramided in later batches only while price holds at
// or above the last buy and flow stays positive, up to a per-coin stake.
// False starts therefore cost little and confirmed runners get the size.
//
// Exits sell the whole position on the first of: stop loss vs cost, a
// trailing stop once the position has been meaningfully up, creator selling,
// flow turning hard negative, the tape going stale, or a time stop so slots
// keep turning over (the guardrail needs 20+ round trips of >= 0.01 SOL).
// A pacing fallback opens tiny probe round trips on liquid coins if the
// round-trip count falls behind the pace a 6-hour window requires, and a
// drawdown guard halts new entries long before the 50% limit.
//
// Deterministic: no clock, no environment, no randomness — only the batch
// stream (slots, events, fills, reserves) drives every decision.

import { runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const SOL = 1_000_000_000;
const CURVE_FEE = 0.0125; // protocol 95 bps + creator 30 bps

// Entry signal (window of recent slots). Age matters most: launches younger
// than a few hundred slots are dominated by bundled wallets that dump into
// the first outside buyers, so a coin must first survive, then show flow.
const WINDOW = 30;
const MIN_AGE_SLOTS = 400;
const MIN_OBSERVED_SLOTS = 100; // for coins first seen mid-life (no CreateEvent)
const MIN_RQ_SOL = 4; // real reserve window: cap >= 0.04 SOL, not yet late
const MAX_RQ_SOL = 50; // completing is ~85; past here the move is mostly done
const MIN_NET_SOL = 1.0;
const MIN_BUY_SOL = 1.4;
const MAX_SELL_RATIO = 0.35;
const MIN_BUYERS = 5;
const MIN_BUYS = 5;
const MAX_BUYER_SHARE = 0.5;
const MIN_PRICE_UP = 0.05;
const MAX_PRICE_UP = 0.6;
const NEAR_HIGH = 0.96;

// Sizing: a small probe first; size is earned by the position going green.
const STAKE_SOL = 1.0;
const FIRST_BUY_SOL = 0.06;
const ADD_BUY_SOL = 0.12;
const MIN_ORDER_SOL = 0.02; // smallest single buy worth the tx fee
const ADD_DELAY_SLOTS = 8;
const MAX_EXPOSURE_SOL = 5.0;
const BUY_SLIPPAGE_BPS = 1500;

// Exits.
const STOP_LOSS = 0.15;
const TRAIL_ARM = 0.08;
const TRAIL_DROP = 0.22;
const TIME_STOP_SLOTS = 600;
const MAX_HOLD_SLOTS = 2500;
const STALE_SLOTS = 200;
const FADE_NET_SOL = -0.4;
const RIDE_RQ_SOL = 70; // near completion: only hard exits apply
const MAX_ENTRIES_PER_COIN = 2;
const COOLDOWN_SLOTS = 500;

// Guardrail pacing: 20 round trips required; aim for 24 over ~54k slots (6h).
const PACE_TARGET = 24;
const PACE_WINDOW_SLOTS = 54_000;
const PROBE_SOL = 0.03;
const PROBE_HOLD_SLOTS = 8;

// Drawdown guard (limit is 50% of the 10 SOL start).
const HALT_ENTRIES_EQUITY_SOL = 6.8;
const HALF_STAKE_EQUITY_SOL = 8.0;

interface Tick {
  slot: number;
  buy: boolean;
  sol: number;
  user: Pubkey;
  price: number;
}

interface Coin {
  mint: Pubkey;
  createdSlot: number | null;
  firstSeenSlot: number;
  creator: Pubkey | null;
  devSold: boolean;
  tape: Tick[];
  lastTradeSlot: number;
  entries: number;
  cooldownUntil: number;
  retryAfter: number;
  complete: boolean;
}

interface Held {
  openedSlot: number;
  invested: bigint; // filled buy quote_lamports, fees included
  txPaid: bigint;
  peakValue: number; // SOL, net of curve fee and one sell tx fee
  lastBuySlot: number;
  lastBuyPrice: number;
  devSoldAtOpen: boolean;
  probe: boolean;
}

const coins = new Map<Pubkey, Coin>();
const held = new Map<Pubkey, Held>();
const selling = new Set<Pubkey>();
const probePending = new Set<Pubkey>();
const boughtMints = new Set<Pubkey>(); // buy filled >= 0.01 SOL
const roundTripped = new Set<Pubkey>();
/** Decision price of a first buy still in flight, by mint. */
const pendingEntryPrice = new Map<Pubkey, number>();
let firstSlot: number | null = null;

function lamports(sol: number): bigint {
  return BigInt(Math.round(sol * SOL));
}

/** Net SOL a sale of the whole position would return at the curve's reserves. */
function sellValueSol(tokens: bigint, vq: bigint, vt: bigint, txFee: bigint): number {
  if (tokens <= 0n || vt <= 0n) return 0;
  const gross = Number((tokens * vq) / (vt + tokens)) / SOL;
  return gross * (1 - CURVE_FEE) - Number(txFee) / SOL;
}

function priceOf(vq: bigint, vt: bigint): number {
  return vt > 0n ? Number(vq) / Number(vt) : 0;
}

function getCoin(mint: Pubkey, slot: number): Coin {
  let c = coins.get(mint);
  if (c === undefined) {
    c = {
      mint,
      createdSlot: null,
      firstSeenSlot: slot,
      creator: null,
      devSold: false,
      tape: [],
      lastTradeSlot: slot,
      entries: 0,
      cooldownUntil: 0,
      retryAfter: 0,
      complete: false,
    };
    coins.set(mint, c);
  }
  return c;
}

/** Fold this batch's events into the tapes; returns mints that traded. */
function readEvents(batch: Batch): Set<Pubkey> {
  const touched = new Set<Pubkey>();
  for (const e of batch.events) {
    if (firstSlot === null) firstSlot = e.slot;
    if (e.event === 'CreateEvent') {
      const c = getCoin(e.mint, e.slot);
      c.createdSlot = e.slot;
      c.creator = e.creator;
    } else if (e.event === 'TradeEvent') {
      const c = getCoin(e.mint, e.slot);
      const vq = BigInt(e.virtual_quote_reserves);
      const vt = BigInt(e.virtual_token_reserves);
      c.tape.push({
        slot: e.slot,
        buy: e.is_buy,
        sol: Number(BigInt(e.sol_amount)) / SOL,
        user: e.user,
        price: priceOf(vq, vt),
      });
      c.lastTradeSlot = e.slot;
      if (!e.is_buy && c.creator !== null && e.user === c.creator) c.devSold = true;
      // Keep a little more than the widest window we read.
      const cutoff = e.slot - 80;
      let drop = 0;
      while (drop < c.tape.length && c.tape[drop]!.slot <= cutoff) drop++;
      if (drop > 0) c.tape.splice(0, drop);
      touched.add(e.mint);
    } else {
      const c = getCoin(e.mint, e.slot);
      c.complete = true;
    }
  }
  return touched;
}

interface WindowStats {
  buySol: number;
  sellSol: number;
  net: number;
  buys: number;
  buyers: number;
  maxBuyerShare: number;
  maxSellSol: number;
  priceStart: number;
  priceHigh: number;
  netNewer: number; // net flow in the newer half of the window
  oldestSlot: number;
}

function windowStats(c: Coin, now: number, window: number): WindowStats {
  const from = now - window;
  const half = now - window / 2;
  let buySol = 0;
  let sellSol = 0;
  let buys = 0;
  let maxSellSol = 0;
  let priceStart = 0;
  let priceHigh = 0;
  let netNewer = 0;
  let oldestSlot = now;
  const byBuyer = new Map<Pubkey, number>();
  for (const t of c.tape) {
    if (t.slot <= from) continue;
    if (priceStart === 0) {
      priceStart = t.price;
      oldestSlot = t.slot;
    }
    if (t.price > priceHigh) priceHigh = t.price;
    if (t.buy) {
      buySol += t.sol;
      buys++;
      byBuyer.set(t.user, (byBuyer.get(t.user) ?? 0) + t.sol);
      if (t.slot > half) netNewer += t.sol;
    } else {
      sellSol += t.sol;
      if (t.sol > maxSellSol) maxSellSol = t.sol;
      if (t.slot > half) netNewer -= t.sol;
    }
  }
  let maxBuyer = 0;
  for (const v of byBuyer.values()) if (v > maxBuyer) maxBuyer = v;
  return {
    buySol,
    sellSol,
    net: buySol - sellSol,
    buys,
    buyers: byBuyer.size,
    maxBuyerShare: buySol > 0 ? maxBuyer / buySol : 1,
    maxSellSol,
    priceStart,
    priceHigh,
    netNewer,
    oldestSlot,
  };
}

function pendingBuyLamports(state: BotState, mint: Pubkey): bigint {
  let sum = 0n;
  for (const p of state.pending.values()) {
    if (p.order.mint === mint && p.order.side === 'buy') sum += BigInt(p.order.quote_lamports);
  }
  return sum;
}

function hasPending(state: BotState, mint: Pubkey, side: 'buy' | 'sell'): boolean {
  for (const p of state.pending.values()) {
    if (p.order.mint === mint && p.order.side === side) return true;
  }
  return false;
}

/** Score a touched coin as a fresh entry; null when it does not qualify. */
function entryScore(state: BotState, c: Coin, now: number): number | null {
  if (c.complete || c.devSold) return null;
  if (c.entries >= MAX_ENTRIES_PER_COIN || now < c.cooldownUntil || now < c.retryAfter) return null;
  if (held.has(c.mint) || selling.has(c.mint) || hasPending(state, c.mint, 'buy')) return null;
  const age = c.createdSlot !== null ? now - c.createdSlot : now - c.firstSeenSlot;
  if (c.createdSlot !== null ? age < MIN_AGE_SLOTS : age < MIN_OBSERVED_SLOTS) return null;
  const curve = state.curves.get(c.mint);
  if (curve === undefined || curve.complete) return null;
  const rq = Number(curve.real_quote_reserves) / SOL;
  if (rq < MIN_RQ_SOL || rq > MAX_RQ_SOL) return null;
  const w = windowStats(c, now, WINDOW);
  if (w.oldestSlot > now - 10) return null; // need some tape history, not one burst
  if (w.net < MIN_NET_SOL || w.buySol < MIN_BUY_SOL) return null;
  if (w.sellSol > MAX_SELL_RATIO * w.buySol) return null;
  if (w.buyers < MIN_BUYERS || w.buys < MIN_BUYS) return null;
  if (w.maxBuyerShare > MAX_BUYER_SHARE) return null;
  if (w.maxSellSol > Math.max(1, 0.25 * rq)) return null;
  if (w.netNewer < 0.3 * w.net) return null; // flow must still be accelerating, not fading
  const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
  if (w.priceStart <= 0 || price <= 0) return null;
  const up = price / w.priceStart - 1;
  if (up < MIN_PRICE_UP || up > MAX_PRICE_UP) return null;
  if (price < NEAR_HIGH * w.priceHigh) return null;
  // Reserve velocity and breadth, discounted for coins already large.
  return (w.net * Math.min(w.buyers, 8)) / 4 / (1 + rq / 40);
}

await runBot({
  onBatch(state, batch) {
    const now = state.slot;
    const touched = readEvents(batch);
    const orders: OrderInput[] = [];
    const orderCap = state.hello.caps.max_orders_per_batch;
    const tx = state.txFeeLamports();

    // --- fills: position bookkeeping -------------------------------------
    for (const f of batch.fills) {
      const c = coins.get(f.mint);
      if (f.client_id.startsWith('_')) {
        // Harness close (complete / flatten / write-off).
        held.delete(f.mint);
        selling.delete(f.mint);
        probePending.delete(f.mint);
        if (boughtMints.has(f.mint)) roundTripped.add(f.mint);
        if (c !== undefined) c.cooldownUntil = now + COOLDOWN_SLOTS;
        continue;
      }
      if (f.side === 'buy') {
        if (f.status === 'filled') {
          if (BigInt(f.quote_lamports) >= lamports(0.01)) boughtMints.add(f.mint);
          let h = held.get(f.mint);
          if (h === undefined) {
            h = {
              openedSlot: f.slot,
              invested: 0n,
              txPaid: 0n,
              peakValue: 0,
              lastBuySlot: f.slot,
              lastBuyPrice: 0,
              devSoldAtOpen: c?.devSold ?? false,
              probe: probePending.has(f.mint),
            };
            held.set(f.mint, h);
            if (c !== undefined && !h.probe) c.entries++;
          }
          h.invested += BigInt(f.quote_lamports);
          h.txPaid += BigInt(f.tx_fee_lamports);
          probePending.delete(f.mint);
        } else {
          // Rejected/failed buy: back off briefly, then it may re-qualify.
          probePending.delete(f.mint);
          if (c !== undefined && !state.positions.has(f.mint)) c.retryAfter = now + 5;
        }
      } else {
        const h = held.get(f.mint);
        if (h !== undefined && f.status !== 'rejected') h.txPaid += BigInt(f.tx_fee_lamports);
        if (f.status === 'filled' && boughtMints.has(f.mint)) roundTripped.add(f.mint);
        if (f.status !== 'filled') selling.delete(f.mint); // retry the exit
      }
    }
    for (const mint of [...selling]) {
      if (!hasPending(state, mint, 'sell') && !state.positions.has(mint)) selling.delete(mint);
    }
    for (const mint of [...held.keys()]) {
      if (!state.positions.has(mint) && !hasPending(state, mint, 'buy') && !hasPending(state, mint, 'sell')) {
        held.delete(mint);
        const c = coins.get(mint);
        if (c !== undefined) c.cooldownUntil = now + COOLDOWN_SLOTS;
      }
    }

    // --- equity / exposure snapshot --------------------------------------
    let equity = Number(state.cash) / SOL;
    let exposure = 0;
    const values = new Map<Pubkey, number>();
    for (const [mint, pos] of state.positions) {
      const curve = state.curves.get(mint);
      const v = curve === undefined ? 0 : sellValueSol(pos.token_amount, curve.virtual_quote_reserves, curve.virtual_token_reserves, tx);
      values.set(mint, v);
      equity += v;
      exposure += Number(pos.cost_lamports) / SOL;
    }
    for (const p of state.pending.values()) {
      if (p.order.side === 'buy') exposure += Number(BigInt(p.order.quote_lamports)) / SOL;
    }
    const stakeSol = equity < HALF_STAKE_EQUITY_SOL ? STAKE_SOL / 2 : STAKE_SOL;
    let free = state.freeCashLamports();

    // --- exits first ------------------------------------------------------
    for (const [mint, pos] of state.positions) {
      if (orders.length >= orderCap) break;
      if (selling.has(mint) || hasPending(state, mint, 'sell')) continue;
      const c = coins.get(mint);
      let h = held.get(mint);
      if (h === undefined) {
        h = {
          openedSlot: now,
          invested: pos.cost_lamports,
          txPaid: tx,
          peakValue: 0,
          lastBuySlot: now,
          lastBuyPrice: 0,
          devSoldAtOpen: c?.devSold ?? false,
          probe: false,
        };
        held.set(mint, h);
      }
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const value = values.get(mint) ?? 0;
      const basis = Number(pos.cost_lamports + h.txPaid) / SOL;
      if (value > h.peakValue) h.peakValue = value;
      const rq = Number(curve.real_quote_reserves) / SOL;
      const riding = rq >= RIDE_RQ_SOL && value > basis;
      const heldSlots = now - h.openedSlot;
      let exit = false;
      if (h.probe && heldSlots >= PROBE_HOLD_SLOTS) exit = true;
      if (basis > 0 && value <= basis * (1 - STOP_LOSS)) exit = true;
      if (basis > 0 && h.peakValue >= basis * (1 + TRAIL_ARM) && value <= h.peakValue * (1 - TRAIL_DROP)) exit = true;
      if (c !== undefined && c.devSold && !h.devSoldAtOpen) exit = true;
      if (!riding) {
        if (heldSlots >= MAX_HOLD_SLOTS) exit = true;
        if (heldSlots >= TIME_STOP_SLOTS && value < basis * 1.05) exit = true;
        if (c !== undefined && now - c.lastTradeSlot >= STALE_SLOTS) exit = true;
        if (c !== undefined && value < basis * 1.03 && windowStats(c, now, 12).net < FADE_NET_SOL) exit = true;
      }
      if (!exit) continue;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
      selling.add(mint);
      free -= tx;
    }

    // --- pyramid adds into strength ---------------------------------------
    for (const [mint, pos] of state.positions) {
      if (orders.length >= orderCap) break;
      const h = held.get(mint);
      const c = coins.get(mint);
      if (h === undefined || c === undefined || h.probe) continue;
      if (selling.has(mint) || hasPending(state, mint, 'buy') || hasPending(state, mint, 'sell')) continue;
      if (now - h.lastBuySlot < ADD_DELAY_SLOTS) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const rq = Number(curve.real_quote_reserves) / SOL;
      if (rq > MAX_RQ_SOL + 10 || c.devSold) continue;
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      if (h.lastBuyPrice > 0 && price < h.lastBuyPrice * 1.01) continue;
      const basis = Number(pos.cost_lamports + h.txPaid) / SOL;
      if ((values.get(mint) ?? 0) < basis) continue; // pyramid only into profit
      if (windowStats(c, now, 15).net <= 0) continue;
      const committed = Number(h.invested + pendingBuyLamports(state, mint)) / SOL;
      const room = stakeSol - committed;
      if (room < MIN_ORDER_SOL) continue;
      const cap = state.maxBuyLamports(mint);
      let amount = lamports(Math.min(ADD_BUY_SOL, room));
      if (amount > cap) amount = cap;
      if (amount < lamports(MIN_ORDER_SOL)) continue;
      if (exposure + Number(amount) / SOL > MAX_EXPOSURE_SOL) continue;
      if (free < amount + tx) continue;
      orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
      free -= amount + tx;
      exposure += Number(amount) / SOL;
      h.lastBuySlot = now;
      h.lastBuyPrice = price;
    }

    // --- fresh entries ------------------------------------------------------
    let slots = state.hello.caps.max_open_positions - state.committedPositionCount();
    if (equity >= HALT_ENTRIES_EQUITY_SOL && slots > 0 && orders.length < orderCap) {
      const candidates: { c: Coin; score: number }[] = [];
      for (const mint of touched) {
        const c = coins.get(mint);
        if (c === undefined) continue;
        const score = entryScore(state, c, now);
        if (score !== null) candidates.push({ c, score });
      }
      candidates.sort((a, b) => b.score - a.score || (a.c.mint < b.c.mint ? -1 : 1));
      for (const { c } of candidates) {
        if (slots <= 0 || orders.length >= orderCap) break;
        const curve = state.curves.get(c.mint);
        if (curve === undefined) continue;
        const cap = state.maxBuyLamports(c.mint);
        let amount = lamports(Math.min(FIRST_BUY_SOL, stakeSol));
        if (amount > cap) amount = cap;
        if (amount < lamports(MIN_ORDER_SOL)) continue;
        if (exposure + Number(amount) / SOL > MAX_EXPOSURE_SOL) continue;
        if (free < amount + tx) continue;
        orders.push({ side: 'buy', mint: c.mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
        free -= amount + tx;
        exposure += Number(amount) / SOL;
        slots--;
        // Seed the held record's last-buy marks once the fill lands.
        const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
        pendingEntryPrice.set(c.mint, price);
      }
    }

    // --- guardrail pacing probes -------------------------------------------
    if (firstSlot !== null && slots > 0 && orders.length < orderCap && probePending.size === 0) {
      const elapsed = now - firstSlot;
      const due = Math.min(PACE_TARGET, (PACE_TARGET * elapsed) / PACE_WINDOW_SLOTS);
      let have = roundTripped.size;
      for (const mint of held.keys()) if (!roundTripped.has(mint)) have++;
      const anyProbe = [...held.values()].some((h) => h.probe);
      if (!anyProbe && have < due - 1) {
        for (const mint of touched) {
          const c = coins.get(mint);
          if (c === undefined || c.complete || held.has(mint) || selling.has(mint)) continue;
          if (hasPending(state, mint, 'buy') || orders.some((o) => o.mint === mint)) continue;
          const curve = state.curves.get(mint);
          if (curve === undefined || curve.complete) continue;
          const rq = Number(curve.real_quote_reserves) / SOL;
          if (rq < 6 || rq > 60) continue;
          if (windowStats(c, now, 15).net <= 0) continue;
          const cap = state.maxBuyLamports(mint);
          let amount = lamports(PROBE_SOL);
          if (amount > cap) amount = cap;
          if (amount < lamports(0.015) || free < amount + tx) continue;
          orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
          probePending.add(mint);
          break;
        }
      }
    }

    // Apply seeded entry prices to freshly filled positions.
    for (const [mint, price] of pendingEntryPrice) {
      const h = held.get(mint);
      if (h !== undefined && h.lastBuyPrice === 0) {
        h.lastBuyPrice = price;
        pendingEntryPrice.delete(mint);
      }
    }

    return orders;
  },
});
