// Pump.fun Paper Sprint bot — pumpfun-replay/v2 (agent-fun/replay/v2).
//
// Reads the harness stream on stdin (newline-delimited JSON: one "hello",
// then "batch" messages, then "done") and answers every batch with one
// "reply" carrying its "orders" for that batch, echoing the batch "seq".
// No network, no secrets, no dependencies. Fully deterministic: no clock,
// no randomness, no iteration over unordered state (every candidate list is
// sorted with a mint tie-break), so two runs produce byte-identical replies.
//
// Strategy — two tiers, found by offline backtest on the kit's dev window
// with a slot-accurate replay (fills at decision slot + 2, the 1% reserve
// size cap, curve + tx fees). The naive approaches all lose on this data:
// momentum after many trades scores about -10 SOL (by trade 8+ a pump.fun
// coin has usually already peaked) and sniping every coin's first trades
// scores about -1 SOL (three quarters of coins never spike at all).
//
//   Tier A — "steady explosion" (the money leg). A mint becomes a
//   candidate on the first trade, within its first 20 trades, where the
//   price is already +200% over its birth price AND was already +100%
//   three trades earlier AND the last three trade prices rose
//   monotonically — a sustained climb with real buyers behind it, not a
//   one-trade whale spike. One buy per mint ever, 0.2 SOL, capped at 1%
//   of the mint's real SOL reserves, skipped below the 0.01 SOL
//   round-trip minimum. Exit: take-profit +200% vs the fill price,
//   stop-loss -20%, trailing exit -20% from the peak held, or 8,400
//   slots (~30 min) after entry. The harness also closes a position at
//   curve completion (often the best price of the coin's life) and
//   flattens leftovers at the end of the window.
//
//   Tier B — "breadth insurance" (the guardrail leg). The competition
//   requires a >= 0.01 SOL round trip on at least 20 distinct coins, but
//   tier A only fires on ~15 coins in a 6-hour window, so an entry of
//   tier A alone would rank below every compliant entry. Tier B buys a
//   mint's very first trade (if a buy) for the 0.01 SOL minimum and exits
//   almost at once (take-profit +5%, stop-loss -3%, trailing -3%,
//   70 slots), at most 2 open at a time so it never crowds tier A out.
//   It only switches on late: once 75,000 slots (~4.5 h) have passed
//   since the first batch and fewer than 15 distinct coins have been
//   traded, and it switches off again once 30 distinct coins are
//   reached or 40,000 slots later, whichever comes first. On the dev
//   window it fires once and adds ~23 cheap coins; on a quiet final
//   window it is what keeps the entry compliant.
//
//   Slippage is left wide open (10_000 bps), like the house equal-weight
//   baseline, so a fast-moving fill is never refused for the price
//   moving in the 2-slot latency.
//
// All state is rebuilt from the stream itself: fills and the account
// snapshot in each batch are authoritative, so the bot never drifts from
// what the harness actually executed. Buys in flight are tracked by
// client id and count against the position cap and the cash until their
// fill, rejection or failure is reported, so the bot never over-commits.

import * as readline from "node:readline";

// ---- Tunables (plain numbers; everything deterministic) ----
// Tier A — steady explosion.
const A_TARGET_BUY_LAMPORTS = 200_000_000n; // 0.2 SOL per buy
const A_MIN_MULT = 2.0; // price vs birth price at trigger
const A_STEADY_MULT = 1.0; // price vs birth price 3 trades earlier
const A_MAX_TRADE_INDEX = 19; // 0-based: within the first 20 trades
const A_TAKE_PROFIT = 2.0; // sell at +200% vs entry
const A_STOP_LOSS = 0.2; // sell at -20% vs entry
const A_TRAIL_DROP = 0.2; // sell if price falls 20% from the peak held
const A_MAX_HOLD_SLOTS = 8400; // ~30 min at 0.214 s/slot (dev measured)
// Tier B — breadth insurance.
const B_TARGET_BUY_LAMPORTS = 10_000_000n; // 0.01 SOL, the round-trip minimum
const B_TAKE_PROFIT = 0.05; // sell at +5% vs entry
const B_STOP_LOSS = 0.03; // sell at -3% vs entry
const B_TRAIL_DROP = 0.03; // sell if price falls 3% from the peak held
const B_MAX_HOLD_SLOTS = 70; // ~15 s
const B_MAX_OPEN = 2; // tier B positions at once (tier A keeps the rest)
const B_ARM_AFTER_SLOTS = 75000; // ~4.5 h after the first batch
const B_ARM_NEED = 15; // arm only if fewer distinct coins traded by then
const B_TARGET_DISTINCT = 30; // switch off once this many distinct reached
const B_BURST_SLOTS = 40000; // hard cap on the burst length in slots

const MIN_BUY_LAMPORTS = 10_000_000n; // 0.01 SOL round-trip minimum
const MAX_SLIPPAGE_BPS = 10_000; // wide open, like the house baseline

// ---- Types for the wire messages (subset of protocol.schema.json) ----
type Hello = {
  type: "hello";
  capital: { lamports: string };
  caps: {
    max_open_positions: number;
    max_order_bps_of_real_reserve: number;
    max_orders_per_batch: number;
  };
  fees: { base_fee_lamports: string; priority_fee_lamports: string };
};

type TradeEvent = {
  event: "TradeEvent";
  mint: string;
  sol_amount: string;
  is_buy: boolean;
  virtual_sol_reserves: string;
  virtual_token_reserves: string;
  real_sol_reserves: string;
};

type CreateEvent = {
  event: "CreateEvent";
  mint: string;
  virtual_sol_reserves: string;
  virtual_token_reserves: string;
};

type Batch = {
  type: "batch";
  seq: number;
  slot: number;
  events: Array<TradeEvent | CreateEvent | Record<string, unknown>>;
  marks?: Array<{
    mint: string;
    virtual_token_reserves: string;
    virtual_quote_reserves: string;
    real_quote_reserves: string;
  }>;
  fills?: Array<{
    client_id: string;
    mint: string;
    side: "buy" | "sell";
    status: "filled" | "rejected" | "failed";
    quote_lamports: string;
    token_amount: string;
  }>;
  account?: {
    cash_lamports: string;
    positions: Array<{ mint: string; token_amount: string; cost_lamports: string }>;
  };
};

type Order =
  | {
      side: "buy";
      client_id: string;
      mint: string;
      quote_lamports: string;
      max_slippage_bps: number;
    }
  | {
      side: "sell";
      client_id: string;
      mint: string;
      token_amount: string;
      max_slippage_bps: number;
    };

// ---- Per-mint market state ----
type MintState = {
  trades: number; // TradeEvents seen
  birthPrice: number; // CreateEvent price (0 until seen)
  prices: number[]; // last up-to-4 TRADE prices, oldest first (entry triggers)
  lastPrice: number; // latest price from trades or marks (exits)
  realSolReserves: bigint;
  completed: boolean;
  entered: boolean; // a buy was already decided for this mint, once only
};

type Position = {
  mint: string;
  tokens: bigint;
  costLamports: bigint;
  entryPrice: number; // fill price (provisional: decision price until fill)
  peakPrice: number;
  entrySlot: number;
  tier: number; // 0 = A, 1 = B
};

const mints = new Map<string, MintState>();
const positions = new Map<string, Position>();
// Buys sent but not yet resolved: client_id -> { mint, size, fee, tier }.
const inFlightBuys = new Map<
  string,
  { mint: string; size: bigint; fee: bigint; tier: number }
>();

let capitalLamports = 0n;
let cashLamports = 0n;
let txFeeLamports = 105_000n;
let maxOpenPositions = 5;
let maxOrderBps = 100;
let maxOrdersPerBatch = 16;
let orderCounter = 0;

// Breadth-insurance (tier B) arming state.
let firstSlot = -1;
let distinctTraded = 0;
let bArmed = false;
let bUntilSlot = 0;

function priceOf(virtualSol: string, virtualTokens: string): number {
  const sol = Number(virtualSol);
  const tok = Number(virtualTokens);
  if (!tok || !sol) return 0;
  return sol / tok;
}

function mintState(mint: string): MintState {
  let s = mints.get(mint);
  if (!s) {
    s = {
      trades: 0,
      birthPrice: 0,
      prices: [],
      lastPrice: 0,
      realSolReserves: 0n,
      completed: false,
      entered: false,
    };
    mints.set(mint, s);
  }
  return s;
}

function reservedCash(): bigint {
  let r = 0n;
  for (const b of inFlightBuys.values()) r += b.size + b.fee;
  return r;
}

function openCount(): number {
  return positions.size + inFlightBuys.size;
}

function openBCount(): number {
  let n = 0;
  for (const p of positions.values()) if (p.tier === 1) n += 1;
  for (const b of inFlightBuys.values()) if (b.tier === 1) n += 1;
  return n;
}

function tierExits(tier: number): {
  tp: number;
  sl: number;
  trail: number;
  hold: number;
} {
  return tier === 0
    ? { tp: A_TAKE_PROFIT, sl: A_STOP_LOSS, trail: A_TRAIL_DROP, hold: A_MAX_HOLD_SLOTS }
    : { tp: B_TAKE_PROFIT, sl: B_STOP_LOSS, trail: B_TRAIL_DROP, hold: B_MAX_HOLD_SLOTS };
}

function applyFills(batch: Batch): void {
  for (const f of batch.fills ?? []) {
    const inflight = inFlightBuys.get(f.client_id);
    if (inflight) {
      inFlightBuys.delete(f.client_id);
      if (f.status !== "filled") continue; // rejected/failed: cash was never spent
    }
    if (f.status !== "filled") continue;
    const pos = positions.get(f.mint);
    if (f.side === "buy") {
      const tokens = BigInt(f.token_amount);
      const quote = BigInt(f.quote_lamports);
      const fillPrice = tokens > 0n ? Number(quote) / Number(tokens) : 0;
      if (pos) {
        // Weighted-average entry price across fills (normally a single fill).
        const oldTokens = pos.tokens;
        const newTokens = oldTokens + tokens;
        if (newTokens > 0n && pos.entryPrice > 0 && fillPrice > 0) {
          pos.entryPrice =
            (pos.entryPrice * Number(oldTokens) + fillPrice * Number(tokens)) /
            Number(newTokens);
        } else if (fillPrice > 0) {
          pos.entryPrice = fillPrice;
        }
        if (fillPrice > pos.peakPrice) pos.peakPrice = fillPrice;
        pos.tokens = newTokens;
        pos.costLamports += quote;
      } else {
        const s = mintState(f.mint);
        const last = s.lastPrice;
        positions.set(f.mint, {
          mint: f.mint,
          tokens,
          costLamports: quote,
          entryPrice: fillPrice > 0 ? fillPrice : last,
          peakPrice: fillPrice > 0 ? fillPrice : last,
          entrySlot: batch.slot,
          tier: inflight ? inflight.tier : 0,
        });
      }
    } else if (pos) {
      pos.tokens -= BigInt(f.token_amount);
      if (pos.tokens <= 0n) positions.delete(f.mint);
    }
  }
}

function reconcileAccount(batch: Batch): void {
  if (!batch.account) return;
  cashLamports = BigInt(batch.account.cash_lamports);
  const seen = new Set<string>();
  for (const p of batch.account.positions) {
    seen.add(p.mint);
    const tokens = BigInt(p.token_amount);
    if (tokens <= 0n) continue;
    const pos = positions.get(p.mint);
    if (pos) {
      pos.tokens = tokens;
      pos.costLamports = BigInt(p.cost_lamports);
    } else {
      const s = mintState(p.mint);
      const last = s.lastPrice;
      positions.set(p.mint, {
        mint: p.mint,
        tokens,
        costLamports: BigInt(p.cost_lamports),
        entryPrice: last,
        peakPrice: last,
        entrySlot: batch.slot,
        tier: 0,
      });
    }
  }
  for (const mint of [...positions.keys()]) {
    if (!seen.has(mint)) positions.delete(mint);
  }
}

type Candidate = { mint: string; tier: number };

// Decide the orders for one batch. Exits first, then entries. A candidate
// of tier A is always tried before tier B for the same mint.
function decide(batch: Batch, candidates: Candidate[]): Order[] {
  const orders: Order[] = [];
  const push = (o: Order): boolean => {
    if (orders.length >= maxOrdersPerBatch) return false;
    orders.push(o);
    return true;
  };

  // Exits: scan held positions against the latest price, per-tier rules.
  for (const pos of [...positions.values()]) {
    const s = mints.get(pos.mint);
    const price = s?.lastPrice ?? 0;
    if (!price || pos.tokens <= 0n) continue;
    if (price > pos.peakPrice) pos.peakPrice = price;
    const ex = tierExits(pos.tier);
    const ret = pos.entryPrice ? price / pos.entryPrice - 1 : 0;
    const fromPeak = pos.peakPrice ? price / pos.peakPrice - 1 : 0;
    const ageSlots = batch.slot - pos.entrySlot;
    if (
      ret >= ex.tp ||
      ret <= -ex.sl ||
      fromPeak <= -ex.trail ||
      ageSlots >= ex.hold
    ) {
      if (
        push({
          side: "sell",
          client_id: `s-${batch.seq}-${orderCounter++}`,
          mint: pos.mint,
          token_amount: pos.tokens.toString(),
          max_slippage_bps: MAX_SLIPPAGE_BPS,
        })
      ) {
        // Assume the sell goes through so we do not re-order it next
        // batch; the fills/account in the next batch correct this.
        positions.delete(pos.mint);
      }
    }
  }

  // Tier B arming: late in the window, only if the distinct-mint pace is
  // behind what the 20-coin guardrail needs. One burst per run.
  if (firstSlot >= 0 && !bArmed && batch.slot - firstSlot >= B_ARM_AFTER_SLOTS) {
    if (distinctTraded < B_ARM_NEED) {
      bArmed = true;
      bUntilSlot = batch.slot + B_BURST_SLOTS;
    } else {
      // Pace is fine: never arm again. Mark armed so we stop checking.
      bArmed = true;
      bUntilSlot = batch.slot; // already over: B stays off
    }
  }
  const bOn = bArmed && batch.slot < bUntilSlot && distinctTraded < B_TARGET_DISTINCT;

  // Entries, tier A first (candidates are already in that order per mint,
  // and sorted deterministically by mint within each tier below).
  const freeCash = cashLamports - reservedCash();
  if (openCount() < maxOpenPositions && freeCash > txFeeLamports) {
    let cashLeft = freeCash;
    const sorted = [...candidates].sort(
      (a, b) => a.tier - b.tier || (a.mint < b.mint ? -1 : a.mint > b.mint ? 1 : 0),
    );
    for (const cand of sorted) {
      if (openCount() >= maxOpenPositions) break;
      if (orders.length >= maxOrdersPerBatch) break;
      const s = mints.get(cand.mint);
      if (!s || s.completed || s.entered) continue;
      if (positions.has(cand.mint)) continue;
      if ([...inFlightBuys.values()].some((b) => b.mint === cand.mint)) continue;
      if (cand.tier === 1) {
        if (!bOn) continue;
        if (openBCount() >= B_MAX_OPEN) continue;
      }
      const target = cand.tier === 0 ? A_TARGET_BUY_LAMPORTS : B_TARGET_BUY_LAMPORTS;
      const reserveCap = (s.realSolReserves * BigInt(maxOrderBps)) / 10_000n;
      let size = target;
      if (reserveCap > 0n && reserveCap < size) size = reserveCap;
      if (size > cashLeft - txFeeLamports) size = cashLeft - txFeeLamports;
      if (size < MIN_BUY_LAMPORTS) continue;
      const clientId = `b-${batch.seq}-${orderCounter++}`;
      if (
        push({
          side: "buy",
          client_id: clientId,
          mint: cand.mint,
          quote_lamports: size.toString(),
          max_slippage_bps: MAX_SLIPPAGE_BPS,
        })
      ) {
        s.entered = true;
        distinctTraded += 1;
        cashLeft -= size + txFeeLamports;
        inFlightBuys.set(clientId, { mint: cand.mint, size, fee: txFeeLamports, tier: cand.tier });
        // Provisional position so the exit logic sees the coin at once;
        // the fill corrects tokens and entry price, reconcile corrects
        // cash. It is removed again if the buy is rejected or fails.
        const last = s.lastPrice;
        positions.set(cand.mint, {
          mint: cand.mint,
          tokens: 0n,
          costLamports: size,
          entryPrice: last,
          peakPrice: last,
          entrySlot: batch.slot,
          tier: cand.tier,
        });
      }
    }
  }
  return orders;
}

function handleBatch(batch: Batch): void {
  if (firstSlot < 0) firstSlot = batch.slot;
  // Process events in order, collecting entry candidates.
  const candidates: Candidate[] = [];
  for (const ev of batch.events ?? []) {
    if (ev.event === "TradeEvent") {
      const t = ev as TradeEvent;
      const s = mintState(t.mint);
      s.trades += 1;
      s.realSolReserves = BigInt(t.real_sol_reserves);
      const p = priceOf(t.virtual_sol_reserves, t.virtual_token_reserves);
      if (p > 0) {
        s.lastPrice = p;
        s.prices.push(p);
        if (s.prices.length > 4) s.prices.shift();
      }
      if (s.entered || s.completed || s.birthPrice <= 0) continue;
      const idx = s.trades - 1; // 0-based trade index
      // Tier B: the very first trade, if a buy.
      if (idx === 0 && t.is_buy) {
        candidates.push({ mint: t.mint, tier: 1 });
        continue;
      }
      // Tier A: steady explosion within the first 20 trades.
      if (idx < 3 || idx > A_MAX_TRADE_INDEX || !t.is_buy) continue;
      if (s.prices.length < 4) continue;
      const now = s.prices[3];
      const threeAgo = s.prices[0];
      const prev = s.prices[2];
      const prev2 = s.prices[1];
      if (now / s.birthPrice - 1 < A_MIN_MULT) continue;
      if (threeAgo / s.birthPrice - 1 < A_STEADY_MULT) continue;
      if (!(now >= prev && prev >= prev2)) continue;
      candidates.push({ mint: t.mint, tier: 0 });
    } else if (ev.event === "CreateEvent") {
      const c = ev as CreateEvent;
      const s = mintState(c.mint);
      const p = priceOf(c.virtual_sol_reserves, c.virtual_token_reserves);
      if (p > 0 && s.birthPrice <= 0) s.birthPrice = p;
    } else if (ev.event === "CompleteEvent") {
      const m = (ev as { mint?: string }).mint;
      if (m) mintState(m).completed = true;
    }
  }
  for (const m of batch.marks ?? []) {
    const s = mintState(m.mint);
    const p = priceOf(m.virtual_quote_reserves, m.virtual_token_reserves);
    // Marks refresh the latest price for exits, but are not trades: they
    // must not enter the 4-price entry-trigger window.
    if (p > 0) s.lastPrice = p;
    if (m.real_quote_reserves) s.realSolReserves = BigInt(m.real_quote_reserves);
  }
  applyFills(batch);
  reconcileAccount(batch);
  const orders = decide(batch, candidates);
  process.stdout.write(JSON.stringify({ type: "reply", seq: batch.seq, orders }) + "\n");
}

async function main(): Promise<void> {
  const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  for await (const line of rl) {
    if (!line.trim()) continue;
    let msg: { type?: string };
    try {
      msg = JSON.parse(line) as { type?: string };
    } catch {
      continue;
    }
    if (msg.type === "hello") {
      const h = msg as unknown as Hello;
      capitalLamports = BigInt(h.capital.lamports);
      cashLamports = capitalLamports;
      maxOpenPositions = h.caps.max_open_positions;
      maxOrderBps = h.caps.max_order_bps_of_real_reserve;
      maxOrdersPerBatch = h.caps.max_orders_per_batch;
      if (h.fees) {
        txFeeLamports =
          BigInt(h.fees.base_fee_lamports) + BigInt(h.fees.priority_fee_lamports);
      }
    } else if (msg.type === "batch") {
      handleBatch(msg as unknown as Batch);
    } else if (msg.type === "done") {
      break;
    }
  }
}

main().catch(() => process.exit(1));
