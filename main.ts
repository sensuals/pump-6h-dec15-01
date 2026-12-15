// Broad-demand ladder for the pump.fun replay.
//
// Idea in one line: most fresh curves die, so only pay fees when many
// different buyers are already pushing the same young curve one way, risk a
// small probe first, then let a position that keeps proving itself earn
// bigger adds while staged harvests bank part of every real winner.
//
// Deterministic: no clock, no randomness, no network. All decisions come
// from the event stream and the account state the harness reports.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// ---- tuning knobs (kept together so sweeps edit one place) ----
const P = {
  // probe entry on a young curve
  maxAgeSlots: 160, // only young curves
  minBuyers: 9, // distinct buyers seen
  minBuyShare: 0.86, // buy volume / total volume
  minReserveSol: 1.2, // real SOL reserve floor (someone real is in)
  maxReserveSol: 26, // above this the easy move already happened
  probeSol: 0.07, // first risk per coin
  minProbeSol: 0.02,
  // adds into a proven winner
  addAtGain: 0.45, // position up this much before first add
  addStepGain: 0.55, // each further add needs this much more gain
  maxAdds: 5,
  addSol: 0.12,
  // exits
  stopLoss: -0.28,
  timeStopSlots: 1600,
  timeStopMinGain: 0.08,
  trailArmGain: 0.55, // trailing stop arms after this gain
  trailDrop: 0.38, // sell when price falls this far from peak
  harvest: [
    [0.7, 0.35],
    [1.6, 0.4],
    [3.2, 0.5],
    [6.0, 0.6],
  ] as [number, number][], // [gain, fraction of remaining to sell]
  // pacing: the guardrail wants round trips on at least 20 coins, so if
  // entries run far behind the clock, loosen the buyer gate a little.
  paceSlotsPerCoin: 2200,
  // equity brake
  brakeDrawdown: 0.22,
  haltDrawdown: 0.4,
};

interface MintInfo {
  createdSlot: number;
  buyers: Set<string>;
  buyVol: number;
  sellVol: number;
  trades: number;
  lastPrice: number;
  recentBuyVol: number;
  recentSellVol: number;
  recentTrades: number;
}

interface PosInfo {
  entrySlot: number;
  adds: number;
  peakPrice: number;
  harvestStage: number;
  lastAddGain: number;
}

const mints = new Map<string, MintInfo>();
const positions = new Map<string, PosInfo>();
const pending = new Set<string>();
const tradedCoins = new Set<string>();
let startSlot = -1;
let peakEquity = 10;
let orderSeq = 0;

function priceOf(state: BotState, mint: string): number {
  const c = state.curves.get(mint);
  if (!c || c.virtual_token_reserves === 0n) return 0;
  return Number(c.virtual_quote_reserves) / Number(c.virtual_token_reserves);
}

function reserveSol(state: BotState, mint: string): number {
  const c = state.curves.get(mint);
  return c ? Number(c.real_quote_reserves) / SOL : 0;
}

function equitySol(state: BotState): number {
  let eq = Number(state.cash) / SOL;
  for (const [mint, hold] of state.positions) {
    eq += (priceOf(state, mint) * Number(hold.token_amount)) / SOL;
  }
  return eq;
}

function ingest(batch: Batch): void {
  for (const f of batch.fills) {
    pending.delete(f.mint);
    if (f.status === 'filled' && f.side === 'buy') tradedCoins.add(f.mint);
  }
  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      if (!mints.has(e.mint)) {
        mints.set(e.mint, {
          createdSlot: e.slot,
          buyers: new Set(),
          buyVol: 0,
          sellVol: 0,
          trades: 0,
          lastPrice: 0,
          recentBuyVol: 0,
          recentSellVol: 0,
          recentTrades: 0,
        });
      }
    } else if (e.event === 'TradeEvent') {
      let info = mints.get(e.mint);
      if (!info) {
        info = {
          createdSlot: e.slot,
          buyers: new Set(),
          buyVol: 0,
          sellVol: 0,
          trades: 0,
          lastPrice: 0,
          recentBuyVol: 0,
          recentSellVol: 0,
          recentTrades: 0,
        };
        mints.set(e.mint, info);
      }
      const vol = Number(e.quote_amount) / SOL;
      info.trades += 1;
      info.recentTrades += 1;
      if (e.is_buy) {
        info.buyers.add(e.user);
        info.buyVol += vol;
        info.recentBuyVol += vol;
      } else {
        info.sellVol += vol;
        info.recentSellVol += vol;
      }
      const vt = Number(e.virtual_token_reserves);
      if (vt > 0) info.lastPrice = Number(e.virtual_quote_reserves) / vt;
    }
  }
}

function decayRecent(): void {
  // Recent flow is a leaky bucket: old flow fades so adds need fresh demand.
  for (const info of mints.values()) {
    info.recentBuyVol *= 0.92;
    info.recentSellVol *= 0.92;
    info.recentTrades *= 0.92;
  }
}

function sellOrder(mint: string, tokens: bigint, tag: string): OrderInput {
  orderSeq += 1;
  return {
    side: 'sell',
    mint,
    token_amount: tokens,
    max_slippage_bps: 2500,
    client_id: `${tag}${orderSeq}`,
  };
}

function buyOrder(mint: string, sol: number, tag: string): OrderInput {
  orderSeq += 1;
  return {
    side: 'buy',
    mint,
    quote_lamports: BigInt(Math.floor(sol * SOL)),
    max_slippage_bps: 1800,
    client_id: `${tag}${orderSeq}`,
  };
}

function managePositions(state: BotState, batch: Batch, orders: OrderInput[]): void {
  for (const [mint, hold] of state.positions) {
    if (pending.has(mint)) continue;
    let pos = positions.get(mint);
    const price = priceOf(state, mint);
    if (price <= 0 || hold.token_amount === 0n) continue;
    if (!pos) {
      pos = { entrySlot: batch.slot, adds: 0, peakPrice: price, harvestStage: 0, lastAddGain: 0 };
      positions.set(mint, pos);
    }
    if (price > pos.peakPrice) pos.peakPrice = price;
    const costPrice = Number(hold.cost_lamports) / Number(hold.token_amount);
    const gain = costPrice > 0 ? price / costPrice - 1 : 0;
    const age = batch.slot - pos.entrySlot;

    const exitAll = (tag: string) => {
      orders.push(sellOrder(mint, hold.token_amount, tag));
      pending.add(mint);
      positions.delete(mint);
    };

    if (gain <= P.stopLoss) { exitAll('sl'); continue; }
    if (gain >= P.trailArmGain && price <= pos.peakPrice * (1 - P.trailDrop)) {
      exitAll('tr'); continue;
    }
    if (age >= P.timeStopSlots && gain < P.timeStopMinGain) { exitAll('ts'); continue; }

    // Staged harvest: bank part of a winner, keep a runner stub.
    let harvested = false;
    while (pos.harvestStage < P.harvest.length && gain >= P.harvest[pos.harvestStage][0]) {
      const frac = P.harvest[pos.harvestStage][1];
      pos.harvestStage += 1;
      const tokens = (hold.token_amount * BigInt(Math.floor(frac * 1000))) / 1000n;
      if (tokens > 0n && tokens < hold.token_amount) {
        orders.push(sellOrder(mint, tokens, 'hv'));
        pending.add(mint);
        harvested = true;
      }
      break; // one harvest step per batch
    }
    if (harvested) continue;

    // Pyramid add: only into strength with fresh broad demand behind it.
    const info = mints.get(mint);
    const recentTotal = info ? info.recentBuyVol + info.recentSellVol : 0;
    const recentShare = recentTotal > 0 && info ? info.recentBuyVol / recentTotal : 0;
    const nextAddGain = P.addAtGain + pos.adds * P.addStepGain;
    if (
      pos.adds < P.maxAdds &&
      gain >= nextAddGain &&
      gain > pos.lastAddGain &&
      recentShare >= 0.8 &&
      reserveSol(state, mint) <= 78
    ) {
      const capSol = Number(state.maxBuyLamports(mint)) / SOL;
      const size = Math.min(P.addSol * (1 + pos.adds * 0.6), capSol * 0.95);
      const free = Number(state.freeCashLamports()) / SOL;
      if (size >= P.minProbeSol && size < free * 0.5) {
        orders.push(buyOrder(mint, size, 'ad'));
        pending.add(mint);
        pos.adds += 1;
        pos.lastAddGain = gain;
      }
    }
  }
  // Forget positions the harness already closed.
  for (const mint of [...positions.keys()]) {
    if (!state.positions.has(mint) && !pending.has(mint)) positions.delete(mint);
  }
}

function findEntries(state: BotState, batch: Batch, orders: OrderInput[]): void {
  const eq = equitySol(state);
  if (eq > peakEquity) peakEquity = eq;
  const drawdown = peakEquity > 0 ? 1 - eq / peakEquity : 0;
  if (drawdown >= P.haltDrawdown) return;
  const sizeScale = drawdown >= P.brakeDrawdown ? 0.5 : 1;

  const elapsed = startSlot >= 0 ? batch.slot - startSlot : 0;
  const behindPace = tradedCoins.size < elapsed / P.paceSlotsPerCoin;
  const minBuyers = behindPace ? Math.max(5, P.minBuyers - 3) : P.minBuyers;
  const minShare = behindPace ? 0.8 : P.minBuyShare;

  const room = state.hello.caps.max_open_positions - state.committedPositionCount();
  if (room <= 0) return;

  // Rank candidates by breadth of demand, strongest first.
  const candidates: { mint: string; score: number; info: MintInfo }[] = [];
  for (const [mint, info] of mints) {
    if (state.positions.has(mint) || pending.has(mint) || tradedCoins.has(mint)) continue;
    const age = batch.slot - info.createdSlot;
    if (age < 2 || age > P.maxAgeSlots) continue;
    if (info.buyers.size < minBuyers) continue;
    const total = info.buyVol + info.sellVol;
    if (total <= 0 || info.buyVol / total < minShare) continue;
    const reserve = reserveSol(state, mint);
    if (reserve < P.minReserveSol || reserve > P.maxReserveSol) continue;
    const score = info.buyers.size * (info.buyVol / total) + Math.min(reserve, 10) * 0.3;
    candidates.push({ mint, score, info });
  }
  candidates.sort((a, b) => b.score - a.score);

  let opened = 0;
  for (const cand of candidates) {
    if (opened >= room || orders.length >= 12) break;
    const capSol = Number(state.maxBuyLamports(cand.mint)) / SOL;
    const size = Math.min(P.probeSol * sizeScale, capSol * 0.95);
    const free = Number(state.freeCashLamports()) / SOL;
    if (size < P.minProbeSol || size >= free * 0.4) continue;
    orders.push(buyOrder(cand.mint, size, 'pb'));
    pending.add(cand.mint);
    positions.set(cand.mint, {
      entrySlot: batch.slot,
      adds: 0,
      peakPrice: priceOf(state, cand.mint),
      harvestStage: 0,
      lastAddGain: 0,
    });
    opened += 1;
  }
}

await runBot({
  onBatch(state, batch) {
    if (startSlot < 0) startSlot = batch.slot;
    ingest(batch);
    const orders: OrderInput[] = [];
    managePositions(state, batch, orders);
    if (orders.length < 12) findEntries(state, batch, orders);
    decayRecent();
    return orders.slice(0, state.hello.caps.max_orders_per_batch);
  },
});
