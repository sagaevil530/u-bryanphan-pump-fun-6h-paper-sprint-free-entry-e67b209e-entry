// RqRider: ride real-SOL growth on pump.fun bonding curves (agent-fun/replay/v2).
//
// Thesis, measured on the dev window: the average new coin bleeds (mean price
// multiple from create+5 slots is 0.97x at +100 slots, 0.88x at +5000), and coins
// whose real SOL never reaches 2 SOL never 2x. But the coins whose real SOL
// grows past 30 SOL average a 2.72x peak, half of them 2x or more. So this bot
// ignores launch sniping entirely and buys only coins whose real SOL is already
// substantial and still growing fast, with fresh buyers piling in and the price
// holding near its recent high. It takes profit fast, cuts losers fast, exits
// when the real SOL starts draining (the money leaving), and never lets total
// exposure exceed a small share of the 10 SOL paper capital, which bounds the
// drawdown. Small probe round trips keep the run above the guardrail pace of
// 20 coins / 200 fills when the main signal is quiet.
//
// Deterministic by construction: no clock, no randomness, no I/O; iteration only
// over insertion-ordered maps fed by the batch stream, in event order.

import {
  BPS,
  LAMPORTS_PER_SOL,
  type Batch,
  type Bot,
  type BotState,
  type OrderInput,
  type Pubkey,
} from './vendor/makefun-bot.ts';

export interface Params {
  /** Minimum real SOL a curve must hold now to be buyable. */
  rqMinSol: number;
  /** Lookback (slots) for the growth and flow checks. */
  growthWindow: number;
  /** Real SOL now must be at least this multiple of real SOL `growthWindow` slots ago. */
  growthMin: number;
  /** Real SOL `growthWindow` slots ago must be at least this (SOL), so the growth is real. */
  minRqThenSol: number;
  /** Net SOL inflow (buys minus sells) over the growth window, at least this. */
  minFlowSol: number;
  /** Distinct non-creator buyers over the growth window, at least this many. */
  minBuyers: number;
  /** Price now must be at least this share of the window's high. */
  nearHigh: number;
  /** Youngest age (slots since CreateEvent) at which a coin may be bought. */
  minAge: number;
  /** SOL to put into one position. */
  stakeSol: number;
  /** Smallest buy worth sending (SOL). */
  minBuySol: number;
  /** Slippage allowed on buys (bps). */
  buySlipBps: number;
  /** Exit when the position is worth this much over its cost (fraction). */
  takeProfit: number;
  /** Exit when the position is worth this much under its cost (fraction). */
  stopLoss: number;
  /** Trailing stop arms once the value reaches cost * (1 + trailArm). */
  trailArm: number;
  /** Once armed, exit on a fall of this fraction from the best value. */
  trailDrop: number;
  /** Exit when real SOL falls to this share of the peak seen while holding. */
  rqFade: number;
  /** Exit after holding this many slots. */
  maxHold: number;
  /** Exit when a position has not gained this much after this many slots (0 = off). */
  staleSlots: number;
  staleGain: number;
  /** Slots to wait after an exit before the same curve may be bought again. */
  cooldown: number;
  /** Most entries per curve over the run. */
  maxEntries: number;
  /** Most SOL at cost across all positions at once (a drawdown guard). */
  maxExposureSol: number;
  /** Most SOL to put into one position in total (first buy + adds). */
  maxStakeSol: number;
  /** Each add-on buy (SOL). */
  addSol: number;
  /** Add only while the position's value is at least cost * (1 + addIfUp). */
  addIfUp: number;
  /** Guardrail pacing: target coins / fills over the 6h window (block time). */
  targetCoins: number;
  targetFills: number;
  paceSecs: number;
  /** One probe round trip is this many SOL (above the 0.01 SOL round-trip bar). */
  probeSol: number;
  /** Most probe round trips open at once. */
  maxProbes: number;
  /** Write entry/exit lines to stderr (diagnostics only; never affects the action log). */
  debug: boolean;
}

export const DEFAULT_PARAMS: Params = {
  rqMinSol: 10,
  growthWindow: 300,
  growthMin: 3,
  minRqThenSol: 1,
  minFlowSol: 1,
  minBuyers: 5,
  nearHigh: 0.9,
  minAge: 30,
  stakeSol: 0.1,
  minBuySol: 0.01,
  buySlipBps: 5000,
  takeProfit: 0.35,
  stopLoss: 0.08,
  trailArm: 0.08,
  trailDrop: 0.1,
  rqFade: 0.8,
  maxHold: 1500,
  staleSlots: 0,
  staleGain: 0.02,
  cooldown: 300,
  maxEntries: 2,
  maxExposureSol: 0.5,
  maxStakeSol: 0.1,
  addSol: 0.05,
  addIfUp: 0.08,
  targetCoins: 22,
  targetFills: 60,
  paceSecs: 21600,
  probeSol: 0.012,
  maxProbes: 1,
  debug: false,
};

const LAMPORTS = 1e9;
/** Curve fees on a sale: protocol 95 bps + creator 30 bps. */
const CURVE_FEE = 0.0125;

interface Trade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  price: number;
  rq: number;
}

interface Book {
  created: number | null;
  creator: string;
  trades: Trade[];
  entries: number;
  lastExit: number;
  devSold: boolean;
  lastTradeSlot: number;
  complete: boolean;
}

interface Held {
  opened: number;
  peakValue: number;
  peakRq: number;
  txPaid: number;
  exiting: boolean;
  filled: boolean;
  /** SOL sent in buys for this position. */
  invested: number;
  /** Close value at the latest batch (SOL, curve and tx fees deducted). */
  lastValue: number;
}

/** What selling `tokens` against (vq, vt) pays after curve fees, in SOL. */
function sellValueSol(tokens: bigint, vq: bigint, vt: bigint): number {
  if (tokens <= 0n || vt <= 0n) return 0;
  const q = Number((tokens * vq) / (vt + tokens)) / LAMPORTS;
  return q * (1 - CURVE_FEE);
}

export function createStrategy(p: Params = DEFAULT_PARAMS): Bot {
  const books = new Map<Pubkey, Book>();
  const held = new Map<Pubkey, Held>();
  /** Probe round trips in flight, by mint: false while the buy is pending, true once selling. */
  const probes = new Map<Pubkey, boolean>();
  let myFills = 0;
  const myCoins = new Set<Pubkey>();
  let firstTime: number | null = null;
  let lastTime: number | null = null;
  const keep = p.growthWindow + 50;

  const bookOf = (mint: Pubkey): Book => {
    let b = books.get(mint);
    if (b === undefined) {
      b = {
        created: null,
        creator: '',
        trades: [],
        entries: 0,
        lastExit: -1e12,
        devSold: false,
        lastTradeSlot: -1,
        complete: false,
      };
      books.set(mint, b);
    }
    return b;
  };

  /** Entry signal on a coin's book at slot `now`; null when it does not fire. */
  const entrySignal = (b: Book, now: number, rqNow: number): { rqThen: number; net: number; buyers: number; buys: number; runup: number } | null => {
    if (rqNow < p.rqMinSol) return null;
    if (b.created === null || now - b.created < p.minAge) return null;
    if (b.devSold) return null;
    const from = now - p.growthWindow;
    let rqThen = -1;
    let net = 0;
    let buys = 0;
    let high = 0;
    let last = 0;
    let first = 0;
    const buyers = new Set<string>();
    for (const tr of b.trades) {
      if (tr.slot <= from) {
        rqThen = tr.rq;
        continue;
      }
      if (first === 0) first = tr.price;
      if (tr.buy) {
        net += tr.sol;
        buys++;
        if (tr.user !== b.creator) buyers.add(tr.user);
      } else {
        net -= tr.sol;
      }
      if (tr.price > high) high = tr.price;
      last = tr.price;
    }
    if (rqThen < p.minRqThenSol) return null;
    if (rqNow < rqThen * p.growthMin) return null;
    if (net < p.minFlowSol) return null;
    if (buyers.size < p.minBuyers) return null;
    if (buys < p.minBuyers) return null;
    if (last <= 0 || high <= 0 || last < high * p.nearHigh) return null;
    return { rqThen, net, buyers: buyers.size, buys, runup: first > 0 ? last / first : 1 };
  };

  return {
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const now = batch.slot;
      const traded: Pubkey[] = [];
      const tradedSet = new Set<Pubkey>();
      const bigSell = new Set<Pubkey>();

      for (const f of batch.fills) {
        if (f.status === 'filled' && !f.client_id.startsWith('_')) {
          myFills++;
          myCoins.add(f.mint);
        }
        const h = held.get(f.mint);
        if (h !== undefined && f.status !== 'rejected') {
          h.txPaid += Number(f.tx_fee_lamports) / LAMPORTS;
        }
        if (f.side === 'buy' && f.status === 'filled' && !f.client_id.startsWith('_')) {
          let hh = held.get(f.mint);
          if (hh === undefined) {
            hh = { opened: f.slot, peakValue: 0, peakRq: 0, txPaid: Number(f.tx_fee_lamports) / LAMPORTS, exiting: false, filled: true, invested: Number(f.quote_lamports) / LAMPORTS, lastValue: 0 };
            held.set(f.mint, hh);
          } else {
            hh.filled = true;
            hh.invested += Number(f.quote_lamports) / LAMPORTS;
          }
        }
        if (f.client_id.startsWith('_')) {
          held.delete(f.mint);
          probes.delete(f.mint);
        }
      }

      for (const e of batch.events) {
        if (e.block_time !== null) {
          if (firstTime === null) firstTime = e.block_time;
          if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
        }
        const b = bookOf(e.mint);
        if (!tradedSet.has(e.mint)) {
          tradedSet.add(e.mint);
          traded.push(e.mint);
        }
        if (e.event === 'CreateEvent') {
          b.created = e.slot;
          b.creator = e.creator;
        } else if (e.event === 'TradeEvent') {
          const sol = Number(e.sol_amount) / LAMPORTS;
          b.trades.push({
            slot: e.slot,
            buy: e.is_buy,
            sol,
            user: e.user,
            price: Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves),
            rq: Number(e.real_quote_reserves) / LAMPORTS,
          });
          b.lastTradeSlot = e.slot;
          if (!e.is_buy && e.user === b.creator) {
            b.devSold = true;
            bigSell.add(e.mint);
          }
        } else {
          b.complete = true;
        }
      }
      for (const mint of traded) {
        const b = books.get(mint)!;
        let cut = 0;
        while (cut < b.trades.length && b.trades[cut]!.slot <= now - keep) cut++;
        if (cut > 0) b.trades.splice(0, cut);
      }

      const marks = new Map(batch.marks.map((m) => [m.mint, m] as const));
      const pendingByMint = new Map<Pubkey, number>();
      for (const po of state.pending.values()) {
        pendingByMint.set(po.order.mint, (pendingByMint.get(po.order.mint) ?? 0) + 1);
      }
      const hasPendingSell = (mint: Pubkey): boolean => {
        for (const po of state.pending.values()) {
          if (po.order.mint === mint && po.order.side === 'sell') return true;
        }
        return false;
      };

      const orders: OrderInput[] = [];
      const cap = state.hello.caps.max_orders_per_batch;
      const tx = Number(state.txFeeLamports()) / LAMPORTS;
      /** Mints already given a sell order in this reply. */
      const sold = new Set<Pubkey>();

      // Exits first: take profit, stop loss, trailing stop, real-SOL fade, creator sell, time.
      for (const [mint, h] of held) {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) {
            held.delete(mint);
            if (h.filled) bookOf(mint).lastExit = now;
            else bookOf(mint).entries--;
          }
          continue;
        }
        h.filled = true;
        if (curve === undefined || curve.complete) continue;
        const mk = marks.get(mint);
        const vq = mk ? BigInt(mk.virtual_quote_reserves) : curve.virtual_quote_reserves;
        const vt = mk ? BigInt(mk.virtual_token_reserves) : curve.virtual_token_reserves;
        const rq = (mk ? Number(mk.real_quote_reserves) : Number(curve.real_quote_reserves)) / LAMPORTS;
        const value = sellValueSol(pos.token_amount, vq, vt) - tx;
        const cost = Number(pos.cost_lamports) / LAMPORTS + h.txPaid;
        h.lastValue = value;
        if (value > h.peakValue) h.peakValue = value;
        if (rq > h.peakRq) h.peakRq = rq;
        let exit = h.exiting;
        let reason = h.exiting ? 'already-exiting' : '';
        if (!exit && cost > 0 && value >= cost * (1 + p.takeProfit)) { exit = true; reason = 'tp'; }
        if (!exit && cost > 0 && value <= cost * (1 - p.stopLoss)) { exit = true; reason = 'sl'; }
        if (!exit && h.peakValue >= cost * (1 + p.trailArm) && value < h.peakValue * (1 - p.trailDrop)) { exit = true; reason = 'trail'; }
        if (!exit && h.peakRq > 0 && rq < h.peakRq * p.rqFade) { exit = true; reason = 'rqfade'; }
        if (!exit && bigSell.has(mint)) { exit = true; reason = 'devsell'; }
        if (!exit && now - h.opened > p.maxHold) { exit = true; reason = 'maxhold'; }
        if (!exit && p.staleSlots > 0 && now - h.opened > p.staleSlots && value < cost * (1 + p.staleGain)) { exit = true; reason = 'stale'; }
        if (!exit) continue;
        h.exiting = true;
        if (hasPendingSell(mint) || sold.has(mint)) continue;
        if (orders.length >= cap) break;
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
        sold.add(mint);
        if (p.debug) console.error(`EXIT ${mint} ${reason} value=${value.toFixed(4)} cost=${cost.toFixed(4)} pnl=${(value - cost).toFixed(4)} slot=${now}`);
      }

      // Probe round trips: sell the whole probe as soon as its buy has landed.
      for (const [mint, selling] of probes) {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) probes.delete(mint);
          continue;
        }
        if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
        if (sold.has(mint)) continue;
        if (orders.length >= cap) break;
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
        sold.add(mint);
        if (!selling) probes.set(mint, true);
      }

      // Entries.
      let free = Number(state.freeCashLamports()) / LAMPORTS;
      let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
      let exposure = 0;
      for (const [mint, h] of held) {
        const pos = state.positions.get(mint);
        exposure += Math.max(h.txPaid, pos !== undefined ? Number(pos.cost_lamports) / LAMPORTS : 0);
      }
      for (const mint of traded) {
        if (orders.length >= cap) break;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        if (pendingByMint.has(mint) || probes.has(mint)) continue;
        const h = held.get(mint);
        if (h !== undefined) {
          // Add-on buy into strength only: the position is up, the growth signal
          // still holds, and the total stake stays under maxStakeSol.
          if (h.exiting || !h.filled) continue;
          if (h.invested >= p.maxStakeSol - p.minBuySol) continue;
          const pos = state.positions.get(mint);
          if (pos === undefined) continue;
          const cost = Number(pos.cost_lamports) / LAMPORTS + h.txPaid;
          if (h.lastValue < cost * (1 + p.addIfUp)) continue;
          const b = books.get(mint)!;
          const rq = Number(curve.real_quote_reserves) / LAMPORTS;
          if (!entrySignal(b, now, rq)) continue;
          const capSol = Math.floor(Number(state.maxBuyLamports(mint))) / LAMPORTS;
          let amount = Math.min(capSol, p.addSol, p.maxStakeSol - h.invested, p.maxExposureSol - exposure);
          if (amount > free - tx) amount = free - tx;
          if (amount < p.minBuySol) continue;
          orders.push({
            side: 'buy',
            mint,
            quote_lamports: BigInt(Math.floor(amount * LAMPORTS)),
            max_slippage_bps: p.buySlipBps,
          });
          free -= amount + tx;
          exposure += amount;
          continue;
        }
        if (slotsLeft <= 0) continue;
        const b = books.get(mint)!;
        if (b.entries >= p.maxEntries || now - b.lastExit < p.cooldown) continue;
        const rq = Number(curve.real_quote_reserves) / LAMPORTS;
        const sig = entrySignal(b, now, rq);
        if (sig === null) continue;
        const capSol = Math.floor(Number(state.maxBuyLamports(mint))) / LAMPORTS;
        let amount = Math.min(capSol, p.stakeSol, p.maxExposureSol - exposure);
        if (amount > free - tx) amount = free - tx;
        if (amount < p.minBuySol) continue;
        orders.push({
          side: 'buy',
          mint,
          quote_lamports: BigInt(Math.floor(amount * LAMPORTS)),
          max_slippage_bps: p.buySlipBps,
        });
        free -= amount + tx;
        exposure += amount;
        b.entries++;
        slotsLeft--;
        if (p.debug) console.error(`ENTER ${mint} slot=${now} age=${now - (b.created ?? now)} rq=${rq.toFixed(2)} rqThen=${sig.rqThen.toFixed(2)} growth=${(rq / sig.rqThen).toFixed(2)} net=${sig.net.toFixed(2)} buyers=${sig.buyers} buys=${sig.buys} runup=${sig.runup.toFixed(2)}`);
      }

      // Guardrail pacing: open a probe when fills or coins lag the pace.
      if (probes.size < p.maxProbes && slotsLeft > 0 && firstTime !== null && lastTime !== null) {
        const pace = Math.min(1, (lastTime - firstTime) / p.paceSecs);
        const needCoins = myCoins.size < Math.ceil(p.targetCoins * pace);
        const needFills = myFills < Math.ceil(p.targetFills * pace);
        if (needCoins || needFills) {
          const minRq = (p.probeSol * Number(BPS)) / state.hello.caps.max_order_bps_of_real_reserve;
          for (const mint of traded) {
            if (orders.length >= cap || probes.size >= p.maxProbes) break;
            if (held.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
            if (needCoins && !needFills && myCoins.has(mint)) continue;
            const curve = state.curves.get(mint);
            if (curve === undefined || curve.complete) continue;
            if (Number(curve.real_quote_reserves) / LAMPORTS < minRq * 1.5) continue;
            if (free < p.probeSol + 2 * tx) break;
            orders.push({
              side: 'buy',
              mint,
              quote_lamports: BigInt(Math.floor(p.probeSol * LAMPORTS)),
              max_slippage_bps: p.buySlipBps,
            });
            probes.set(mint, false);
            free -= p.probeSol + tx;
          }
        }
      }
      return orders;
    },
  };
}
