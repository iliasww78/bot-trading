const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;
const STATE_FILE = path.join(__dirname, 'estado.json');
const SEED_FILES = [
  path.join(__dirname, 'estado-inicial.json'),
  path.join(__dirname, 'seed.json'),
  path.join(__dirname, 'backup.json')
];
const BINANCE_WS = 'wss://stream.binance.com:9443/stream?streams=btcusdt@ticker/ethusdt@ticker/solusdt@ticker/bnbusdt@ticker';

const DEFAULT_STATE = {
  running: true,
  startBalance: 100,
  balance: 100,
  targetBalance: 1000,
  peakBalance: 100,
  maxDD: 0,
  pnl: 0,
  consecLosses: 0,
  consecWins: 0,
  cooldownUntil: 0,
  goalReached: false,
  position: null,
  trades: [],
  prices: [],
  params: {
    riskPct: 25,
    leverage: 15,
    thresholdCents: 2.0,
    durationMin: 4
  }
};

function normalizeImportedState(rawObj) {
  if (!rawObj || typeof rawObj !== 'object') return null;
  const src = rawObj.state && typeof rawObj.state === 'object' ? rawObj.state : rawObj;
  const base = JSON.parse(JSON.stringify(DEFAULT_STATE));
  const cleanParams = { ...base.params, ...(src.params || {}) };
  return {
    ...base,
    running: typeof src.running === 'boolean' ? src.running : true,
    startBalance: typeof src.startBalance === 'number' ? src.startBalance : 100,
    balance: typeof src.balance === 'number' ? src.balance : base.balance,
    targetBalance: typeof src.targetBalance === 'number' ? src.targetBalance : 1000,
    peakBalance: typeof src.peakBalance === 'number' ? src.peakBalance : (typeof src.balance === 'number' ? src.balance : 100),
    maxDD: typeof src.maxDD === 'number' ? src.maxDD : 0,
    pnl: typeof src.pnl === 'number' ? src.pnl : 0,
    consecLosses: typeof src.consecLosses === 'number' ? src.consecLosses : 0,
    consecWins: typeof src.consecWins === 'number' ? src.consecWins : 0,
    cooldownUntil: typeof src.cooldownUntil === 'number' ? src.cooldownUntil : 0,
    goalReached: Boolean(src.goalReached),
    position: src.position || null,
    trades: Array.isArray(src.trades) ? src.trades.slice(-300) : [],
    prices: Array.isArray(src.prices) ? src.prices.slice(-300) : [],
    params: {
      riskPct: Number(cleanParams.riskPct ?? cleanParams.risk) || 25,
      leverage: Number(cleanParams.leverage ?? cleanParams.lev) || 15,
      thresholdCents: Number(cleanParams.thresholdCents ?? cleanParams.thresh) || 2.0,
      durationMin: Number(cleanParams.durationMin ?? cleanParams.dur) || 4
    }
  };
}

function loadSeedFromProjectFolder() {
  for (const filePath of SEED_FILES) {
    try {
      if (fs.existsSync(filePath)) {
        const parsed = JSON.parse(fs.readFileSync(filePath, 'utf8'));
        const normalized = normalizeImportedState(parsed);
        if (normalized) {
          console.log('Estado inicial cargado desde archivo del proyecto:', path.basename(filePath));
          return normalized;
        }
      }
    } catch (e) {
      console.error('Error leyendo semilla JSON en', filePath, ':', e.message);
    }
  }
  return null;
}

function loadDiskState() {
  try {
    if (fs.existsSync(STATE_FILE)) {
      const raw = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
      const normalized = normalizeImportedState(raw);
      if (normalized) return normalized;
    }
  } catch (e) {
    console.error('Error leyendo estado.json:', e.message);
  }

  const seed = loadSeedFromProjectFolder();
  if (seed) {
    try {
      fs.writeFileSync(STATE_FILE, JSON.stringify(seed, null, 2));
    } catch (_) {}
    return seed;
  }

  return JSON.parse(JSON.stringify(DEFAULT_STATE));
}

let S = loadDiskState();
let lastTickAt = 0;
let wsClient = null;
let reconnectTimer = null;

const market = {
  btc: { p: null, chg: 0, high: null, low: null, vol: null },
  eth: { p: null, chg: 0 },
  sol: { p: null, chg: 0 },
  bnb: { p: null, chg: 0 },
  updatedAt: null
};

function saveDiskState() {
  try {
    const payload = {
      running: S.running,
      startBalance: S.startBalance,
      balance: S.balance,
      targetBalance: S.targetBalance,
      peakBalance: S.peakBalance,
      maxDD: S.maxDD,
      pnl: S.pnl,
      consecLosses: S.consecLosses,
      consecWins: S.consecWins,
      cooldownUntil: S.cooldownUntil,
      goalReached: S.goalReached,
      position: S.position,
      trades: S.trades.slice(-300),
      prices: S.prices.slice(-300),
      params: S.params
    };
    fs.writeFileSync(STATE_FILE, JSON.stringify(payload, null, 2));
  } catch (e) {
    console.error('Error guardando estado.json:', e.message);
  }
}

function computeRV(prices, w) {
  if (prices.length < w + 1) return null;
  const sl = prices.slice(-w - 1);
  let s = 0;
  for (let i = 1; i < sl.length; i++) {
    const r = Math.log(sl[i].p / sl[i - 1].p);
    s += r * r;
  }
  return s;
}

function computeDrift(prices, tauTicks) {
  if (prices.length < 10) return 0;
  const sl = prices.slice(-20);
  let wSum = 0, wTot = 0;
  for (let i = 1; i < sl.length; i++) {
    const r = Math.log(sl[i].p / sl[i - 1].p);
    const w = Math.exp((i - sl.length) / 6);
    wSum += r * w;
    wTot += w;
  }
  return (wSum / (wTot || 1)) * Math.min(tauTicks, 8) * 0.45;
}

function computeZScore(prices, w = 20) {
  if (prices.length < w) return 0;
  const sl = prices.slice(-w).map(x => x.p);
  const mean = sl.reduce((a, b) => a + b, 0) / w;
  const variance = sl.reduce((a, b) => a + (b - mean) ** 2, 0) / w;
  const std = Math.sqrt(variance) || 1e-9;
  return (sl[sl.length - 1] - mean) / std;
}

function harVol(rv1, rv5, rv15, tau) {
  const lnV = -0.3 + 0.35 * Math.log(rv1 + 1e-12) + 0.30 * Math.log(rv5 + 1e-12) + 0.25 * Math.log(rv15 + 1e-12);
  return Math.sqrt(Math.exp(lnV) * tau);
}

function lgamma(x) {
  const c = [76.18009172947146, -86.50532032941677, 24.01409824083091, -1.231739572450155, 0.1208650973866179e-2, -0.5395239384953e-5];
  let y = x, tmp = x + 5.5;
  tmp -= (x + 0.5) * Math.log(tmp);
  let s = 1.000000000190015;
  for (let j = 0; j < 6; j++) s += c[j] / ++y;
  return -tmp + Math.log(2.5066282746310005 * s / x);
}

function betaCF(a, b, x) {
  let c = 1, d = 1 - (a + b) * x / (a + 1);
  if (Math.abs(d) < 1e-30) d = 1e-30;
  d = 1 / d;
  let h = d;
  for (let m = 1; m <= 150; m++) {
    let m2 = 2 * m, aa = m * (b - m) * x / ((a + m2 - 1) * (a + m2));
    d = 1 + aa * d; if (Math.abs(d) < 1e-30) d = 1e-30; d = 1 / d; h *= d * c;
    aa = -(a + m) * (a + b + m) * x / ((a + m2) * (a + m2 + 1));
    d = 1 + aa * d; if (Math.abs(d) < 1e-30) d = 1e-30; c = 1 + aa / c;
    const del = d * c; h *= del;
    if (Math.abs(del - 1) < 3e-7) break;
  }
  return h;
}

function incompBeta(a, b, x) {
  if (x <= 0) return 0;
  if (x >= 1) return 1;
  const lb = lgamma(a + b) - lgamma(a) - lgamma(b);
  const front = Math.exp(Math.log(x) * a + Math.log(1 - x) * b - lb) / a;
  return front * betaCF(a, b, x);
}

function tCDF(x, nu) {
  const ax = Math.abs(x), z = nu / (nu + ax * ax);
  const p = incompBeta(nu / 2, 0.5, z) / 2;
  return x >= 0 ? 1 - p : p;
}

function valuate(price, K, mu, sigma) {
  const z = (Math.log(K / price) - mu) / (sigma + 1e-12);
  const p_up = 1 - tCDF(z, 6);
  return { p_up, p_down: 1 - p_up };
}

function getCompoundingStage(bal) {
  if (bal < 175) return { level: 1, name: 'Nivel 1 (Base)', mult: 1.0 };
  if (bal < 310) return { level: 2, name: 'Nivel 2 (Impulso)', mult: 1.10 };
  if (bal < 550) return { level: 3, name: 'Nivel 3 (Aceleracion)', mult: 1.15 };
  if (bal < 900) return { level: 4, name: 'Nivel 4 (Recta Final)', mult: 1.0 };
  return { level: 5, name: 'Nivel 5 (Blindaje)', mult: 0.45 };
}

function calcRiskFraction(winProb) {
  const baseFrac = (Number(S.params.riskPct) || 25) / 100;
  const stage = getCompoundingStage(S.balance);
  const edgeBoost = Math.max(0.75, Math.min(1.25, (winProb - 0.50) * 12));
  let frac = baseFrac * stage.mult * edgeBoost;
  if (S.consecLosses === 1) frac *= 0.65;
  else if (S.consecLosses >= 2) frac *= 0.40;
  else if (S.consecWins >= 1 && S.balance > S.startBalance) frac *= 1.15;
  return Math.max(0.08, Math.min(0.45, frac));
}

function closePosition(exitPrice, reason) {
  const pos = S.position;
  if (!pos) return;
  const priceDiff = pos.dir === 'up' ? (exitPrice - pos.entry) : (pos.entry - exitPrice);
  const realizedR = Math.max(-1.0, Math.min(pos.rrTarget, priceDiff / pos.slDist));
  const feeEUR = pos.riskUSD * 0.035;
  const netPnl = (realizedR * pos.riskUSD) - feeEUR;
  const win = netPnl > 0;

  S.pnl += netPnl;
  S.balance = Math.max(0, S.balance + netPnl);

  if (win) {
    S.consecWins++;
    S.consecLosses = 0;
  } else {
    S.consecLosses++;
    S.consecWins = 0;
    if (S.consecLosses >= 2) {
      S.cooldownUntil = Date.now() + 25000;
    }
  }

  if (S.balance > S.peakBalance) S.peakBalance = S.balance;
  const dd = ((S.peakBalance - S.balance) / S.peakBalance) * 100;
  if (dd > S.maxDD) S.maxDD = dd;

  S.trades.push({
    ...pos,
    closePrice: exitPrice,
    win,
    pnl: netPnl,
    balanceAfter: S.balance,
    reason,
    closedAt: Date.now()
  });
  S.position = null;
  saveDiskState();
}

function stepEngine(price) {
  if (!price || isNaN(price)) return;
  const now = Date.now();
  if (now - lastTickAt >= 1200 || S.prices.length === 0) {
    lastTickAt = now;
    S.prices.push({ t: now, p: price });
    if (S.prices.length > 300) S.prices.shift();
  } else {
    S.prices[S.prices.length - 1].p = price;
  }

  if (!S.running) return;
  if (!S.position && S.balance < 5) return;

  const rv1 = computeRV(S.prices, 1);
  const rv5 = computeRV(S.prices, 5);
  const rv15 = computeRV(S.prices, 15);
  if (!rv1 || !rv5 || !rv15) return;

  const tauMin = Number(S.params.durationMin) || 4;
  const tauTicks = (tauMin * 60) / 1.5;
  const sigma = harVol(rv1, rv5, rv15, tauTicks);
  const annVol = sigma * Math.sqrt((365 * 24 * 60) / tauMin) * 100;
  const mu = computeDrift(S.prices, tauTicks);
  const zScore = computeZScore(S.prices, 20);

  let regimePenalty = 0;
  if (annVol < 12) regimePenalty = 0.015;
  else if (annVol > 120) regimePenalty = 0.010;

  const strikeOffset = Math.max(0.00004, Math.min(0.0008, sigma * 0.14));
  const { p_up } = valuate(price, price * (1 + strikeOffset), mu, sigma);
  const { p_up: pDnR } = valuate(price, price * (1 - strikeOffset), mu, sigma);
  const p_down = 1 - pDnR;

  let e_up = p_up - 0.50 - 0.006;
  let e_dn = p_down - 0.50 - 0.006;
  if (mu > 0 && zScore > 0.25 && zScore < 2.1) e_up += 0.018;
  if (mu < 0 && zScore < -0.25 && zScore > -2.1) e_dn += 0.018;
  if (zScore >= 2.4) e_up -= 0.025;
  if (zScore <= -2.4) e_dn -= 0.025;

  const bestEdge = Math.max(e_up, e_dn);
  const bestDir = e_up >= e_dn ? 'up' : 'down';
  const winProb = bestDir === 'up' ? p_up : p_down;
  const effectiveThreshold = ((Number(S.params.thresholdCents) || 2.0) / 100) + regimePenalty;
  const RR_TARGET = 2.2;
  const lev = Number(S.params.leverage) || 15;

  if (S.position) {
    const pos = S.position;
    const priceDiff = pos.dir === 'up' ? (price - pos.entry) : (pos.entry - price);
    const currentR = priceDiff / pos.slDist;
    pos.floatingEUR = currentR * pos.riskUSD;
    pos.currentR = currentR;
    pos.lastPrice = price;

    if (!pos.beLocked && currentR >= 0.85) {
      pos.beLocked = true;
      const feeBuffer = pos.slDist * 0.10;
      pos.slPrice = pos.dir === 'up' ? pos.entry + feeBuffer : pos.entry - feeBuffer;
    }
    if (pos.beLocked && currentR >= 1.25) {
      const trailStop = pos.dir === 'up' ? (price - pos.slDist * 0.55) : (price + pos.slDist * 0.55);
      if (pos.dir === 'up' && trailStop > pos.slPrice) pos.slPrice = trailStop;
      if (pos.dir === 'down' && trailStop < pos.slPrice) pos.slPrice = trailStop;
    }

    const hitTP = (pos.dir === 'up' && price >= pos.tpPrice) || (pos.dir === 'down' && price <= pos.tpPrice);
    const hitSL = (pos.dir === 'up' && price <= pos.slPrice) || (pos.dir === 'down' && price >= pos.slPrice);

    if (hitTP) closePosition(pos.tpPrice, 'TP 2.2R');
    else if (hitSL) closePosition(pos.slPrice, pos.beLocked ? 'TRAIL WIN' : 'SL -1R');
    else if (now >= pos.closeAt) closePosition(price, 'TIME EXIT');
    return;
  }

  if (now < S.cooldownUntil) return;

  if (bestEdge >= effectiveThreshold) {
    const frac = calcRiskFraction(winProb);
    const riskEUR = Math.max(3, S.balance * frac);
    const slDist = Math.max(price * 0.0005, price * sigma * 0.75);
    const tpDist = slDist * RR_TARGET;

    S.position = {
      dir: bestDir,
      entry: price,
      slPrice: bestDir === 'up' ? price - slDist : price + slDist,
      tpPrice: bestDir === 'up' ? price + tpDist : price - tpDist,
      slDist,
      tpDist,
      riskUSD: riskEUR,
      notionalEUR: riskEUR * lev,
      lev,
      rrTarget: RR_TARGET,
      beLocked: false,
      edge: bestEdge,
      openAt: now,
      closeAt: now + tauMin * 60000,
      lastPrice: price,
      floatingEUR: 0,
      currentR: 0
    };
    saveDiskState();
  }
}

function applyBtcTick(last, chg = 0, high = null, low = null, vol = null) {
  if (!last || isNaN(last) || last <= 0) return;
  market.btc.p = last;
  market.btc.chg = chg;
  if (high !== null && !isNaN(high)) market.btc.high = high;
  if (low !== null && !isNaN(low)) market.btc.low = low;
  if (vol !== null && !isNaN(vol)) market.btc.vol = vol;
  market.updatedAt = new Date().toISOString();
  stepEngine(last);
}

async function fetchJsonWithTimeout(url, timeoutMs = 2500) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, { signal: controller.signal, cache: 'no-store' });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return await res.json();
  } finally {
    clearTimeout(timer);
  }
}

async function pollFallbackPrices() {
  const stale = !market.updatedAt || (Date.now() - Date.parse(market.updatedAt) > 1600);
  if (!stale) return;

  try {
    const syms = encodeURIComponent('["BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT"]');
    const arr = await fetchJsonWithTimeout(`https://api.binance.com/api/v3/ticker/24hr?symbols=${syms}`, 2200);
    if (Array.isArray(arr)) {
      for (const d of arr) {
        const last = parseFloat(d.lastPrice);
        const chg = parseFloat(d.priceChangePercent || 0);
        if (d.symbol === 'BTCUSDT') {
          applyBtcTick(last, chg, parseFloat(d.highPrice), parseFloat(d.lowPrice), parseFloat(d.quoteVolume));
        } else if (d.symbol === 'ETHUSDT') {
          market.eth.p = last; market.eth.chg = chg;
        } else if (d.symbol === 'SOLUSDT') {
          market.sol.p = last; market.sol.chg = chg;
        } else if (d.symbol === 'BNBUSDT') {
          market.bnb.p = last; market.bnb.chg = chg;
        }
      }
      return;
    }
  } catch (_) {}

  try {
    const data = await fetchJsonWithTimeout('https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum,solana,binancecoin&vs_currencies=usd&include_24hr_change=true', 2500);
    if (data?.bitcoin?.usd) applyBtcTick(Number(data.bitcoin.usd), Number(data.bitcoin.usd_24h_change || 0));
    if (data?.ethereum?.usd) { market.eth.p = Number(data.ethereum.usd); market.eth.chg = Number(data.ethereum.usd_24h_change || 0); }
    if (data?.solana?.usd) { market.sol.p = Number(data.solana.usd); market.sol.chg = Number(data.solana.usd_24h_change || 0); }
    if (data?.binancecoin?.usd) { market.bnb.p = Number(data.binancecoin.usd); market.bnb.chg = Number(data.binancecoin.usd_24h_change || 0); }
    return;
  } catch (_) {}

  try {
    const data = await fetchJsonWithTimeout('https://api.coincap.io/v2/assets/bitcoin', 2500);
    const p = Number(data?.data?.priceUsd);
    const chg = Number(data?.data?.changePercent24Hr || 0);
    if (p > 0) applyBtcTick(p, chg);
  } catch (_) {}
}

function connectBinance() {
  try {
    if (wsClient) {
      wsClient.removeAllListeners();
      wsClient.terminate();
    }
    wsClient = new WebSocket(BINANCE_WS);
    wsClient.on('message', (raw) => {
      try {
        const msg = JSON.parse(raw.toString());
        const d = msg?.data;
        if (!d || !d.s) return;
        const last = parseFloat(d.c);
        const chg = parseFloat(d.P);
        if (d.s === 'BTCUSDT') {
          applyBtcTick(last, chg, parseFloat(d.h), parseFloat(d.l), parseFloat(d.q));
        } else if (d.s === 'ETHUSDT') {
          market.eth.p = last; market.eth.chg = chg;
        } else if (d.s === 'SOLUSDT') {
          market.sol.p = last; market.sol.chg = chg;
        } else if (d.s === 'BNBUSDT') {
          market.bnb.p = last; market.bnb.chg = chg;
        }
      } catch (_) {}
    });
    wsClient.on('close', () => {
      clearTimeout(reconnectTimer);
      reconnectTimer = setTimeout(connectBinance, 2500);
    });
    wsClient.on('error', () => {});
  } catch (_) {
    clearTimeout(reconnectTimer);
    reconnectTimer = setTimeout(connectBinance, 2500);
  }
}

setInterval(saveDiskState, 12000);
setInterval(pollFallbackPrices, 1500);
connectBinance();
pollFallbackPrices();

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, running: S.running, balance: S.balance, updatedAt: market.updatedAt }));
    return;
  }

  if (req.url === '/api/state' && req.method === 'GET') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ state: S, market }));
    return;
  }

  if (req.url === '/api/control' && req.method === 'POST') {
    let body = '';
    req.on('data', chunk => { body += chunk.toString(); });
    req.on('end', () => {
      try {
        const data = JSON.parse(body || '{}');
        if (typeof data.running === 'boolean') S.running = data.running;
        if (data.params) {
          S.params = {
            ...S.params,
            riskPct: Number(data.params.riskPct ?? data.params.risk ?? S.params.riskPct) || S.params.riskPct,
            leverage: Number(data.params.leverage ?? data.params.lev ?? S.params.leverage) || S.params.leverage,
            thresholdCents: Number(data.params.thresholdCents ?? data.params.thresh ?? S.params.thresholdCents) || S.params.thresholdCents,
            durationMin: Number(data.params.durationMin ?? data.params.dur ?? S.params.durationMin) || S.params.durationMin
          };
        }
        if (data.action === 'reset') {
          S = {
            ...JSON.parse(JSON.stringify(DEFAULT_STATE)),
            prices: S.prices
          };
        } else if (data.action === 'loadSeed') {
          const seeded = loadSeedFromProjectFolder();
          if (!seeded) throw new Error('No se encontró estado-inicial.json, seed.json ni backup.json');
          S = seeded;
        }
        if (data.importState && typeof data.importState === 'object') {
          const prevPrices = S.prices;
          S = normalizeImportedState({ ...S, ...data.importState });
          if (!S.prices.length && prevPrices.length) S.prices = prevPrices;
        }
        saveDiskState();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, state: S }));
      } catch (e) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: e.message }));
      }
    });
    return;
  }

  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: 'Not found' }));
});

server.listen(PORT, () => {
  console.log('HAR-RV 24/7 server listening on port', PORT);
});
