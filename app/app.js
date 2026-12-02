'use strict';
/* Stakan Radar — запись истории стакана, тепловая карта и поиск дисбаланса. */

const $ = (id) => document.getElementById(id);
const COL_MS = 250;          // как часто делаем «снимок» стакана
const STORE_PCT = 0.03;      // храним уровни в пределах ±3% от цены

// ---------- состояние ----------
const S = {
  feed: null,
  bids: new Map(), asks: new Map(),
  cols: [],                  // снимки стакана: {t, mid, bb, ba, step, imb, bv, av, bi, bs, ai, as}
  trades: [],                // {t, p, q, buy}
  live: true, viewEnd: 0,
  timeSpan: 3 * 60 * 1000,
  priceHalf: 0, priceCenter: 0, autoCenter: true,
  step: 0, replay: false,
  bigSeen: new Map(),        // 'b:123' -> время появления
  imbState: 0,               // -1 / 0 / 1 — для сигналов
  lastAgg: 0,
};

const settings = Object.assign({
  exchange: 'binance-spot', symbol: 'BTCUSDT', step: 'авто',
  depth: 0.5, threshold: 40, bigmult: 6, keep: 60, sound: false,
}, JSON.parse(localStorage.getItem('stakan-radar') || '{}'));

function saveSettings() { localStorage.setItem('stakan-radar', JSON.stringify(settings)); }

// ---------- форматирование ----------
function niceStep(x) {
  const p = Math.pow(10, Math.floor(Math.log10(x)));
  const m = x / p;
  return (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * p;
}
function decimals(step) { return Math.max(0, Math.min(10, -Math.floor(Math.log10(step) + 1e-9))); }
function fmtP(p, step) { return p.toFixed(decimals(step || S.step || 0.01)); }
function fmtQ(q) {
  if (q >= 1e6) return (q / 1e6).toFixed(2) + 'M';
  if (q >= 1e3) return (q / 1e3).toFixed(1) + 'K';
  if (q >= 100) return q.toFixed(0);
  if (q >= 1) return q.toFixed(2);
  return q.toPrecision(2);
}
function fmtUsd(v) { return '$' + fmtQ(v); }
function fmtTime(t, sec = true) {
  const d = new Date(t);
  const h = String(d.getHours()).padStart(2, '0'), m = String(d.getMinutes()).padStart(2, '0');
  return sec ? `${h}:${m}:${String(d.getSeconds()).padStart(2, '0')}` : `${h}:${m}`;
}
function fmtDur(ms) {
  const s = Math.floor(ms / 1000);
  if (s < 60) return s + ' с';
  if (s < 3600) return Math.floor(s / 60) + ' мин';
  return Math.floor(s / 3600) + ' ч ' + Math.floor((s % 3600) / 60) + ' мин';
}

// ---------- подключение к биржам ----------
class Feed {
  constructor(exchange, symbol, onReady, onStatus) {
    this.ex = exchange; this.sym = symbol.toUpperCase();
    this.onReady = onReady; this.onStatus = onStatus;
    this.stopped = false; this.ws = null;
  }
  start() { this.stopped = false; this.connect(); }
  stop() {
    this.stopped = true;
    clearInterval(this.ping); clearTimeout(this.retry);
    for (const w of [this.ws, this.ws2]) if (w) { w.onclose = null; w.close(); }
  }
  reconnect() {
    if (this.stopped) return;
    this.onStatus('wait', 'переподключение…');
    clearInterval(this.ping); clearTimeout(this.retry);
    for (const w of [this.ws, this.ws2]) if (w) { w.onclose = null; w.close(); }
    this.retry = setTimeout(() => this.connect(), 3000);
  }
  connect() {
    if (this.ex.startsWith('binance')) this.connectBinance(); else this.connectBybit();
  }

  // Binance: поток изменений + снимок стакана через REST (официальный способ синхронизации)
  connectBinance() {
    const fut = this.ex === 'binance-futures';
    const s = this.sym.toLowerCase();
    // у фьючерсов Binance стакан и сделки идут через разные адреса
    const url = fut ? `wss://fstream.binance.com/public/stream?streams=${s}@depth@100ms`
                    : `wss://stream.binance.com:9443/stream?streams=${s}@depth@100ms/${s}@aggTrade`;
    this.synced = false; this.buffer = []; this.prevU = null;
    this.onStatus('wait', 'подключение…');
    const ws = this.ws = new WebSocket(url);
    ws.onopen = () => this.snapshotBinance();
    ws.onclose = () => this.reconnect();
    ws.onerror = () => {};
    ws.onmessage = (e) => {
      const m = JSON.parse(e.data); const d = m.data; if (!d) return;
      if (d.e === 'aggTrade') addTrade(d.T, +d.p, +d.q, !d.m);
      else if (d.e === 'depthUpdate') {
        if (!this.synced) { this.buffer.push(d); if (this.buffer.length > 5000) this.buffer.shift(); }
        else this.applyBinance(d);
      }
    };
    this.ws2 = null;
    if (fut) {
      const tw = this.ws2 = new WebSocket(`wss://fstream.binance.com/market/stream?streams=${s}@aggTrade`);
      tw.onclose = () => this.reconnect();
      tw.onmessage = ws.onmessage;
    }
  }
  async snapshotBinance() {
    const fut = this.ex === 'binance-futures';
    const url = fut ? `https://fapi.binance.com/fapi/v1/depth?symbol=${this.sym}&limit=1000`
                    : `https://api.binance.com/api/v3/depth?symbol=${this.sym}&limit=1000`;
    try {
      const r = await fetch(url);
      if (!r.ok) {
        const txt = await r.text();
        this.onStatus('off', r.status === 400 ? 'монета не найдена' : 'ошибка биржи ' + r.status);
        console.warn(txt); this.stop(); return;
      }
      const snap = await r.json();
      if (this.stopped) return;
      S.bids.clear(); S.asks.clear();
      for (const [p, q] of snap.bids) S.bids.set(+p, +q);
      for (const [p, q] of snap.asks) S.asks.set(+p, +q);
      this.lastId = snap.lastUpdateId; this.prevU = null; this.synced = true;
      const buf = this.buffer; this.buffer = [];
      for (const d of buf) if (d.u > this.lastId) this.applyBinance(d);
      this.onReady();
    } catch (err) {
      console.warn(err);
      this.onStatus('wait', 'нет связи с биржей, повтор…');
      this.retry = setTimeout(() => this.snapshotBinance(), 5000);
    }
  }
  applyBinance(d) {
    if (d.u <= this.lastId) return;
    if (this.prevU !== null) {
      const gap = this.ex === 'binance-futures' ? d.pu !== this.prevU : d.U !== this.prevU + 1;
      if (gap) { this.synced = false; this.buffer = [d]; this.snapshotBinance(); return; }
    }
    this.prevU = d.u;
    applyLevels(S.bids, d.b); applyLevels(S.asks, d.a);
  }

  // Bybit: снимок и изменения приходят в одном потоке
  connectBybit() {
    const fut = this.ex === 'bybit-futures';
    const url = 'wss://stream.bybit.com/v5/public/' + (fut ? 'linear' : 'spot');
    this.onStatus('wait', 'подключение…');
    const ws = this.ws = new WebSocket(url);
    ws.onopen = () => {
      ws.send(JSON.stringify({ op: 'subscribe', args: [`orderbook.200.${this.sym}`, `publicTrade.${this.sym}`] }));
      this.ping = setInterval(() => ws.readyState === 1 && ws.send('{"op":"ping"}'), 20000);
    };
    ws.onclose = () => this.reconnect();
    ws.onerror = () => {};
    ws.onmessage = (e) => {
      const m = JSON.parse(e.data);
      if (m.op === 'subscribe' && m.success === false) {
        this.onStatus('off', 'монета не найдена'); this.stop(); return;
      }
      if (!m.topic) return;
      if (m.topic.startsWith('orderbook')) {
        if (m.type === 'snapshot') {
          S.bids.clear(); S.asks.clear();
          applyLevels(S.bids, m.data.b); applyLevels(S.asks, m.data.a);
          this.onReady();
        } else {
          applyLevels(S.bids, m.data.b); applyLevels(S.asks, m.data.a);
        }
      } else if (m.topic.startsWith('publicTrade')) {
        for (const t of m.data) addTrade(t.T, +t.p, +t.v, t.S === 'Buy');
      }
    };
  }
}

function applyLevels(book, levels) {
  for (const [p, q] of levels) {
    const qq = +q;
    if (qq === 0) book.delete(+p); else book.set(+p, qq);
  }
}

function addTrade(t, p, q, buy) {
  if (S.replay) return;
  const last = S.trades[S.trades.length - 1];
  // склеиваем мелкие сделки в одну точку (одно направление, та же цена, < 250 мс)
  if (last && last.buy === buy && last.p === p && t - last.t < COL_MS) { last.q += q; return; }
  S.trades.push({ t, p, q, buy });
}

// ---------- снимки стакана ----------
function takeColumn() {
  if (S.replay || !S.feed || S.bids.size === 0 || S.asks.size === 0) return;
  let bb = -Infinity, ba = Infinity;
  for (const p of S.bids.keys()) if (p > bb) bb = p;
  for (const p of S.asks.keys()) if (p < ba) ba = p;
  if (!(bb < ba)) return;
  const mid = (bb + ba) / 2;

  const manual = parseFloat(String(settings.step).replace(',', '.'));
  if (manual > 0) S.step = manual;
  else if (!S.step || Math.abs(S.step / niceStep(mid * 0.0001) - 1) > 0.01) S.step = niceStep(mid * 0.0001);
  const step = S.step;
  if (!S.priceHalf) S.priceHalf = mid * 0.004;

  const lo = mid * (1 - STORE_PCT), hi = mid * (1 + STORE_PCT);
  const dlo = mid * (1 - settings.depth / 100), dhi = mid * (1 + settings.depth / 100);
  const b = new Map(), a = new Map();
  let bv = 0, av = 0;
  for (const [p, q] of S.bids) {
    if (p < lo) continue;
    const i = Math.floor(p / step + 1e-9); b.set(i, (b.get(i) || 0) + q);
    if (p >= dlo) bv += q;
  }
  for (const [p, q] of S.asks) {
    if (p > hi) continue;
    const i = Math.ceil(p / step - 1e-9); a.set(i, (a.get(i) || 0) + q);
    if (p <= dhi) av += q;
  }
  const col = {
    t: Date.now(), mid, bb, ba, step,
    imb: bv + av > 0 ? (bv - av) / (bv + av) : 0, bv, av,
    bi: Int32Array.from(b.keys()), bs: Float32Array.from(b.values()),
    ai: Int32Array.from(a.keys()), as: Float32Array.from(a.values()),
  };
  S.cols.push(col);

  // удаляем старое
  const cut = col.t - settings.keep * 60000;
  let k = 0; while (k < S.cols.length && S.cols[k].t < cut) k++;
  if (k) S.cols.splice(0, k);
  k = 0; while (k < S.trades.length && S.trades[k].t < cut) k++;
  if (k) S.trades.splice(0, k);

  checkSignals(col);
}

// ---------- сигналы и крупные заявки ----------
function beep(up) {
  if (!settings.sound) return;
  try {
    const ctx = beep.ctx || (beep.ctx = new AudioContext());
    const o = ctx.createOscillator(), g = ctx.createGain();
    o.frequency.value = up ? 880 : 440; o.connect(g); g.connect(ctx.destination);
    g.gain.setValueAtTime(0.15, ctx.currentTime);
    g.gain.exponentialRampToValueAtTime(0.001, ctx.currentTime + 0.4);
    o.start(); o.stop(ctx.currentTime + 0.4);
  } catch (_) { /* звук недоступен */ }
}

function addSignal(text, cls) {
  const li = document.createElement('li');
  li.innerHTML = `<time>${fmtTime(Date.now())}</time>`;
  const span = document.createElement('span'); span.className = cls; span.textContent = text;
  li.appendChild(span);
  const ul = $('signals'); ul.prepend(li);
  while (ul.children.length > 100) ul.lastChild.remove();
  $('imb').parentElement.classList.remove('flash'); void $('imb').offsetWidth;
  $('imb').parentElement.classList.add('flash');
}

function checkSignals(col) {
  const th = settings.threshold / 100;
  // сглаживаем по последним 2 секундам, чтобы не было ложных срабатываний
  const n = Math.min(8, S.cols.length);
  let sum = 0; for (let i = S.cols.length - n; i < S.cols.length; i++) sum += S.cols[i].imb;
  const v = sum / n;
  const st = v >= th ? 1 : v <= -th ? -1 : (Math.abs(v) < th * 0.7 ? 0 : S.imbState);
  if (st !== S.imbState) {
    if (st === 1) { addSignal(`Перевес покупателей: ${(v * 100).toFixed(0)}% у цены ${fmtP(col.mid)}`, 'buy'); beep(true); }
    if (st === -1) { addSignal(`Перевес продавцов: ${(-v * 100).toFixed(0)}% у цены ${fmtP(col.mid)}`, 'sell'); beep(false); }
    S.imbState = st;
  }
}

function median(arr) {
  if (!arr.length) return 0;
  const s = Float32Array.from(arr).sort();
  return s[s.length >> 1];
}

function updateBigList(col) {
  const all = [...col.bs, ...col.as];
  const med = median(all);
  const lim = med * settings.bigmult;
  const now = col.t, found = [];
  const seenNow = new Set();
  const scan = (idx, sz, side) => {
    for (let i = 0; i < idx.length; i++) {
      if (sz[i] < lim) continue;
      const key = side + idx[i];
      seenNow.add(key);
      if (!S.bigSeen.has(key)) S.bigSeen.set(key, now);
      found.push({ side, price: idx[i] * col.step, q: sz[i], since: S.bigSeen.get(key) });
    }
  };
  scan(col.bi, col.bs, 'b'); scan(col.ai, col.as, 'a');
  for (const k of S.bigSeen.keys()) if (!seenNow.has(k)) S.bigSeen.delete(k);
  found.sort((x, y) => y.q * y.price - x.q * x.price);
  $('biglist').innerHTML = found.slice(0, 14).map((o) => {
    const dist = (o.price / col.mid - 1) * 100;
    return `<tr class="${o.side === 'b' ? 'buy' : 'sell'}"><td>${fmtP(o.price, col.step)}</td>` +
      `<td title="${fmtUsd(o.q * o.price)}">${fmtQ(o.q)}</td><td>${dist > 0 ? '+' : ''}${dist.toFixed(2)}%</td>` +
      `<td>${S.replay ? '—' : fmtDur(now - o.since)}</td></tr>`;
  }).join('') || '<tr><td colspan="4" style="color:#7c8799">пока нет</td></tr>';
}

// ---------- рисование ----------
const heat = $('heat'), dom = $('dom'), imbc = $('imbchart');
const AXIS_R = 70, AXIS_B = 20;   // поля под подписи цены и времени

const PALETTE = (() => {
  const stops = [[0, 11, 15, 23], [0.15, 20, 40, 110], [0.4, 0, 150, 200], [0.7, 240, 210, 40], [1, 255, 255, 255]];
  const out = new Uint8Array(256 * 3);
  for (let i = 0; i < 256; i++) {
    const v = i / 255; let j = 0;
    while (j < stops.length - 2 && v > stops[j + 1][0]) j++;
    const [a0, r0, g0, b0] = stops[j], [a1, r1, g1, b1] = stops[j + 1];
    const f = (v - a0) / (a1 - a0);
    out[i * 3] = r0 + (r1 - r0) * f; out[i * 3 + 1] = g0 + (g1 - g0) * f; out[i * 3 + 2] = b0 + (b1 - b0) * f;
  }
  return out;
})();

function fitCanvas(c) {
  const dpr = window.devicePixelRatio || 1;
  const w = Math.max(1, Math.round(c.clientWidth * dpr)), h = Math.max(1, Math.round(c.clientHeight * dpr));
  if (c.width !== w || c.height !== h) { c.width = w; c.height = h; }
  return dpr;
}

function colAt(t) { // последний снимок с временем <= t
  let lo = 0, hi = S.cols.length - 1, r = -1;
  while (lo <= hi) { const m = (lo + hi) >> 1; if (S.cols[m].t <= t) { r = m; lo = m + 1; } else hi = m - 1; }
  return r;
}

function view() {
  const last = S.cols[S.cols.length - 1];
  const t1 = S.live ? (last ? last.t : Date.now()) : S.viewEnd;
  const t0 = t1 - S.timeSpan;
  let c = S.priceCenter;
  if (S.autoCenter) {
    const ci = colAt(t1);
    c = ci >= 0 ? S.cols[ci].mid : (last ? last.mid : 0);
    S.priceCenter = c;
  }
  return { t0, t1, pLo: c - S.priceHalf, pHi: c + S.priceHalf };
}

function percentile(values, p) {
  if (!values.length) return 1;
  const s = Float32Array.from(values).sort();
  return s[Math.min(s.length - 1, Math.floor(s.length * p))] || 1;
}

function drawHeat() {
  const dpr = fitCanvas(heat);
  const ctx = heat.getContext('2d');
  const W = heat.width, H = heat.height;
  const pw = W - AXIS_R * dpr, ph = H - AXIS_B * dpr;
  ctx.fillStyle = '#0b0f17'; ctx.fillRect(0, 0, W, H);
  if (!S.cols.length || pw < 10 || ph < 10) {
    ctx.fillStyle = '#7c8799'; ctx.font = `${14 * dpr}px Segoe UI, sans-serif`;
    ctx.fillText(S.feed ? 'Загружаю стакан…' : 'Выберите биржу и монету и нажмите «Подключить»', 20 * dpr, 30 * dpr);
    return null;
  }
  const v = view();
  const X = (t) => (t - v.t0) / (v.t1 - v.t0) * pw;
  const Y = (p) => (v.pHi - p) / (v.pHi - v.pLo) * ph;

  // яркость: относительно «типичной большой» заявки на экране
  const ref = colAt(v.t1) >= 0 ? S.cols[colAt(v.t1)] : S.cols[S.cols.length - 1];
  const vis = [];
  const collect = (idx, sz) => { for (let i = 0; i < idx.length; i++) { const p = idx[i] * ref.step; if (p >= v.pLo && p <= v.pHi) vis.push(sz[i]); } };
  collect(ref.bi, ref.bs); collect(ref.ai, ref.as);
  const maxRef = percentile(vis, 0.995);

  // тепловая карта — попиксельно
  const img = ctx.createImageData(Math.floor(pw), Math.floor(ph));
  const data = img.data, IW = img.width, IH = img.height;
  for (let i = 0; i < data.length; i += 4) { data[i] = 11; data[i + 1] = 15; data[i + 2] = 23; data[i + 3] = 255; }
  let ci = Math.max(0, colAt(v.t0));
  for (let x = 0; x < IW; x++) {
    const t = v.t0 + (x / pw) * (v.t1 - v.t0);
    while (ci + 1 < S.cols.length && S.cols[ci + 1].t <= t) ci++;
    const col = S.cols[ci];
    if (!col || col.t > t || t - col.t > 5000) continue;
    const paint = (idx, sz) => {
      for (let i = 0; i < idx.length; i++) {
        const p = idx[i] * col.step;
        if (p < v.pLo - col.step || p > v.pHi + col.step) continue;
        let y0 = Math.floor(Y(p + col.step / 2)), y1 = Math.ceil(Y(p - col.step / 2));
        if (y1 <= y0) y1 = y0 + 1;
        y0 = Math.max(0, y0); y1 = Math.min(IH, y1);
        const k = Math.min(255, Math.round(Math.pow(sz[i] / maxRef, 0.75) * 255)) * 3;
        const r = PALETTE[k], g = PALETTE[k + 1], b = PALETTE[k + 2];
        for (let y = y0; y < y1; y++) { const o = (y * IW + x) * 4; data[o] = r; data[o + 1] = g; data[o + 2] = b; }
      }
    };
    paint(col.bi, col.bs); paint(col.ai, col.as);
  }
  ctx.putImageData(img, 0, 0);

  // линии лучшей покупки и продажи
  ctx.save(); ctx.beginPath(); ctx.rect(0, 0, pw, ph); ctx.clip();
  const drawLine = (key, color) => {
    ctx.strokeStyle = color; ctx.lineWidth = 1.5 * dpr; ctx.beginPath();
    let started = false;
    for (let i = Math.max(0, colAt(v.t0)); i < S.cols.length && S.cols[i].t <= v.t1; i++) {
      const c = S.cols[i], x = X(c.t), y = Y(c[key]);
      if (!started) { ctx.moveTo(x, y); started = true; } else ctx.lineTo(x, y);
    }
    ctx.stroke();
  };
  drawLine('bb', '#22c55e'); drawLine('ba', '#ef4444');

  // сделки
  const tr = S.trades;
  let lo = 0, hi = tr.length;
  while (lo < hi) { const m = (lo + hi) >> 1; if (tr[m].t < v.t0) lo = m + 1; else hi = m; }
  const visTr = [];
  for (let i = lo; i < tr.length && tr[i].t <= v.t1; i++) visTr.push(tr[i]);
  if (visTr.length) {
    const tref = percentile(visTr.map((t) => t.q), 0.95);
    const minQ = visTr.length > 4000 ? percentile(visTr.map((t) => t.q), 0.7) : 0;
    for (const t of visTr) {
      if (t.q < minQ) continue;
      const r = Math.max(1.5, Math.min(22, 3 * Math.sqrt(t.q / tref) * 2)) * dpr;
      ctx.beginPath(); ctx.arc(X(t.t), Y(t.p), r, 0, Math.PI * 2);
      ctx.fillStyle = t.buy ? 'rgba(34,197,94,.55)' : 'rgba(239,68,68,.55)';
      ctx.strokeStyle = t.buy ? '#22c55e' : '#ef4444'; ctx.lineWidth = dpr;
      ctx.fill(); ctx.stroke();
    }
  }
  ctx.restore();

  // оси
  ctx.fillStyle = '#111827'; ctx.fillRect(pw, 0, W - pw, H); ctx.fillRect(0, ph, W, H - ph);
  ctx.fillStyle = '#9aa6b8'; ctx.font = `${11 * dpr}px Segoe UI, sans-serif`; ctx.textBaseline = 'middle';
  const pStep = niceStep((v.pHi - v.pLo) / (ph / (32 * dpr)));
  for (let p = Math.ceil(v.pLo / pStep) * pStep; p <= v.pHi; p += pStep) {
    const y = Y(p);
    ctx.fillRect(pw, y, 4 * dpr, 1);
    ctx.fillText(fmtP(p, Math.min(pStep, ref.step)), pw + 6 * dpr, y);
  }
  // текущая цена
  const cur = S.cols[Math.max(0, colAt(v.t1))];
  if (cur) {
    const y = Y(cur.mid);
    ctx.fillStyle = '#1d4ed8'; ctx.fillRect(pw, y - 8 * dpr, W - pw, 16 * dpr);
    ctx.fillStyle = '#fff'; ctx.fillText(fmtP(cur.mid, ref.step / 100), pw + 4 * dpr, y);
  }
  ctx.fillStyle = '#9aa6b8'; ctx.textBaseline = 'top'; ctx.textAlign = 'center';
  const tSteps = [5e3, 1e4, 15e3, 3e4, 6e4, 12e4, 3e5, 6e5, 9e5, 18e5, 36e5];
  const tStep = tSteps.find((s) => s >= (v.t1 - v.t0) / (pw / (90 * dpr))) || 36e5;
  for (let t = Math.ceil(v.t0 / tStep) * tStep; t <= v.t1; t += tStep) {
    const x = X(t); ctx.fillRect(x, ph, 1, 4 * dpr);
    ctx.fillText(fmtTime(t, tStep < 6e4), x, ph + 5 * dpr);
  }
  ctx.textAlign = 'left';
  if (!S.live) {
    ctx.fillStyle = 'rgba(146,64,14,.9)'; ctx.fillRect(8 * dpr, 8 * dpr, 230 * dpr, 22 * dpr);
    ctx.fillStyle = '#fff'; ctx.textBaseline = 'middle';
    ctx.fillText(S.replay ? '📂 Просмотр записи' : '⏸ Пауза — двойной клик для онлайна', 14 * dpr, 19 * dpr);
  }
  return { v, X, Y, pw, ph, dpr, cur };
}

function drawDom(info) {
  const dpr = fitCanvas(dom);
  const ctx = dom.getContext('2d');
  const W = dom.width, H = dom.height;
  ctx.fillStyle = '#0b0f17'; ctx.fillRect(0, 0, W, H);
  if (!info || !info.cur) return;
  const col = info.cur, Y = info.Y, ph = info.ph;
  let mx = 0;
  const rows = [];
  const add = (idx, sz, buy) => {
    for (let i = 0; i < idx.length; i++) {
      const p = idx[i] * col.step;
      if (p < info.v.pLo || p > info.v.pHi) continue;
      rows.push([p, sz[i], buy]); if (sz[i] > mx) mx = sz[i];
    }
  };
  add(col.bi, col.bs, true); add(col.ai, col.as, false);
  const rowH = Math.abs(Y(0) - Y(col.step));
  ctx.font = `${10 * dpr}px Segoe UI, sans-serif`; ctx.textBaseline = 'middle';
  for (const [p, q, buy] of rows) {
    const y = Y(p), w = (q / mx) * (W - 4 * dpr);
    if (y < 0 || y > ph) continue;
    ctx.fillStyle = buy ? 'rgba(34,197,94,.45)' : 'rgba(239,68,68,.45)';
    ctx.fillRect(0, y - rowH / 2, w, Math.max(1, rowH - 1));
    if (rowH >= 11 * dpr) { ctx.fillStyle = '#d6dde8'; ctx.fillText(fmtQ(q), 4 * dpr, y); }
  }
  ctx.fillStyle = '#111827'; ctx.fillRect(0, ph, W, H - ph);
  ctx.fillStyle = '#7c8799'; ctx.textBaseline = 'top';
  ctx.fillText('Стакан сейчас', 6 * dpr, ph + 5 * dpr);
}

function drawImb(info) {
  const dpr = fitCanvas(imbc);
  const ctx = imbc.getContext('2d');
  const W = imbc.width, H = imbc.height;
  ctx.fillStyle = '#0b0f17'; ctx.fillRect(0, 0, W, H);
  if (!info) return;
  const pw = info.pw, v = info.v, X = info.X;
  const Y = (x) => H / 2 - x * (H / 2 - 6 * dpr);
  const th = settings.threshold / 100;
  ctx.fillStyle = '#111827'; ctx.fillRect(pw, 0, W - pw, H);
  ctx.strokeStyle = '#374151'; ctx.lineWidth = 1; ctx.setLineDash([4 * dpr, 4 * dpr]);
  for (const y of [Y(th), Y(-th)]) { ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(pw, y); ctx.stroke(); }
  ctx.setLineDash([]);
  ctx.beginPath(); ctx.moveTo(0, Y(0)); ctx.lineTo(pw, Y(0)); ctx.stroke();

  const i0 = Math.max(0, colAt(v.t0));
  const pts = [];
  for (let i = i0; i < S.cols.length && S.cols[i].t <= v.t1; i++) pts.push([X(S.cols[i].t), S.cols[i].imb]);
  if (pts.length > 1) {
    for (const [sign, color] of [[1, 'rgba(34,197,94,.35)'], [-1, 'rgba(239,68,68,.35)']]) {
      ctx.beginPath(); ctx.moveTo(pts[0][0], Y(0));
      for (const [x, val] of pts) ctx.lineTo(x, Y(sign > 0 ? Math.max(0, val) : Math.min(0, val)));
      ctx.lineTo(pts[pts.length - 1][0], Y(0)); ctx.closePath(); ctx.fillStyle = color; ctx.fill();
    }
    ctx.strokeStyle = '#d6dde8'; ctx.lineWidth = dpr; ctx.beginPath();
    pts.forEach(([x, val], i) => (i ? ctx.lineTo(x, Y(val)) : ctx.moveTo(x, Y(val))));
    ctx.stroke();
  }
  ctx.fillStyle = '#9aa6b8'; ctx.font = `${11 * dpr}px Segoe UI, sans-serif`; ctx.textBaseline = 'middle';
  ctx.fillText('покупатели', pw + 6 * dpr, 12 * dpr);
  ctx.fillText(`±${settings.threshold}%`, pw + 6 * dpr, Y(th));
  ctx.fillText('продавцы', pw + 6 * dpr, H - 12 * dpr);
  ctx.fillText(`Дисбаланс в пределах ±${settings.depth}% от цены`, 8 * dpr, 12 * dpr);
}

function updateStats(info) {
  const col = info && info.cur;
  if (!col) return;
  $('price').textContent = fmtP(col.mid, col.step / 100);
  $('spread').textContent = String(+(col.ba - col.bb).toPrecision(4));
  $('bidvol').textContent = `${fmtQ(col.bv)} (${fmtUsd(col.bv * col.mid)})`;
  $('askvol').textContent = `${fmtQ(col.av)} (${fmtUsd(col.av * col.mid)})`;
  const pct = col.imb * 100;
  $('imb').textContent = (pct > 0 ? '+' : '') + pct.toFixed(0) + '% ' + (pct > 5 ? 'покупатели' : pct < -5 ? 'продавцы' : 'равновесие');
  $('imb').className = pct > 5 ? 'buy' : pct < -5 ? 'sell' : '';
  const f = $('gauge-fill');
  f.style.background = pct >= 0 ? '#22c55e' : '#ef4444';
  f.style.width = Math.abs(pct) / 2 + '%';
  f.style.left = pct >= 0 ? '50%' : (50 - Math.abs(pct) / 2) + '%';
  const rec = S.cols.length ? S.cols[S.cols.length - 1].t - S.cols[0].t : 0;
  $('recorded').textContent = fmtDur(rec);
}

let lastBig = 0;
function frame() {
  const info = drawHeat();
  drawDom(info);
  drawImb(info);
  updateStats(info);
  const now = performance.now();
  if (info && info.cur && now - lastBig > 1000) { updateBigList(info.cur); lastBig = now; }
  setTimeout(() => requestAnimationFrame(frame), 100);
}

// ---------- мышь ----------
let drag = null;
heat.addEventListener('wheel', (e) => {
  e.preventDefault();
  const f = e.deltaY > 0 ? 1.15 : 1 / 1.15;
  if (e.shiftKey || e.ctrlKey) S.timeSpan = Math.max(15e3, Math.min(settings.keep * 60000, S.timeSpan * f));
  else S.priceHalf = Math.max(1e-9, S.priceHalf * f);
}, { passive: false });
heat.addEventListener('mousedown', (e) => {
  const v = view();
  drag = { x: e.clientX, y: e.clientY, t1: v.t1, c: S.priceCenter, moved: false };
});
window.addEventListener('mouseup', () => { drag = null; });
window.addEventListener('mousemove', (e) => {
  if (drag) {
    const dx = e.clientX - drag.x, dy = e.clientY - drag.y;
    if (!drag.moved && Math.abs(dx) + Math.abs(dy) < 4) return;
    drag.moved = true;
    const pw = heat.clientWidth - AXIS_R, ph = heat.clientHeight - AXIS_B;
    if (Math.abs(dx) > 2) {
      setLive(false);
      const last = S.cols.length ? S.cols[S.cols.length - 1].t : Date.now();
      S.viewEnd = Math.min(last, drag.t1 - dx / pw * S.timeSpan);
    }
    if (Math.abs(dy) > 2) { S.autoCenter = false; S.priceCenter = drag.c + dy / ph * S.priceHalf * 2; }
  }
  showTip(e);
});
heat.addEventListener('mouseleave', () => { $('tip').hidden = true; });
heat.addEventListener('dblclick', () => {
  S.autoCenter = true;
  if (!S.replay) setLive(true);
});

function showTip(e) {
  const tip = $('tip');
  const r = heat.getBoundingClientRect();
  const x = e.clientX - r.left, y = e.clientY - r.top;
  const pw = r.width - AXIS_R, ph = r.height - AXIS_B;
  if (e.target !== heat || x < 0 || y < 0 || x > pw || y > ph || !S.cols.length) { tip.hidden = true; return; }
  const v = view();
  const t = v.t0 + (x / pw) * (v.t1 - v.t0);
  const p = v.pHi - (y / ph) * (v.pHi - v.pLo);
  const ci = colAt(t); if (ci < 0) { tip.hidden = true; return; }
  const col = S.cols[ci];
  const ib = Math.floor(p / col.step), ia = Math.ceil(p / col.step);
  let q = 0, side = '';
  if (p <= col.mid) { const k = col.bi.indexOf(ib); if (k >= 0) { q = col.bs[k]; side = 'покупка'; } }
  else { const k = col.ai.indexOf(ia); if (k >= 0) { q = col.as[k]; side = 'продажа'; } }
  tip.textContent = `${fmtTime(t)} · ${fmtP(p, col.step)}` + (q ? ` · ${side}: ${fmtQ(q)} (${fmtUsd(q * p)})` : '');
  tip.hidden = false;
  tip.style.left = Math.min(x + 14, r.width - tip.offsetWidth - 4) + 'px';
  tip.style.top = Math.max(0, y - 30) + 'px';
}

// ---------- кнопки ----------
function setStatus(cls, text) { const s = $('status'); s.className = 'status ' + cls; s.textContent = text; }

function setLive(on) {
  if (S.live === on) return;
  S.live = on;
  if (!on && !S.viewEnd) S.viewEnd = S.cols.length ? S.cols[S.cols.length - 1].t : Date.now();
  if (!on) { const v = S.cols.length ? S.cols[S.cols.length - 1].t : Date.now(); if (S.viewEnd > v) S.viewEnd = v; }
  $('live').textContent = on ? '⏸ Пауза' : '▶ Онлайн';
}

function connect() {
  if (S.feed) S.feed.stop();
  settings.exchange = $('exchange').value;
  settings.symbol = $('symbol').value.trim().toUpperCase().replace(/[^A-Z0-9]/g, '');
  $('symbol').value = settings.symbol;
  saveSettings();
  S.replay = false; S.cols = []; S.trades = []; S.bigSeen.clear(); S.imbState = 0;
  S.bids.clear(); S.asks.clear(); S.priceHalf = 0; S.step = 0; S.autoCenter = true;
  S.viewEnd = 0; S.live = false; setLive(true);
  const name = $('exchange').selectedOptions[0].textContent;
  S.feed = new Feed(settings.exchange, settings.symbol,
    () => setStatus('on', `● ${name} · ${settings.symbol} · идёт запись`), setStatus);
  S.feed.start();
  document.title = `${settings.symbol} — Stakan Radar`;
}

$('connect').onclick = connect;
$('symbol').addEventListener('keydown', (e) => { if (e.key === 'Enter') connect(); });
$('live').onclick = () => {
  if (S.replay) { connect(); return; }
  if (S.live) { S.viewEnd = 0; setLive(false); } else { S.autoCenter = true; setLive(true); }
};

for (const id of ['step', 'depth', 'threshold', 'bigmult', 'keep']) {
  $(id).value = settings[id];
  $(id).addEventListener('change', () => {
    const val = $(id).value.trim();
    settings[id] = id === 'step' ? (parseFloat(val.replace(',', '.')) > 0 ? val : 'авто') : (parseFloat(val) || settings[id]);
    $(id).value = settings[id];
    if (id === 'step') S.step = 0;
    saveSettings();
  });
}
$('sound').checked = settings.sound;
$('sound').onchange = () => { settings.sound = $('sound').checked; saveSettings(); if (settings.sound) beep(true); };
$('exchange').value = settings.exchange;
$('symbol').value = settings.symbol;

$('save').onclick = () => {
  if (!S.cols.length) { alert('Пока нечего сохранять — подключитесь и подождите немного.'); return; }
  const out = {
    app: 'stakan-radar', version: 1,
    exchange: settings.exchange, symbol: settings.symbol,
    cols: S.cols.map((c) => ({
      t: c.t, mid: c.mid, bb: c.bb, ba: c.ba, step: c.step, imb: +c.imb.toFixed(4), bv: c.bv, av: c.av,
      bi: Array.from(c.bi), bs: Array.from(c.bs, (x) => +x.toPrecision(6)),
      ai: Array.from(c.ai), as: Array.from(c.as, (x) => +x.toPrecision(6)),
    })),
    trades: S.trades,
  };
  const blob = new Blob([JSON.stringify(out)], { type: 'application/json' });
  const a = document.createElement('a');
  const d = new Date();
  a.download = `${settings.symbol}_${d.toISOString().slice(0, 16).replace(/[:T]/g, '-')}.json`;
  a.href = URL.createObjectURL(blob); a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 5000);
};

$('open').onclick = () => $('file').click();
$('file').onchange = async () => {
  const f = $('file').files[0]; if (!f) return;
  try {
    const d = JSON.parse(await f.text());
    if (d.app !== 'stakan-radar' || !Array.isArray(d.cols) || !d.cols.length) throw new Error('bad');
    if (S.feed) { S.feed.stop(); S.feed = null; }
    S.replay = true;
    S.cols = d.cols.map((c) => ({ ...c, bi: Int32Array.from(c.bi), bs: Float32Array.from(c.bs), ai: Int32Array.from(c.ai), as: Float32Array.from(c.as) }));
    S.trades = d.trades || [];
    const last = S.cols[S.cols.length - 1];
    S.priceHalf = last.mid * 0.004; S.autoCenter = true; S.bigSeen.clear();
    S.live = true; S.viewEnd = last.t; setLive(false); S.viewEnd = last.t;
    $('live').textContent = '▶ Онлайн';
    setStatus('rec', `📂 Запись ${d.symbol}, ${fmtTime(S.cols[0].t, false)}–${fmtTime(last.t, false)}`);
  } catch (_) {
    alert('Не удалось открыть файл. Нужен файл, сохранённый этой программой.');
  }
  $('file').value = '';
};

setInterval(takeColumn, COL_MS);
requestAnimationFrame(frame);
