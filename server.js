// BlastX backend 10.0 (NiftyDojo data API 1). Dhan is primary, Angel One is the backup. Node 22+, no packages.
// One backend for BlastX V6 (chart, Blast, RD, Radar tab, analyst), Sudhir Pro Desk and Index Radar.
// 11.0: adds the BlastX bot (/bot/*). It sends REAL Dhan orders only when BOT_MODE=live; default is dry run. Old order routes still refuse.
// Compatibility rule for later versions: never rename or remove a route, field or variable; only add.
const http = require('http'), crypto = require('crypto');
const VERSION = 'data-12.0-xblast', API = 1, E = process.env;
// 12.0 XBlast adds (nothing renamed or removed): 1-minute order-flow recorder for NIFTY + SENSEX near futures and the Rec5 option strikes: buy vol / sell vol (trade side from bid/ask), OFI from the 5-level book, book imbalance, OI, total buy/sell qty, in DATA_DIR/BlastX-flow-*.ndjson; routes /flow, /flowdays, /flowcsv, /flowstatus; status page line. Data for real CVD, order flow and futures-lead tests.
// 11.9.4 adds (nothing renamed or removed): 5-second recorder (NIFTY + SENSEX ATM +-15, LTP/bid/ask/volume/OI/IV) in DATA_DIR/BlastX-5s-*.ndjson, routes /rec5, /rec5days, /rec5csv, /rec5status; status page line.
// 11.8.1 adds (nothing renamed or removed): /realrange (Dhan expired options for up to 31 days in one go, per leg, gzip, no disk cache) for History Exporter's 5-year bulk download.
// 11.4.1 adds (nothing renamed or removed): /idx1m (index 1-min OHLC from Dhan for any past date range, for History Exporter).
// 9.1 adds (nothing renamed or removed): /stream (live push of book + tape, Server-Sent Events) and /micro (per-second rows for the app's micro score).
// 9.2 adds (nothing renamed or removed): /radar/stocks, /radar/chain, /radar/deals, /radar/participants, /radar/fiidii for the Index Radar app.
// 10.0 adds (nothing renamed or removed): NIFTY 50 list built in, NIFTY 50 prices on the live feed, /radar/pulse, /analyst, /radar/live (event stream every 2 s).
const CFG = {
  port: +E.PORT || 3000, appKey: E.APP_KEY || '',
  dhan: { id: E.DHAN_CLIENT_ID || '', pin: E.DHAN_PIN || '', totp: E.DHAN_TOTP_SECRET || '', token: E.DHAN_ACCESS_TOKEN || '' },
  angel: { key: E.ANGEL_API_KEY || E.API_KEY || '', code: E.ANGEL_CLIENT_CODE || E.CLIENT_CODE || '', pin: E.ANGEL_PIN || E.PIN || '', totp: E.ANGEL_TOTP_SECRET || E.TOTP_SECRET || '' },
  // overridable only so the server can be tested against a fake broker
  url: { dapi: E.DHAN_API || 'https://api.dhan.co/v2', dauth: E.DHAN_AUTH || 'https://auth.dhan.co', dcsv: E.DHAN_MASTER || 'https://images.dhan.co/api-data/api-scrip-master.csv',
    feed: E.DHAN_FEED || 'wss://api-feed.dhan.co', d200: E.DHAN_DEPTH || 'wss://full-depth-api.dhan.co/',
    aapi: E.ANGEL_API || 'https://apiconnect.angelone.in', amaster: E.ANGEL_MASTER || 'https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json' }
};
const INDEX = {
  NIFTY: { id: 13, step: 50, lot: 65, fno: 'NSE_FNO', exch: 'NSE', aSeg: 'NSE', aFno: 'NFO', aTok: '99926000' },
  SENSEX: { id: 51, step: 100, lot: 20, fno: 'BSE_FNO', exch: 'BSE', aSeg: 'BSE', aFno: 'BFO', aTok: '99919000' }
};
const VIX = { dhan: +E.VIX_SECURITY_ID || 21, angel: '99926017' };
/* 11.8: index ids, strike step and lot size can be set from env (defaults are Dhan's current values) */
for (const ix of ['NIFTY', 'SENSEX']) { const I = INDEX[ix]; if (+E[ix + '_SECURITY_ID']) I.id = +E[ix + '_SECURITY_ID']; if (+E[ix + '_STRIKE_STEP']) I.step = +E[ix + '_STRIKE_STEP']; if (+E[ix + '_LOT_SIZE']) I.lot = +E[ix + '_LOT_SIZE']; if (E[ix + '_FNO_SEGMENT']) I.fno = E[ix + '_FNO_SEGMENT']; }
const FEED_ON = String(E.ENABLE_DHAN_FEED || 'true').toLowerCase() !== 'false', DEPTH_ON = String(E.ENABLE_200_DEPTH || 'true').toLowerCase() !== 'false';
const MAX_SUBS = Math.max(10, Math.min(5000, +E.MAX_SUBSCRIPTIONS || 400)), MAX_BOOKS = Math.max(1, Math.min(20, +E.MAX_DEPTH_BOOKS || 3)), TICK_BUF = Math.max(50, Math.min(5000, +E.TICK_BUFFER_SIZE || 300));
const ST18 = { ticks: 0, packets: 0, since: Date.now() };
const sleep = ms => new Promise(r => setTimeout(r, ms));
const istDate = (t = Date.now()) => new Date(t + 19800000).toISOString().slice(0, 10);
const istStamp = t => new Date(t + 19800000).toISOString().slice(0, 16).replace('T', ' ');
const num = v => Number.isFinite(+v) ? +v : 0;
const log = (...a) => console.log(istStamp(Date.now()), ...a);

/* ---------- helpers: one-at-a-time spacing, short cache, TOTP ---------- */
const lanes = {};
function spaced(name, gap, fn) {
  const l = lanes[name] || (lanes[name] = { tail: Promise.resolve(), last: 0 });
  const run = l.tail.then(async () => { const w = l.last + gap - Date.now(); if (w > 0) await sleep(w); l.last = Date.now(); return fn(); });
  l.tail = run.catch(() => {});
  return run;
}
const cache = new Map();
function cached(key, ttl, fn) {
  let c = cache.get(key);
  if (c && (c.busy || Date.now() - c.at < ttl)) return c.p;
  c = { at: Date.now(), busy: true };
  c.p = fn().then(v => { c.busy = false; c.at = Date.now(); return v; }, e => { cache.delete(key); throw e; });
  cache.set(key, c);
  if (cache.size > 300) cache.delete(cache.keys().next().value);
  return c.p;
}
function totp(secret) {
  const A = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
  let bits = '';
  for (const ch of secret.replace(/[\s=-]/g, '').toUpperCase()) { const i = A.indexOf(ch); if (i < 0) throw new Error('TOTP secret is not a base32 key'); bits += i.toString(2).padStart(5, '0'); }
  const key = Buffer.from((bits.match(/.{8}/g) || []).map(b => parseInt(b, 2)));
  const msg = Buffer.alloc(8); msg.writeBigUInt64BE(BigInt(Math.floor(Date.now() / 30000)));
  const h = crypto.createHmac('sha1', key).update(msg).digest(), o = h[19] & 15;
  return String((h.readUInt32BE(o) & 0x7fffffff) % 1e6).padStart(6, '0');
}
async function getJson(url, opt = {}) {
  const r = await fetch(url, Object.assign({ signal: AbortSignal.timeout(15000) }, opt));
  const text = await r.text();
  let j; try { j = JSON.parse(text); } catch (e) { throw Object.assign(new Error('HTTP ' + r.status + ' with no JSON'), { status: r.status }); }
  if (!r.ok) throw Object.assign(new Error(j.errorMessage || j.message || j.errorType || 'HTTP ' + r.status), { status: r.status, code: j.errorCode });
  return j;
}
async function eachPiece(url, sep, fn) { // reads a very large file piece by piece, so memory stays small
  const r = await fetch(url, { signal: AbortSignal.timeout(120000) });
  if (!r.ok) throw new Error('Instrument list HTTP ' + r.status);
  const dec = new TextDecoder(); let rest = '';
  for await (const chunk of r.body) { rest += dec.decode(chunk, { stream: true }); const parts = rest.split(sep); rest = parts.pop(); parts.forEach(fn); }
  if (rest) fn(rest);
}

/* ---------- Dhan ---------- */
const dh = { token: CFG.dhan.token, err: '', triedAt: 0, login: null, downUntil: 0, master: null, masterDay: '', masterP: null };
const dhanOn = () => !!(CFG.dhan.id && (CFG.dhan.token || (CFG.dhan.pin && CFG.dhan.totp)));
async function dhanLogin() {
  if (dh.token) return dh.token;
  if (dh.login) return dh.login;
  if (!CFG.dhan.pin || !CFG.dhan.totp) throw new Error('Dhan access token expired. Set DHAN_PIN and DHAN_TOTP_SECRET');
  if (Date.now() - dh.triedAt < 150000) throw new Error(dh.err || 'Waiting before the next Dhan login');
  dh.triedAt = Date.now();
  dh.login = (async () => {
    const q = new URLSearchParams({ dhanClientId: CFG.dhan.id, pin: CFG.dhan.pin, totp: totp(CFG.dhan.totp) });
    const j = await getJson(CFG.url.dauth + '/app/generateAccessToken?' + q, { method: 'POST' });
    if (!j.accessToken) throw new Error(j.message || j.errorMessage || 'Dhan login refused');
    dh.token = j.accessToken; dh.err = ''; log('Dhan login ok'); return dh.token;
  })().catch(e => { dh.err = 'Dhan login: ' + e.message; throw new Error(dh.err); }).finally(() => { dh.login = null; });
  return dh.login;
}
async function dhan(path, body, lane, gap) {
  const token = await dhanLogin();
  return spaced(lane, gap, async () => {
    try {
      return await getJson(CFG.url.dapi + path, { method: 'POST', headers: { 'access-token': token, 'client-id': CFG.dhan.id, 'Content-Type': 'application/json', Accept: 'application/json' }, body: JSON.stringify(body) });
    } catch (e) {
      if (e.status == 401 || e.code == 'DH-901') { if (dh.token == token) { dh.token = ''; closeSockets(); } dh.err = 'Dhan token rejected'; }
      throw e;
    }
  });
}
function dhanMaster() {
  if (dh.master && dh.masterDay == istDate()) return Promise.resolve(dh.master);
  if (dh.masterP) return dh.masterP;
  dh.masterP = (async () => {
    const m = { opt: {}, fut: {}, eq: {} }; let head = null;
    await eachPiece(CFG.url.dcsv, '\n', line => {
      const c = line.replace(/\r$/, '').split(',');
      if (!head) { head = {}; c.forEach((h, i) => head[h.trim()] = i); return; }
      const inst = c[head.SEM_INSTRUMENT_NAME];
      if (inst == 'EQUITY') { // 9.2: NSE cash stocks for the radar (symbol -> security id)
        if (c[head.SEM_EXM_EXCH_ID] == 'NSE' && (head.SEM_SERIES == null || (c[head.SEM_SERIES] || 'EQ').trim() == 'EQ')) m.eq[(c[head.SEM_TRADING_SYMBOL] || '').trim().toUpperCase()] = c[head.SEM_SMST_SECURITY_ID];
        return;
      }
      if (inst != 'OPTIDX' && inst != 'FUTIDX') return;
      const name = (c[head.SEM_TRADING_SYMBOL] || '').split('-')[0], I = INDEX[name];
      if (!I || c[head.SEM_EXM_EXCH_ID] != I.exch) return;
      const exp = c[head.SEM_EXPIRY_DATE].slice(0, 10), id = c[head.SEM_SMST_SECURITY_ID];
      if (inst == 'FUTIDX') (m.fut[name] || (m.fut[name] = [])).push({ exp, id });
      else m.opt[[name, exp, Math.round(+c[head.SEM_STRIKE_PRICE]), c[head.SEM_OPTION_TYPE]].join()] = id;
    });
    if (!Object.keys(m.opt).length) throw new Error('Dhan instrument list had no index options');
    for (const k in m.fut) m.fut[k].sort((a, b) => a.exp.localeCompare(b.exp));
    dh.master = m; dh.masterDay = istDate(); return m;
  })().finally(() => { dh.masterP = null; });
  return dh.masterP;
}
const dhanExpiries = I => cached('dx' + I, 3600000, async () => {
  const j = await dhan('/optionchain/expirylist', { UnderlyingScrip: INDEX[I].id, UnderlyingSeg: 'IDX_I' }, 'dchainx' + I, 3100);
  const list = (j.data || []).filter(d => d >= istDate()).sort();
  if (!list.length) throw new Error('Dhan sent no expiry dates');
  return list;
});
const dhanIndexQuotes = () => cached('diq', 2500, async () => {
  const j = await dhan('/marketfeed/quote', { IDX_I: [INDEX.NIFTY.id, INDEX.SENSEX.id, VIX.dhan] }, 'dquote', 1100);
  return (j.data && j.data.IDX_I) || {};
});
async function dhanState(index, wanted) {
  const I = INDEX[index], expiries = await dhanExpiries(index);
  const expiry = expiries.includes(wanted) ? wanted : expiries[0];
  const [chain, quotes] = await Promise.all([
    cached('dc' + index + expiry, 3000, async () => (await dhan('/optionchain', { UnderlyingScrip: I.id, UnderlyingSeg: 'IDX_I', Expiry: expiry }, 'dchain' + index + expiry, 3100)).data),
    dhanIndexQuotes()]);
  const q = quotes[I.id] || {}, spot = num(q.last_price) || num(chain.last_price), ohlc = q.ohlc || {};
  if (!spot) throw new Error('Dhan sent no index price');
  const atm = Math.round(spot / I.step) * I.step, byStrike = {};
  for (const k in chain.oc) byStrike[Math.round(+k)] = chain.oc[k];
  const leg = o => o && { ltp: num(o.last_price), bid: num(o.top_bid_price), ask: num(o.top_ask_price), oi: num(o.oi), poi: num(o.previous_oi), vol: num(o.volume), prev: num(o.previous_close_price), iv: num(o.implied_volatility) };
  const rows = [];
  for (let k = atm - 20 * I.step; k <= atm + 20 * I.step; k += I.step) { const s = byStrike[k]; if (s) rows.push({ k, CE: leg(s.ce), PE: leg(s.pe) }); }
  if (!rows.length) throw new Error('Dhan option chain is empty');
  return { spot, prev: num(ohlc.close) || spot, open: num(ohlc.open) || spot, high: num(ohlc.high) || spot, low: num(ohlc.low) || spot, vix: num((quotes[VIX.dhan] || {}).last_price), expiry, expiries, rows };
}
async function dhanInstrument(index, type, strike, expiry) {
  const I = INDEX[index];
  if (type == 'IDX') return { id: String(I.id), seg: 'IDX_I', inst: 'INDEX' };
  const m = await dhanMaster();
  if (type == 'FUT') { const f = (m.fut[index] || []).find(x => x.exp >= istDate()); if (!f) throw new Error('No future found'); return { id: f.id, seg: I.fno, inst: 'FUTIDX' }; }
  const exp = expiry || (await dhanExpiries(index))[0], id = m.opt[[index, exp, Math.round(strike), type].join()];
  if (!id) { for (const [sid, t] of TK.map) if (t.u === index && +t.k === Math.round(strike) && t.ty === type && t.exp === exp) return { id: sid, seg: I.fno, inst: 'OPTIDX' }; } // 11.9.3: ids seen during the day
  if (!id) throw new Error('No ' + index + ' ' + strike + ' ' + type + ' for ' + exp);
  return { id, seg: I.fno, inst: 'OPTIDX' };
}
async function dhanCandles(index, type, strike, expiry) {
  const x = await dhanInstrument(index, type, strike, expiry), now = Date.now();
  const j = await dhan('/charts/intraday', { securityId: x.id, exchangeSegment: x.seg, instrument: x.inst, interval: '1', oi: false, fromDate: istDate(now - 7 * 864e5) + ' 09:15:00', toDate: istStamp(now + 60000) + ':00' }, 'dhist', 250);
  return (j.timestamp || []).map((t, i) => [t, j.open[i], j.high[i], j.low[i], j.close[i], (j.volume || [])[i] || 0]);
}


/* ---------- 10.1: real old-day option data (Dhan expired options, /charts/rollingoption) ---------- */
const realMem = new Map();
const REAL_U = { NIFTY: { id: '13', seg: 'NSE_FNO', step: 50 }, SENSEX: { id: '51', seg: 'BSE_FNO', step: 100 } };
async function realDay(index, date, width, ec) {
  const U = REAL_U[index]; if (!U) throw Object.assign(new Error('index NIFTY ya SENSEX'), { status: 400 });
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) throw Object.assign(new Error('date YYYY-MM-DD'), { status: 400 });
  const own = dayLoad(index, date); if (own) return own;
  const key = [index, date, width, ec].join('|');
  if (realMem.has(key)) return realMem.get(key);
  const fp = '/tmp/realday-' + key.replace(/\|/g, '_') + '.json';
  try { const j = JSON.parse(require('fs').readFileSync(fp, 'utf8')); realMem.set(key, j); return j; } catch (e) {}
  const next = istDate(Date.parse(date + 'T12:00:00+05:30') + 864e5), K = {}, spot = new Map(); let calls = 0, fails = 0, lastErr = '';
  for (let r = -width; r <= width; r++) for (const ot of ['CALL', 'PUT']) {
    const strike = r === 0 ? 'ATM' : (r > 0 ? 'ATM+' + r : 'ATM' + r);
    try {
      calls++;
      const j = await dhan('/charts/rollingoption', { exchangeSegment: U.seg, interval: '1', securityId: +U.id, instrument: 'OPTIDX', expiryFlag: 'WEEK', expiryCode: ec, strike, drvOptionType: ot, requiredData: ['open', 'high', 'low', 'close', 'volume', 'oi', 'iv', 'strike', 'spot'], fromDate: date, toDate: next }, 'dhist', 260);
      const d = j && j.data ? (j.data.ce || j.data.pe || j.data) : null; if (!d || !d.timestamp) continue;
      const ty = ot === 'CALL' ? 'CE' : 'PE';
      d.timestamp.forEach((t, i) => {
        const tt = t < 1e12 ? t * 1000 : t; if (istDate(tt) !== date) return;
        const k = Math.round(+d.strike[i] / U.step) * U.step; if (!(k > 0)) return;
        (K[k + ty] = K[k + ty] || []).push([tt, +d.open[i], +d.high[i], +d.low[i], +d.close[i], +(d.volume || [])[i] || 0, +(d.oi || [])[i] || 0, +(d.iv || [])[i] || 0]);
        if (d.spot && d.spot[i] > 0) spot.set(tt, +d.spot[i]);
      });
    } catch (e) { fails++; lastErr = e.message || String(e); }
  }
  for (const k in K) { const m = new Map(); for (const b of K[k]) m.set(b[0], b); K[k] = [...m.values()].sort((a, b) => a[0] - b[0]); }
  const out = { ok: Object.keys(K).length > 0, real: true, index, date, step: U.step, calls, fails, err: fails ? lastErr : '', spot: [...spot.entries()].sort((a, b) => a[0] - b[0]), k: K };
  if (out.ok) { realMem.set(key, out); if (realMem.size > 12) realMem.delete(realMem.keys().next().value); try { require('fs').writeFileSync(fp, JSON.stringify(out)); } catch (e) {} }
  return out;
}

/* ---------- 11.8.1: many days of real expired-option data in one go (History Exporter bulk). One Dhan call per leg per window,
   so 5 years needs about 20x fewer calls than day by day. Nothing is written to disk; only what Dhan returns is sent back. ---------- */
async function realRange(index, from, to, width, ec, flag) {
  const U = REAL_U[index]; if (!U) throw Object.assign(new Error('index NIFTY ya SENSEX'), { status: 400 });
  const next = istDate(Date.parse(to + 'T12:00:00+05:30') + 864e5), D = {}; let calls = 0, fails = 0, lastErr = '', empty = 0;
  for (let r = -width; r <= width; r++) for (const ot of ['CALL', 'PUT']) {
    const strike = r === 0 ? 'ATM' : (r > 0 ? 'ATM+' + r : 'ATM' + r), ty = ot === 'CALL' ? 'CE' : 'PE';
    let j = null;
    for (let a = 0; a < 4; a++) {
      try { calls++; j = await dhan('/charts/rollingoption', { exchangeSegment: U.seg, interval: '1', securityId: +U.id, instrument: 'OPTIDX', expiryFlag: flag, expiryCode: ec, strike, drvOptionType: ot, requiredData: ['open', 'high', 'low', 'close', 'volume', 'oi', 'iv', 'strike', 'spot'], fromDate: from, toDate: next }, 'dhist', 260); lastErr = ''; break; }
      catch (e) { lastErr = e.message || String(e); if (e.status == 429 || e.status >= 500 || /timeout|aborted|fetch failed/i.test(lastErr)) { await sleep(3000 * (a + 1)); continue; } break; }
    }
    if (lastErr) { fails++; continue; }
    const d = j && j.data ? (j.data.ce || j.data.pe || j.data) : null; if (!d || !d.timestamp || !d.timestamp.length) { empty++; continue; }
    d.timestamp.forEach((t, i) => {
      const tt = t < 1e12 ? t * 1000 : t, day = istDate(tt); if (day < from || day > to) return;
      const k = Math.round(+d.strike[i] / U.step) * U.step; if (!(k > 0)) return;
      const X = D[day] || (D[day] = { k: {}, spot: {} });
      (X.k[k + ty] = X.k[k + ty] || []).push([tt, +d.open[i], +d.high[i], +d.low[i], +d.close[i], +(d.volume || [])[i] || 0, +(d.oi || [])[i] || 0, +(d.iv || [])[i] || 0]);
      if (d.spot && d.spot[i] > 0) X.spot[tt] = +d.spot[i];
    });
  }
  const days = {};
  for (const day of Object.keys(D).sort()) { const X = D[day], K = {};
    for (const key in X.k) { const m = new Map(); for (const b of X.k[key]) m.set(b[0], b); K[key] = [...m.values()].sort((a, b) => a[0] - b[0]); }
    days[day] = { k: K, spot: Object.entries(X.spot).map(([t, v]) => [+t, v]).sort((a, b) => a[0] - b[0]) }; }
  return { ok: true, real: true, index, from, to, step: U.step, flag, ec, width, calls, fails, empty, err: fails ? lastErr : '', days };
}

/* ---------- 11.2: daily 1-minute option CSV, built on this server after the close (NIFTY + SENSEX, strikes around the day's range) ---------- */
const DATA_DIR = E.DATA_DIR || require('path').join(process.cwd(), 'data');
try { require('fs').mkdirSync(DATA_DIR, { recursive: true }); } catch (e) {}
const dayPath = (index, date, ext) => require('path').join(DATA_DIR, 'BlastX-1min-' + index + '-' + date + '.' + ext);
function dayLoad(index, date) { try { const j = JSON.parse(require('fs').readFileSync(dayPath(index, date, 'json'), 'utf8')); return j && j.ok ? j : null; } catch (e) { return null; } }
const dayJobs = new Map();
async function dhanDayBars(x, date, oi) {
  const j = await dhan('/charts/intraday', { securityId: x.id, exchangeSegment: x.seg, instrument: x.inst, interval: '1', oi: !!oi, fromDate: date + ' 09:15:00', toDate: date + ' 15:31:00' }, 'dhist', 260);
  const O = j.open_interest || j.oi || [];
  return (j.timestamp || []).map((t, i) => [t < 1e12 ? t * 1000 : t, +j.open[i], +j.high[i], +j.low[i], +j.close[i], +(j.volume || [])[i] || 0, +O[i] || 0]).filter(b => istDate(b[0]) === date);
}
async function dayBuild(index, date, width) {
  const I = INDEX[index]; if (!I) throw Object.assign(new Error('index NIFTY ya SENSEX'), { status: 400 });
  date = date || istDate(); width = Math.max(4, Math.min(15, +width || 8));
  const idx = await dhanDayBars({ id: String(I.id), seg: 'IDX_I', inst: 'INDEX' }, date, false);
  if (!idx.length) throw new Error(index + ' ' + date + ': index ki 1-min candle nahi mili');
  const lo = Math.min(...idx.map(b => b[3])), hi = Math.max(...idx.map(b => b[2]));
  const ch = RAD.chain.day === date ? RAD.chain[index] : [], ivAt = new Map();
  const oiAt = new Map(); for (const smp of ch) for (const r of smp.rows) { ivAt.set(smp.t + '|' + r[0] + 'CE', r[4]); ivAt.set(smp.t + '|' + r[0] + 'PE', r[8]); oiAt.set(smp.t + '|' + r[0] + 'CE', r[3]); oiAt.set(smp.t + '|' + r[0] + 'PE', r[7]); }
  let expiry = (ch.length && ch[ch.length - 1].expiry) || (TP.day === date && TP.exp[index]) || '';
  if (!expiry) { try { const L = await dhanExpiries(index); expiry = L.includes(date) ? date : L[0]; } catch (e) {} } // 11.9.3: the chain's own expiry wins (after the close Dhan may already list next week)
  const dow = new Date(date + 'T12:00:00+05:30').getUTCDay(); if (expiry > date && ((index === 'SENSEX' && dow === 4) || (index === 'NIFTY' && dow === 2))) { try { const m = await dhanMaster(); if (Object.keys(m.opt).some(k => k.startsWith(index + ',' + date + ','))) expiry = date; } catch (e) {} }
  const k0 = Math.floor(lo / I.step) * I.step - width * I.step, k1 = Math.ceil(hi / I.step) * I.step + width * I.step, K = {}; let calls = 0, fails = 0, lastErr = '';
  for (let k = k0; k <= k1; k += I.step) for (const ty of ['CE', 'PE']) {
    try { calls++; const x = await dhanInstrument(index, ty, k, expiry); const B = await dhanDayBars(x, date, true); if (B.length) K[k + ty] = B.map(b => { const mk = istStamp(b[0]).slice(11, 16) + '|' + k + ty; return [b[0], b[1], b[2], b[3], b[4], b[5], b[6] || +oiAt.get(mk) || 0, +ivAt.get(mk) || 0]; }); }
    catch (e) { fails++; lastErr = e.message || String(e); }
  }
  let out = { ok: Object.keys(K).length > 0, real: true, own: true, index, date, expiry, step: I.step, calls, fails, err: fails ? lastErr : '', spot: idx.map(b => [b[0], b[4]]), idx: idx.map(b => b.slice(0, 5)), k: K };
  if (Object.keys(K).length < 8) { // 11.9.3: expiry-day contracts gone from the instrument list -> Dhan expired-options data (ATM +-10, 1-min OHLC, volume, OI, IV, spot)
    try { const R = await realDay(index, date, 10, 1); if (R && R.ok && Object.keys(R.k).length > Object.keys(K).length) { out = { ok: true, real: true, own: true, index, date, expiry, step: I.step, calls: calls + R.calls, fails, err: '', src: 'dhan-expired', spot: R.spot.length ? R.spot : out.spot, idx: out.idx, k: R.k }; log('[day] used expired-options data', index, date, Object.keys(R.k).length); } } catch (e) { lastErr = lastErr || e.message; } }
  if (!out.ok) throw new Error(index + ' ' + date + ': option candle nahi mili (' + lastErr + ')');
  const K2 = out.k;
  const r2 = v => Math.round(+v * 100) / 100, sp = new Map(out.spot), L = ['date,time,index,strike,type,open,high,low,close,volume,oi,iv,spot'];
  for (const b of idx) L.push([date, istStamp(b[0]).slice(11, 16), index, 0, 'IDX', r2(b[1]), r2(b[2]), r2(b[3]), r2(b[4]), 0, 0, 0, r2(b[4])].join(','));
  const rows = []; for (const key in K2) { const k = +key.slice(0, -2), ty = key.slice(-2); for (const b of K2[key]) rows.push([b[0], k, ty, b]); }
  rows.sort((a, b) => a[0] - b[0] || a[1] - b[1] || (a[2] < b[2] ? -1 : 1));
  for (const [t, k, ty, b] of rows) L.push([date, istStamp(t).slice(11, 16), index, k, ty, r2(b[1]), r2(b[2]), r2(b[3]), r2(b[4]), b[5], b[6], r2(b[7]), sp.has(t) ? r2(sp.get(t)) : ''].join(','));
  const fs = require('fs'); fs.writeFileSync(dayPath(index, date, 'csv'), L.join('\n') + '\n'); fs.writeFileSync(dayPath(index, date, 'json'), JSON.stringify(out));
  log('[day] saved', index, date, Object.keys(K2).length, 'strike-legs', calls, 'calls', fails, 'fails', out.src || '');
  return { ok: true, index, date, legs: Object.keys(K2).length, rows: L.length - 1, fails, src: out.src || 'dhan-intraday' };
}
function dayList() { try { return require('fs').readdirSync(DATA_DIR).filter(f => /^BlastX-1min-.*\.csv$/.test(f)).sort().reverse().slice(0, 120).map(f => { const m = f.match(/^BlastX-1min-(\w+)-(\d{4}-\d{2}-\d{2})\.csv$/); return m ? { index: m[1], date: m[2], file: f, kb: Math.round(require('fs').statSync(require('path').join(DATA_DIR, f)).size / 1024) } : null; }).filter(Boolean); } catch (e) { return []; } }
function dayRun(index, date, width) { const key = index + '|' + date; if (dayJobs.has(key)) return dayJobs.get(key); const p = dayBuild(index, date, width).finally(() => setTimeout(() => dayJobs.delete(key), 1000)); dayJobs.set(key, p); return p; }
const dayAuto = { done: {}, tried: {}, err: {} };
function prevWorkday(d) { let t = Date.parse(d + 'T12:00:00+05:30'); do { t -= 864e5; } while ([0, 6].includes(new Date(t).getUTCDay())); return istDate(t); }
setInterval(() => { const n = istNow(), wd = n.getUTCDay(), hm = n.toISOString().slice(11, 16), today = istDate(); if (!dhanOn() || !dh.token) return; // 11.9.3: each index retried every 10 min until saved; next morning fills a missing day
  let d = ''; if (wd >= 1 && wd <= 5 && hm >= '15:36' && hm <= '17:30') d = today; else if (wd >= 1 && wd <= 5 && hm >= '08:30' && hm <= '09:10') d = prevWorkday(today); if (!d) return;
  (async () => { for (const ix of ['NIFTY', 'SENSEX']) { const k = ix + '|' + d; if (dayAuto.done[k] || require('fs').existsSync(dayPath(ix, d, 'csv'))) { dayAuto.done[k] = 1; continue; } if (Date.now() - (dayAuto.tried[k] || 0) < 600000) continue; dayAuto.tried[k] = Date.now();
    try { await dayRun(ix, d, 8); dayAuto.done[k] = 1; delete dayAuto.err[k]; } catch (e) { dayAuto.err[k] = e.message; log('[day] auto', ix, d, e.message); } } })(); }, 60000).unref();

/* ---------- 11.4: depth recorder (bid/ask, order-flow vacuum) into the daily data folder ---------- */
function depthSum(bids, asks) { // bids/asks: [[price, qty, orders], ...] best first
  const b = (bids || []).filter(x => x[0] > 0), a = (asks || []).filter(x => x[0] > 0); if (!b.length || !a.length) return null;
  const bb = b[0][0], ba = a[0][0], within = (L, ref, d, up) => L.filter(x => up ? x[0] <= ref + d : x[0] >= ref - d).reduce((s, x) => s + x[1], 0);
  const med = L => { const q = L.map(x => x[1]).sort((x, y) => x - y); return q[Math.floor(q.length / 2)] || 0; };
  const wall = (L, ref, up) => { const m = med(L) || 1; const w = L.find(x => x[1] >= 3 * m && (up ? x[0] > ref : x[0] < ref)); return w ? [+(Math.abs(w[0] - ref)).toFixed(2), w[1]] : ['', ''] };
  const bq2 = within(b, bb, 2, false), aq2 = within(a, ba, 2, true), bq5 = within(b, bb, 5, false), aq5 = within(a, ba, 5, true), aw = wall(a, ba, true), bw = wall(b, bb, false);
  return { bid: bb, ask: ba, spread: +(ba - bb).toFixed(2), bq2, aq2, bq5, aq5, imb5: bq5 + aq5 ? +((bq5 - aq5) / (bq5 + aq5)).toFixed(3) : 0, askWall: aw[0], askWallQty: aw[1], bidWall: bw[0], bidWallQty: bw[1], levels: Math.min(b.length, a.length) };
}
const DEPH = 'date,time,index,strike,type,levels,best_bid,best_ask,spread,bid_qty_2pt,ask_qty_2pt,bid_qty_5pt,ask_qty_5pt,imbalance_5pt,ask_wall_dist,ask_wall_qty,bid_wall_dist,bid_wall_qty';
function depthRow(file, date, hm, index, k, ty, d) { if (!d) return; const fp = require('path').join(DATA_DIR, file), fs = require('fs'); try { if (!fs.existsSync(fp)) fs.writeFileSync(fp, DEPH + '\n'); fs.appendFileSync(fp, [date, hm, index, k, ty, d.levels, d.bid, d.ask, d.spread, d.bq2, d.aq2, d.bq5, d.aq5, d.imb5, d.askWall, d.askWallQty, d.bidWall, d.bidWallQty].join(',') + '\n'); } catch (e) {} }
const dep5Last = new Map();
async function depth5Sample() { // 5-level book for ATM +-2 CE/PE of NIFTY and SENSEX, once a minute
  const n = istNow(), wd = n.getUTCDay(), hm = n.toISOString().slice(11, 16); if (wd == 0 || wd == 6 || hm < '09:15' || hm > '15:30' || !dhanOn() || !dh.token) return; const date = istDate();
  for (const index of ['NIFTY', 'SENSEX']) {
    try { const s = await dhanState(index, ''), I = INDEX[index], atm = Math.round(s.spot / I.step) * I.step, L = [];
      for (let r = -2; r <= 2; r++) for (const ty of ['CE', 'PE']) { try { const x = await dhanInstrument(index, ty, atm + r * I.step, s.expiry); L.push({ k: atm + r * I.step, ty, x }); } catch (e) {} }
      if (!L.length) continue; const seg = L[0].x.seg, j = await dhan('/marketfeed/quote', { [seg]: L.map(o => +o.x.id) }, 'dquote', 1100), D = (j.data && j.data[seg]) || {};
      const side = v => (v || []).map(o => [num(o.price), num(o.quantity), num(o.orders)]).filter(o => o[0] > 0);
      for (const o of L) { const q = D[o.x.id] || D[String(o.x.id)]; if (!q || !q.depth) continue; depthRow('BlastX-depth-' + index + '-' + date + '.csv', date, hm, index, o.k, o.ty, depthSum(side(q.depth.buy), side(q.depth.sell))); }
    } catch (e) {}
  }
}
setInterval(() => depth5Sample().catch(() => {}), 60000).unref();
/* 11.5: live 30-second candles (index + ATM +-2 CE/PE, NIFTY and SENSEX) from the tick feed, saved daily as BlastX-30s-INDEX-DATE.csv */
const ist19 = t => new Date(t + 19800000).toISOString().slice(0, 19).replace('T', ' ');
const C30H = 'date,time,index,strike,type,open,high,low,close,volume,avg_spread,max_spread,bid,ask,oi,spot';
const c30L = { NIFTY: [], SENSEX: [] }, c30B = new Map();
async function c30List() { const n = istNow(), wd = n.getUTCDay(), hm = n.toISOString().slice(11, 16); if (wd == 0 || wd == 6 || hm < '09:10' || hm > '15:31' || !dhanOn() || !dh.token) return;
  for (const index of ['NIFTY', 'SENSEX']) { try { const s = await dhanState(index, ''), I = INDEX[index], atm = Math.round(s.spot / I.step) * I.step, L = [{ k: '', ty: 'IDX', id: String(I.id) }]; watchTicks(String(I.id), 'IDX_I');
    for (let r = -2; r <= 2; r++) for (const ty of ['CE', 'PE']) { try { const x = await dhanInstrument(index, ty, atm + r * I.step, s.expiry); watchTicks(x.id, x.seg); L.push({ k: atm + r * I.step, ty, id: String(x.id) }); } catch (e) {} }
    c30L[index] = L; TP.exp[index] = s.expiry || TP.exp[index] || ''; for (const x of L) if (x.ty !== 'IDX') TP.map.set(x.id, { u: index, k: x.k, ty: x.ty }); } catch (e) {} } }
setInterval(() => c30List().catch(() => {}), 60000).unref(); setTimeout(() => c30List().catch(() => {}), 15000).unref();
function c30Flush(index, o) { const fp = require('path').join(DATA_DIR, 'BlastX-30s-' + index + '-' + o.date + '.csv'), fs = require('fs'); try { if (!fs.existsSync(fp)) fs.writeFileSync(fp, C30H + '\n');
  fs.appendFileSync(fp, [o.date, o.time, index, o.k, o.ty, o.o, o.h, o.l, o.c, o.v, o.ns ? +(o.ss / o.ns).toFixed(2) : '', o.ns ? o.ms : '', o.bid || '', o.ask || '', o.oi || '', o.sp || ''].join(',') + '\n'); } catch (e) {} }
setInterval(() => { const now = Date.now(), st = ist19(now), hm = st.slice(11, 16); if (hm < '09:15' || hm > '15:30') return; const date = st.slice(0, 10), bk = Math.floor(now / 30000);
  for (const index of ['NIFTY', 'SENSEX']) { const spo = spots.get(String(INDEX[index].id)), sp = spo && now - spo.at < 30000 ? spo.ltp : 0;
    for (const x of c30L[index]) { let px, bid = 0, ask = 0, vol = null, oi = 0; if (x.ty === 'IDX') { px = sp; } else { const t = ticks.get(x.id); if (!t || now - t.at > 10000 || !(t.ltp > 0)) continue; px = t.ltp; bid = t.bid; ask = t.ask; vol = t.vol; oi = t.oi; }
      if (!(px > 0)) continue; const key = index + '|' + x.k + '|' + x.ty; let o = c30B.get(key);
      let pv = null; if (o && o.bk !== bk) { c30Flush(index, o); pv = o.vl; o = null; }
      if (!o) { const t0 = ist19(bk * 30000); o = { bk, date: t0.slice(0, 10), time: t0.slice(11, 19), k: x.k, ty: x.ty, o: px, h: px, l: px, c: px, v0: pv != null ? pv : vol, v: 0, ss: 0, ns: 0, ms: 0 }; c30B.set(key, o); }
      o.h = Math.max(o.h, px); o.l = Math.min(o.l, px); o.c = px; if (vol != null && o.v0 != null) o.v = Math.max(0, vol - o.v0); if (vol != null) o.vl = vol; if (bid > 0 && ask > 0) { const spr = ask - bid; o.ss += spr; o.ns++; o.ms = Math.max(o.ms, +spr.toFixed(2)); } o.bid = bid; o.ask = ask; o.oi = oi; o.sp = sp; } } }, 1000).unref();

const vacLast = new Map();
async function vacuumOf(index, ty, k, expiry) { // 200-level (NSE only) summary for one option; recorded once a minute per option
  const r = await dhanDepth(index, ty, k, expiry), d = depthSum(r.data ? r.data.bids : r.bids, r.data ? r.data.asks : r.asks); const t10 = new Date(Math.floor(Date.now() / 10000) * 10000 + 19800000).toISOString().slice(11, 19), hm = t10, key = index + k + ty; // 11.6: one row every 10 s (was 1 a minute), for testing depth-zone target/SL
  if (d && vacLast.get(key) !== hm) { vacLast.set(key, hm); depthRow('BlastX-depth200-' + istDate() + '.csv', istDate(), hm, index, k, ty, d); }
  return d;
}
setInterval(() => { // keep the 200-level book of every open bot trade recorded (dry or live)
  const n = istNow(), hm = n.toISOString().slice(11, 16); if (hm < '09:15' || hm > '15:30' || !dhanOn() || !dh.token) return;
  for (const t of BOT.trades.filter(t => t.status === 'open' && t.seg === 'NSE_FNO')) vacuumOf(t.index, t.ty, t.k, '').catch(() => {});
}, 10000).unref();
/* ---------- Dhan live feed (ticks) and 200-level book ---------- */
const ticks = new Map();      // securityId -> {ltp, vol, bid, ask, bids, asks, at, tape}
const books = new Map();      // securityId -> 200-level socket and its latest book
const feed = { ws: null, up: false, at: 0, subs: new Map(), retryAt: 0 };
const spots = new Map();      // index securityId -> {ltp, at} (from the same feed)
let lastTapeT = 0;
const wsUrl = base => base + '?' + (base == CFG.url.feed ? 'version=2&' : '') + new URLSearchParams({ token: dh.token, clientId: CFG.dhan.id, authType: '2' });
function onTick(buf) {
  if (buf.length < 8) return;
  const code = buf.readUInt8(0);
  if (buf.readUInt8(3) == 1) { // 10.0: NSE_EQ (NIFTY 50 radar). Quote (4) and full (8) packets share ltp/atp/volume offsets
    const id = String(buf.readUInt32LE(4)), o = eqT.get(id) || {};
    if ((code == 4 || code == 8) && buf.length >= 26) { o.ltp = +buf.readFloatLE(8).toFixed(2); o.atp = +buf.readFloatLE(18).toFixed(2); o.vol = buf.readUInt32LE(22); o.at = Date.now(); eqT.set(id, o); }
    else if (code == 6 && buf.length >= 12) { o.prev = +buf.readFloatLE(8).toFixed(2); eqT.set(id, o); }
    return;
  }
  if (buf.readUInt8(3) == 0 && (code == 2 || code == 4 || code == 8) && buf.length >= 12) { const sp = buf.readFloatLE(8); if (sp > 0) { const sid = String(buf.readUInt32LE(4)); spots.set(sid, { ltp: +sp.toFixed(2), at: Date.now() }); tapeIdx(sid, +sp.toFixed(2)); } } // IDX_I: index price
  if (code == 5 && buf.length >= 12) { const o = ticks.get(String(buf.readUInt32LE(4))); if (o) o.oi = buf.readUInt32LE(8); return; } // 5 = OI packet
  if (code != 8 || buf.length < 162) return; // 8 = Full packet
  const id = String(buf.readUInt32LE(4)), ltp = buf.readFloatLE(8), vol = buf.readUInt32LE(22);
  const t = ticks.get(id) || { tape: [], bid: 0, ask: 0, vol: null, ltp: 0, side: 1 };
  if (t.vol != null && vol > t.vol) {
    const s = t.ask && ltp >= t.ask - 0.001 ? 1 : t.bid && ltp <= t.bid + 0.001 ? -1 : ltp > t.ltp ? 1 : ltp < t.ltp ? -1 : t.side;
    lastTapeT = Math.max(Date.now(), lastTapeT + 1); // the app drops trades that share a time stamp
    t.tape.unshift({ t: lastTapeT / 1000, p: +ltp.toFixed(2), q: vol - t.vol, s }); tapePrint(id, +ltp.toFixed(2), vol - t.vol, t, s, vol); t.side = s; try { flTrade(id, +ltp.toFixed(2), vol - t.vol, s); } catch (e) {}
    if (t.tape.length > TICK_BUF) t.tape.length = TICK_BUF;
  }
  const bids = [], asks = [];
  for (let i = 0; i < 5; i++) {
    const o = 62 + i * 20, bp = +buf.readFloatLE(o + 12).toFixed(2), ap = +buf.readFloatLE(o + 16).toFixed(2);
    if (bp > 0) bids.push([bp, buf.readUInt32LE(o), buf.readUInt16LE(o + 8)]);
    if (ap > 0) asks.push([ap, buf.readUInt32LE(o + 4), buf.readUInt16LE(o + 10)]);
  }
  Object.assign(t, { ltp: +ltp.toFixed(2), vol, bids, asks, bid: bids[0] ? bids[0][0] : 0, ask: asks[0] ? asks[0][0] : 0, at: Date.now(),
    atp: +buf.readFloatLE(18).toFixed(2), tsq: buf.readUInt32LE(26), tbq: buf.readUInt32LE(30), oi: buf.readUInt32LE(34) });
  ticks.set(id, t); ST18.ticks++; try { flBook(id, t); } catch (e) {}
}
function sendSubs(list) {
  if (feed.ws && feed.ws.readyState == 1 && list.length)
    feed.ws.send(JSON.stringify({ RequestCode: 21, InstrumentCount: list.length, InstrumentList: list.map(([id, seg]) => ({ ExchangeSegment: seg, SecurityId: id })) }));
}
function openFeed() {
  if (!FEED_ON || !dh.token || (feed.ws && feed.ws.readyState < 2) || Date.now() < feed.retryAt) return;
  feed.retryAt = Date.now() + 10000;
  const ws = feed.ws = new WebSocket(wsUrl(CFG.url.feed)); ws.binaryType = 'arraybuffer';
  ws.onopen = () => { feed.up = true; sendSubs([...feed.subs]); const e = [...eqSubs]; for (let i = 0; i < e.length; i += 90) sendSubs(e.slice(i, i + 90)); };
  ws.onmessage = m => { if (typeof m.data == 'string') return; feed.at = Date.now(); ST18.packets++; try { onTick(Buffer.from(m.data)); } catch (e) { ST18.tickErr = (ST18.tickErr || 0) + 1; } };
  ws.onclose = ws.onerror = () => { if (feed.ws == ws) feed.up = false; };
}
function onDepth(b, buf) { // header: int16 length, u8 code (41 bid, 51 ask, 50 disconnect), u8 segment, int32 id, u32 rows
  let p = 0;
  while (p + 12 <= buf.length) {
    const len = buf.readInt16LE(p), code = buf.readUInt8(p + 2), rows = buf.readUInt32LE(p + 8);
    if (code == 50) { b.err = 'Dhan closed the depth socket, code ' + rows; b.retryAt = Date.now() + 60000; return; }
    if (len < 12) return;
    if (code == 41 || code == 51) {
      const n = Math.min(rows, 200, Math.floor((Math.min(len, buf.length - p) - 12) / 16)), out = [];
      for (let i = 0; i < n; i++) { const o = p + 12 + i * 16, price = buf.readDoubleLE(o); if (price > 0) out.push([+price.toFixed(2), buf.readUInt32LE(o + 8), buf.readUInt32LE(o + 12)]); }
      if (code == 41) { b.bids = out; b.bidAt = Date.now(); } else { b.asks = out; b.askAt = Date.now(); }
    }
    p += len;
  }
}
function watchTicks(id, seg) { // ticks only (no 200-level book)
  if (!feed.subs.has(id)) {
    feed.subs.set(id, seg); sendSubs([[id, seg]]);
    if (feed.subs.size > MAX_SUBS) { const old = feed.subs.keys().next().value; feed.subs.delete(old); ticks.delete(old); }
  }
  openFeed();
}
function watch(id, seg) {
  watchTicks(id, seg);
  if (!DEPTH_ON || seg != 'NSE_FNO' || !dh.token) return null; // Dhan has no 200-level book for BSE
  let b = books.get(id);
  if (!b) {
    if (books.size >= MAX_BOOKS) { const [oldId, old] = [...books].sort((x, y) => x[1].used - y[1].used)[0]; if (old.ws) old.ws.close(); books.delete(oldId); }
    books.set(id, b = { ws: null, bids: [], asks: [], bidAt: 0, askAt: 0, retryAt: 0, used: 0, err: '' });
  }
  b.used = Date.now();
  if ((!b.ws || b.ws.readyState > 1) && Date.now() >= b.retryAt) {
    b.retryAt = Date.now() + 8000;
    const ws = b.ws = new WebSocket(wsUrl(CFG.url.d200)); ws.binaryType = 'arraybuffer';
    ws.onopen = () => ws.send(JSON.stringify({ RequestCode: 23, ExchangeSegment: seg, SecurityId: id }));
    ws.onmessage = m => { if (typeof m.data != 'string') try { onDepth(b, Buffer.from(m.data)); } catch (e) {} };
    ws.onerror = () => {};
  }
  return b;
}
function closeSockets() {
  if (feed.ws) try { feed.ws.close(); } catch (e) {}
  for (const b of books.values()) if (b.ws) try { b.ws.close(); } catch (e) {}
  books.clear(); feed.ws = null; feed.up = false; feed.retryAt = 0;
}
setInterval(() => { for (const [id, b] of books) if (Date.now() - b.used > 90000) { if (b.ws) try { b.ws.close(); } catch (e) {} books.delete(id); } }, 30000).unref();

async function dhanDepth(index, type, strike, expiry) {
  const x = await dhanInstrument(index, type, strike, expiry), b = watch(x.id, x.seg), t = ticks.get(x.id);
  const fresh = at => Date.now() - at < 6000;
  let bids, asks, src, at, ltp = t && t.ltp;
  if (b && fresh(b.bidAt) && fresh(b.askAt) && b.bids.length) { bids = b.bids; asks = b.asks; src = 200; at = Math.min(b.bidAt, b.askAt); }
  else if (t && fresh(t.at) && t.bids.length) { bids = t.bids; asks = t.asks; src = 5; at = t.at; }
  else {
    const q = await cached('dq' + x.id, 1500, async () => ((await dhan('/marketfeed/quote', { [x.seg]: [+x.id] }, 'dquote', 1100)).data[x.seg] || {})[x.id]);
    if (!q) throw new Error('Dhan sent no quote');
    const side = a => (a || []).filter(r => r.price > 0).map(r => [r.price, r.quantity, r.orders]);
    bids = side(q.depth && q.depth.buy); asks = side(q.depth && q.depth.sell); src = 5; at = Date.now(); ltp = num(q.last_price);
  }
  return { bids, asks, src, at, ltp: ltp || (bids[0] && bids[0][0]) || 0, key: 'dhan:' + x.id, tape: t ? t.tape : [] };
}

/* ---------- 9.1: per-second recorder for /micro (Dhan live feed only) ---------- */
// row: [istSec, ltp, bid, ask, bidQty20, askQty20, bidQty5, askQty5, buyQty, sellQty, spot, oi, oppositeOi, iv]  (same order the app uses)
const REC = new Map();        // securityId -> {rows, idx, opp, used, tapeT}
const istSec = (t = Date.now()) => ((t + 19800000) % 864e5) / 1000;
function recOn(id, index, opp) {
  let r = REC.get(id);
  if (!r) {
    if (REC.size >= 16) { const [oldId] = [...REC].sort((x, y) => x[1].used - y[1].used)[0]; REC.delete(oldId); }
    REC.set(id, r = { rows: [], idx: index, opp: opp || '', used: 0, tapeT: Date.now() / 1000 });
  }
  if (opp) r.opp = opp;
  r.used = Date.now();
  watchTicks(String(INDEX[index].id), 'IDX_I'); // index price for the spot column
  return r;
}
function recTick() {
  const now = Date.now(), sec = +istSec(now).toFixed(3);
  for (const [id, r] of REC) {
    if (now - r.used > 900000) { REC.delete(id); continue; }
    const t = ticks.get(id);
    if (!t || now - t.at > 5000 || !(t.ltp > 0)) continue;
    const b = books.get(id), fresh = b && now - b.bidAt < 6000 && now - b.askAt < 6000 && b.bids.length;
    const bids = fresh ? b.bids : t.bids, asks = fresh ? b.asks : t.asks, sum = (a, n) => a.slice(0, n).reduce((s, x) => s + x[1], 0);
    let bq = 0, sq = 0, top = r.tapeT;
    for (const x of t.tape) { if (x.t <= r.tapeT) break; if (x.s > 0) bq += x.q; else if (x.s < 0) sq += x.q; top = Math.max(top, x.t); }
    r.tapeT = top;
    const sp = spots.get(String(INDEX[r.idx].id)), o = r.opp && ticks.get(r.opp);
    r.rows.push([sec, t.ltp, t.bid || null, t.ask || null, sum(bids, 20), sum(asks, 20), sum(bids, 5), sum(asks, 5), bq, sq,
      sp && now - sp.at < 30000 ? sp.ltp : null, t.oi || null, (o && o.oi) || null, null]);
    if (r.rows.length > 1800) r.rows.splice(0, r.rows.length - 1800);
  }
}
setInterval(recTick, 1000).unref();
async function recFor(index, type, strike, expiry) { // starts recording this option (and the opposite leg's ticks, for its OI)
  const x = await dhanInstrument(index, type, strike, expiry);
  let opp = '';
  if (type == 'CE' || type == 'PE') { try { const y = await dhanInstrument(index, type == 'CE' ? 'PE' : 'CE', strike, expiry); opp = y.id; watchTicks(y.id, y.seg); } catch (e) {} }
  watchTicks(x.id, x.seg);
  return { x, r: recOn(x.id, index, opp) };
}

/* ---------- 9.1: /stream, live push of the same data /depth gives (Server-Sent Events) ---------- */
const streams = new Set();

/* ---------- 11.9: Order Flow tape (time & sales) for the app's Order Flow tab. Every option print (volume change) of the
   ATM +-2 strikes and every index tick, in the TapeDesk event format, pushed over /tape (event stream), kept for the day (/tapehist)
   and saved as BlastX-tape-INDEX-DATE.ndjson for replay / backtest. ---------- */
const TP = { map: new Map(), exp: { NIFTY: '', SENSEX: '' }, ring: [], day: '', clients: new Set(), idxAt: {}, buf: { NIFTY: [], SENSEX: [] }, n: 0 };
const TP_MAX = Math.max(10000, Math.min(400000, +E.TAPE_KEEP_EVENTS || 60000)), TP_SAVE = String(E.TAPE_SAVE_FILE || 'true').toLowerCase() !== 'false';
function tapePush(ev) {
  const d = istDate(ev.t); if (TP.day !== d) { TP.day = d; TP.ring = []; }
  TP.ring.push(ev); if (TP.ring.length > TP_MAX) TP.ring.splice(0, TP.ring.length - TP_MAX); TP.n++;
  const line = 'data: ' + JSON.stringify(ev) + '\n\n'; for (const c of TP.clients) try { c.write(line); } catch (e) {}
  if (TP_SAVE && ev.u) TP.buf[ev.u].push(JSON.stringify(ev));
}
function tapeIdx(sid, p) { const u = sid == String(INDEX.NIFTY.id) ? 'NIFTY' : sid == String(INDEX.SENSEX.id) ? 'SENSEX' : ''; if (!u) return; const now = Date.now(); if (now - (TP.idxAt[u] || 0) < 500) return; TP.idxAt[u] = now; tapePush({ k: 'idx', u, p, t: now }); }
function tapePrint(id, p, q, t, side, vol) { const m = TP.map.get(id); if (!m || !(q > 0)) return; tapePush({ k: 'tick', u: m.u, s: m.k, cp: m.ty, p, q, bid: t.bid || 0, ask: t.ask || 0, side, oi: t.oi || 0, vol, t: Date.now() }); }
setInterval(() => { // option chain of the watched strikes every 5 s (bid, ask, volume, OI) and a heartbeat every 2 s
  const now = Date.now(), up = feed.up && now - feed.at < 15000, hb = { k: 'hb', feed: up, err: dh.token ? '' : String(dh.err || 'Dhan login nahi').slice(0, 120), t: now };
  const line = 'data: ' + JSON.stringify(hb) + '\n\n'; for (const c of TP.clients) try { c.write(line); } catch (e) {}
  if (Math.floor(now / 2000) % 3) return;
  for (const u of ['NIFTY', 'SENSEX']) { const rows = {}; for (const [id, m] of TP.map) { if (m.u !== u) continue; const x = ticks.get(id); if (!x || now - x.at > 30000) continue; const r = rows[m.k] || (rows[m.k] = { s: m.k }); r[m.ty.toLowerCase()] = { ltp: x.ltp, bid: x.bid, ask: x.ask, vol: x.vol || 0, oi: x.oi || 0 }; }
    const R = Object.values(rows); if (!R.length) continue; const sp = spots.get(String(INDEX[u].id)); tapePush({ k: 'chain', u, t: now, expiry: TP.exp[u], spot: sp ? sp.ltp : 0, rows: R }); }
}, 2000).unref();
setInterval(() => { if (!TP_SAVE) return; const fs = require('fs'); for (const u of ['NIFTY', 'SENSEX']) { const b = TP.buf[u]; if (!b.length) continue; TP.buf[u] = []; try { fs.appendFileSync(require('path').join(DATA_DIR, 'BlastX-tape-' + u + '-' + istDate() + '.ndjson'), b.join('\n') + '\n'); } catch (e) {} } }, 5000).unref();
function tapeStream(u, req, res) {
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' }); res.write('retry: 2000\n\n');
  if (TP.clients.size >= 6) { const old = [...TP.clients][0]; try { old.end(); } catch (e) {} TP.clients.delete(old); }
  TP.clients.add(res); res.on('close', () => TP.clients.delete(res));
  if (dhanOn() && !dh.token && !dh.login) dhanLogin().catch(() => {});
}

/* 11.9.2: keep ATM +-TICK_STRIKES (CE and PE) of the index the app looks at on the live feed, refreshed when ATM moves (at most every 20 s) */
const TK = { map: new Map(), at: {}, atm: {}, busy: {} }, TK_W = Math.max(2, Math.min(20, +E.TICK_STRIKES || 10));
async function tickSubs(index, expiry) {
  const I = INDEX[index], now = Date.now(); if (TK.busy[index] || !dh.token) return; watchTicks(String(I.id), 'IDX_I');
  const sp = spots.get(String(I.id)); let spot = sp && now - sp.at < 30000 ? sp.ltp : 0;
  if (!spot) { try { spot = (await dhanState(index, expiry)).spot; } catch (e) { return; } }
  const atm = Math.round(spot / I.step) * I.step; if (TK.atm[index] === atm && now - (TK.at[index] || 0) < 60000) return; if (now - (TK.at[index] || 0) < 20000 && Math.abs((TK.atm[index] || 0) - atm) < 2 * I.step) return;
  TK.busy[index] = true; TK.at[index] = now; TK.atm[index] = atm;
  try { const exp = expiry || (await dhanExpiries(index))[0];
    for (let r = -TK_W; r <= TK_W; r++) for (const ty of ['CE', 'PE']) { const k = atm + r * I.step; try { const x = await dhanInstrument(index, ty, k, exp); watchTicks(String(x.id), x.seg); TK.map.set(String(x.id), { u: index, k, ty, exp }); } catch (e) {} }
  } finally { TK.busy[index] = false; }
}
function stream(u, req, res) {
  let a;
  try { a = argsOf(u); } catch (e) { res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); return res.end(JSON.stringify({ ok: false, error: e.message })); }
  if (a[1] == 'IDX') a[1] = 'FUT';
  const levels = Math.max(1, Math.min(200, +u.searchParams.get('levels') || 60)), gap = Math.max(150, Math.min(2000, +u.searchParams.get('ms') || 250));
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
  res.write('retry: 2000\n\n');
  const me = { res, on: true, at: Date.now() };
  if (streams.size >= 8) { const old = [...streams].sort((x, y) => x.at - y.at)[0]; old.on = false; try { old.res.end(); } catch (e) {} streams.delete(old); }
  streams.add(me);
  const stop = () => { me.on = false; streams.delete(me); };
  res.on('close', stop); // (req 'close' fires as soon as the request body is read, so only res counts)
  let seq = 0, sentT = 0, lastKey = '', lastSend = 0, recAt = 0;
  (async () => {
    while (me.on) {
      const t0 = Date.now();
      try {
        const r = await either(() => dhanDepth(...a), () => angelDepth(...a)), d = r.data;
        if (r.source == 'dhan' && a[1] != 'FUT' && t0 - recAt > 30000) { recAt = t0; recFor(...a).catch(() => {}); }
        const tape = (d.tape || []).filter(x => x.t > sentT).slice(0, sentT ? 300 : 60);
        if (d.tape && d.tape.length) sentT = Math.max(sentT, d.tape[0].t);
        const key = d.at + '|' + d.ltp + '|' + (d.bids[0] || []).join() + '|' + (d.asks[0] || []).join();
        if (key != lastKey || tape.length || t0 - lastSend > 5000) {
          lastKey = key; lastSend = t0;
          const sp = spots.get(String(INDEX[a[0]].id));
          res.write('data: ' + JSON.stringify({ ok: true, ...d, bids: d.bids.slice(0, levels), asks: d.asks.slice(0, levels), tape, source: r.source, note: r.note, spot: sp && t0 - sp.at < 30000 ? sp.ltp : 0, seq: ++seq, sent: t0 }) + '\n\n');
        }
      } catch (e) {
        if (me.on) res.write('event: err\ndata: ' + JSON.stringify({ ok: false, error: e.message }) + '\n\n');
        await sleep(2000);
      }
      await sleep(Math.max(20, gap - (Date.now() - t0)));
    }
  })();
}
setInterval(() => { for (const s of streams) try { s.res.write(': keep-alive\n\n'); } catch (e) {} }, 15000).unref();

/* ---------- Angel One (backup) ---------- */
const an = { jwt: '', day: '', err: '', triedAt: 0, login: null, master: null, masterDay: '', masterP: null, firstOi: new Map() };
const angelOn = () => !!(CFG.angel.key && CFG.angel.code && CFG.angel.pin && CFG.angel.totp);
const anHead = jwt => Object.assign({ 'Content-Type': 'application/json', Accept: 'application/json', 'X-UserType': 'USER', 'X-SourceID': 'WEB', 'X-ClientLocalIP': '127.0.0.1', 'X-ClientPublicIP': '127.0.0.1', 'X-MACAddress': '00:00:00:00:00:00', 'X-PrivateKey': CFG.angel.key }, jwt ? { Authorization: 'Bearer ' + jwt } : {});
async function angelLogin() {
  if (an.jwt && an.day == istDate()) return an.jwt;
  if (an.login) return an.login;
  if (Date.now() - an.triedAt < 30000) throw new Error(an.err || 'Waiting before the next Angel One login');
  an.triedAt = Date.now();
  an.login = (async () => {
    const j = await getJson(CFG.url.aapi + '/rest/auth/angelbroking/user/v1/loginByPassword', { method: 'POST', headers: anHead(), body: JSON.stringify({ clientcode: CFG.angel.code, password: CFG.angel.pin, totp: totp(CFG.angel.totp) }) });
    if (!j.data || !j.data.jwtToken) throw new Error(j.message || 'refused');
    an.jwt = j.data.jwtToken.replace(/^Bearer\s+/, ''); an.day = istDate(); an.err = ''; log('Angel One login ok'); return an.jwt;
  })().catch(e => { an.err = 'Angel One login: ' + e.message; throw new Error(an.err); }).finally(() => { an.login = null; });
  return an.login;
}
async function angel(path, body, lane, gap) {
  const jwt = await angelLogin();
  return spaced(lane, gap, async () => {
    const j = await getJson(CFG.url.aapi + path, { method: 'POST', headers: anHead(jwt), body: JSON.stringify(body) });
    if (j.status === false || j.success === false) { if (/AG8001|AG8002|AB1010|AB8050|AB8051/.test(j.errorcode || j.errorCode || '')) an.jwt = ''; throw new Error('Angel One: ' + j.message); }
    return j.data;
  });
}
const MON = { JAN: '01', FEB: '02', MAR: '03', APR: '04', MAY: '05', JUN: '06', JUL: '07', AUG: '08', SEP: '09', OCT: '10', NOV: '11', DEC: '12' };
function angelMaster() {
  if (an.master && an.masterDay == istDate()) return Promise.resolve(an.master);
  if (an.masterP) return an.masterP;
  an.masterP = (async () => {
    const m = { opt: {}, fut: {}, exp: { NIFTY: new Set(), SENSEX: new Set() } };
    await eachPiece(CFG.url.amaster, '}', piece => {
      if (!/"(OPTIDX|FUTIDX)"/.test(piece) || !/"name":\s*"(NIFTY|SENSEX)"/.test(piece)) return;
      const o = JSON.parse(piece.slice(piece.indexOf('{')) + '}'), I = INDEX[o.name];
      if (o.exch_seg != I.aFno || !MON[o.expiry.slice(2, 5)]) return;
      const exp = o.expiry.slice(5) + '-' + MON[o.expiry.slice(2, 5)] + '-' + o.expiry.slice(0, 2);
      if (exp < istDate()) return;
      if (o.instrumenttype == 'FUTIDX') (m.fut[o.name] || (m.fut[o.name] = [])).push({ exp, id: o.token });
      else { m.exp[o.name].add(exp); m.opt[[o.name, exp, Math.round(o.strike / 100), o.symbol.slice(-2)].join()] = o.token; }
    });
    if (!Object.keys(m.opt).length) throw new Error('Angel One instrument list had no index options');
    for (const k in m.fut) m.fut[k].sort((a, b) => a.exp.localeCompare(b.exp));
    an.master = m; an.masterDay = istDate(); return m;
  })().finally(() => { an.masterP = null; });
  return an.masterP;
}
async function angelQuotes(map) { // {NSE:[tokens], NFO:[tokens]} -> by token, 50 per call, 1 call a second
  const all = [], out = {};
  for (const ex in map) for (const t of map[ex]) all.push([ex, t]);
  for (let i = 0; i < all.length; i += 50) {
    const ex = {};
    for (const [e, t] of all.slice(i, i + 50)) (ex[e] || (ex[e] = [])).push(t);
    const d = await angel('/rest/secure/angelbroking/market/v1/quote/', { mode: 'FULL', exchangeTokens: ex }, 'aquote', 1050);
    for (const q of (d && d.fetched) || []) out[q.symbolToken] = q;
  }
  return out;
}
async function angelState(index, wanted) {
  const I = INDEX[index], m = await angelMaster(), expiries = [...m.exp[index]].sort();
  const expiry = expiries.includes(wanted) ? wanted : expiries[0];
  return cached('as' + index + expiry, 2500, async () => {
    const base = (await angelQuotes({ NSE: index == 'NIFTY' ? [I.aTok, VIX.angel] : [VIX.angel], ...(index == 'SENSEX' ? { BSE: [I.aTok] } : {}) }));
    const q = base[I.aTok];
    if (!q) throw new Error('Angel One sent no index price');
    const spot = num(q.ltp), atm = Math.round(spot / I.step) * I.step, want = [];
    for (let k = atm - 20 * I.step; k <= atm + 20 * I.step; k += I.step) for (const t of ['CE', 'PE']) { const id = m.opt[[index, expiry, k, t].join()]; if (id) want.push({ k, t, id }); }
    const got = await angelQuotes({ [I.aFno]: want.map(w => w.id) }), rows = new Map();
    for (const w of want) {
      const o = got[w.id]; if (!o) continue;
      const d = o.depth || {}, oi = num(o.opnInterest), fk = istDate() + w.id;
      if (!an.firstOi.has(fk)) an.firstOi.set(fk, oi); // Angel gives no previous-day OI here
      const r = rows.get(w.k) || { k: w.k };
      r[w.t] = { ltp: num(o.ltp), bid: num(d.buy && d.buy[0] && d.buy[0].price), ask: num(d.sell && d.sell[0] && d.sell[0].price), oi, poi: an.firstOi.get(fk), vol: num(o.tradeVolume), prev: num(o.close), iv: 0 };
      rows.set(w.k, r);
    }
    if (!rows.size) throw new Error('Angel One option quotes are empty');
    return { spot, prev: num(q.close) || spot, open: num(q.open) || spot, high: num(q.high) || spot, low: num(q.low) || spot, vix: num((base[VIX.angel] || {}).ltp), expiry, expiries, rows: [...rows.values()].sort((a, b) => a.k - b.k) };
  });
}
async function angelInstrument(index, type, strike, expiry) {
  const I = INDEX[index];
  if (type == 'IDX') return { id: I.aTok, ex: I.aSeg };
  const m = await angelMaster();
  if (type == 'FUT') { const f = (m.fut[index] || [])[0]; if (!f) throw new Error('No future found'); return { id: f.id, ex: I.aFno }; }
  const exp = expiry || [...m.exp[index]].sort()[0], id = m.opt[[index, exp, Math.round(strike), type].join()];
  if (!id) throw new Error('No ' + index + ' ' + strike + ' ' + type + ' for ' + exp);
  return { id, ex: I.aFno };
}
async function angelCandles(index, type, strike, expiry) {
  const x = await angelInstrument(index, type, strike, expiry), now = Date.now();
  const d = await angel('/rest/secure/angelbroking/historical/v1/getCandleData', { exchange: x.ex, symboltoken: x.id, interval: 'ONE_MINUTE', fromdate: istDate(now - 7 * 864e5) + ' 09:15', todate: istStamp(now + 60000) }, 'ahist', 400);
  return (d || []).map(c => [Math.floor(Date.parse(c[0]) / 1000), c[1], c[2], c[3], c[4], c[5] || 0]);
}
async function angelDepth(index, type, strike, expiry) {
  const x = await angelInstrument(index, type, strike, expiry);
  return cached('aq' + x.id, 1200, async () => {
    const q = (await angelQuotes({ [x.ex]: [x.id] }))[x.id];
    if (!q) throw new Error('Angel One sent no quote');
    const side = a => (a || []).filter(r => r.price > 0).map(r => [r.price, r.quantity, r.orders]);
    return { bids: side(q.depth && q.depth.buy), asks: side(q.depth && q.depth.sell), src: 5, at: Date.now(), ltp: num(q.ltp), key: 'angel:' + x.id, tape: [] };
  });
}

/* ---------- primary / backup ---------- */
async function either(fromDhan, fromAngel) {
  let first = null;
  if (dhanOn() && Date.now() >= dh.downUntil) {
    try { return { data: await fromDhan(), source: 'dhan', note: '' }; }
    catch (e) {
      first = e.message;
      if (!/^No /.test(first)) { dh.downUntil = Date.now() + 20000; dh.err = first; log('Dhan failed:', first); }
    }
  }
  if (angelOn()) {
    try { return { data: await fromAngel(), source: 'angel', note: dhanOn() ? 'Dhan failed (' + (first || dh.err) + '), using Angel One' : '' }; }
    catch (e) { throw new Error((first || dh.err ? 'Dhan: ' + (first || dh.err) + ' | ' : '') + e.message); }
  }
  throw new Error(first || (dhanOn() ? dh.err || 'Dhan is not answering' : 'No broker set. Add the DHAN_ or ANGEL_ variables on the server'));
}

/* ---------- 9.2 radar (Index Radar app): heavyweight stocks, NSE deals, participant OI, chain recorder ---------- */
// Only adds. Nothing above is renamed or removed. All of it is data reading; no orders.
const RAD = { chain: { day: '', NIFTY: [], SENSEX: [] }, part: new Map(), hist: new Map(), histDay: '' };
const SYM_OK = s => /^[A-Z0-9&-]{1,20}$/.test(s);
const NSE_WWW = E.NSE_WWW || 'https://www.nseindia.com', NSE_ARCH = E.NSE_ARCH || 'https://nsearchives.nseindia.com'; // overridable only for tests
const NSE_UA = 'Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Mobile Safari/537.36';
const nseJar = { cookie: '', at: 0 };
async function nseCookie(force) {
  if (!force && nseJar.cookie && Date.now() - nseJar.at < 240000) return nseJar.cookie;
  const r = await fetch(NSE_WWW + '/', { headers: { 'User-Agent': NSE_UA, Accept: 'text/html', 'Accept-Language': 'en-IN,en;q=0.9' }, signal: AbortSignal.timeout(15000) });
  const list = typeof r.headers.getSetCookie == 'function' ? r.headers.getSetCookie() : [r.headers.get('set-cookie') || ''];
  nseJar.cookie = list.map(c => c.split(';')[0]).filter(Boolean).join('; '); nseJar.at = Date.now();
  return nseJar.cookie;
}
async function nseText(url, api) { // archives need only browser headers; www.nseindia.com/api needs the site cookie first
  const h = { 'User-Agent': NSE_UA, Accept: api ? 'application/json' : 'text/csv,*/*', 'Accept-Language': 'en-IN,en;q=0.9', Referer: 'https://www.nseindia.com/' };
  if (api) h.Cookie = await nseCookie();
  let r = await fetch(url, { headers: h, signal: AbortSignal.timeout(20000) });
  if (api && (r.status == 401 || r.status == 403)) { h.Cookie = await nseCookie(true); r = await fetch(url, { headers: h, signal: AbortSignal.timeout(20000) }); }
  if (!r.ok) throw Object.assign(new Error('NSE HTTP ' + r.status), { status: r.status });
  return r.text();
}
function csvRows(text) { // small CSV reader: quotes, commas inside quotes, CRLF
  const out = []; let row = [], cell = '', q = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (q) { if (ch == '"') { if (text[i + 1] == '"') { cell += '"'; i++; } else q = false; } else cell += ch; continue; }
    if (ch == '"') q = true; else if (ch == ',') { row.push(cell.trim()); cell = ''; }
    else if (ch == '\n') { row.push(cell.trim()); out.push(row); row = []; cell = ''; } else if (ch != '\r') cell += ch;
  }
  if (cell || row.length) { row.push(cell.trim()); out.push(row); }
  return out.filter(r => r.some(c => c));
}
const ymd = d => d.toISOString().slice(0, 10);
const istNow = () => new Date(Date.now() + 19800000);
/* heavyweight stocks: quote + 20-session median volume */
async function eqIds(syms) {
  const m = await dhanMaster(), ids = {};
  for (const s of syms) if (m.eq && m.eq[s]) ids[s] = m.eq[s];
  return ids;
}
async function eqHistory(sym, id) { // last 20 finished sessions, cached for the day
  if (RAD.histDay != istDate()) { RAD.hist.clear(); RAD.histDay = istDate(); }
  if (RAD.hist.has(sym)) return RAD.hist.get(sym);
  const p = (async () => {
    const to = ymd(istNow()), from = ymd(new Date(Date.now() + 19800000 - 45 * 864e5));
    const j = await dhan('/charts/historical', { securityId: String(id), exchangeSegment: 'NSE_EQ', instrument: 'EQUITY', expiryCode: 0, oi: false, fromDate: from, toDate: to }, 'dhist', 250);
    const today = istDate(), days = [];
    (j.timestamp || []).forEach((t, i) => { const d = istDate(t * 1000); if (d < today) days.push([d, num((j.volume || [])[i]), num((j.close || [])[i])]); });
    const last = days.slice(-20), v = last.map(x => x[1]).sort((a, b) => a - b);
    const med = v.length ? (v.length % 2 ? v[(v.length - 1) / 2] : (v[v.length / 2 - 1] + v[v.length / 2]) / 2) : 0;
    return { med, days: last };
  })();
  RAD.hist.set(sym, p); p.catch(() => RAD.hist.delete(sym));
  return p;
}
async function radarStocks(syms) {
  if (!dhanOn()) throw new Error('Heavyweight stocks need the Dhan variables on the server');
  const ids = await eqIds(syms), list = Object.values(ids).map(Number);
  if (!list.length) throw new Error('None of these symbols were found in the Dhan instrument list');
  const q = await cached('rq' + list.join(), 4000, async () => (await dhan('/marketfeed/quote', { NSE_EQ: list }, 'dquote', 1100)).data || {});
  const eq = q.NSE_EQ || {}, idx = await dhanIndexQuotes().catch(() => ({})), rows = [];
  for (const s of syms) {
    const id = ids[s]; if (!id) { rows.push({ sym: s, missing: true }); continue; }
    const o = eq[id] || {}, ohlc = o.ohlc || {}, h = await eqHistory(s, id).catch(() => ({ med: 0, days: [] }));
    const ltp = num(o.last_price), prev = num(ohlc.close);
    rows.push({ sym: s, ltp, prev, open: num(ohlc.open), high: num(ohlc.high), low: num(ohlc.low), vol: num(o.volume), atp: num(o.average_price), med20: h.med, days: h.days });
  }
  const ix = k => { const o = idx[INDEX[k].id] || {}; return { ltp: num(o.last_price), prev: num((o.ohlc || {}).close) }; };
  return { rows, index: { NIFTY: ix('NIFTY'), SENSEX: ix('SENSEX') }, at: Date.now() };
}
/* NSE bulk and block deals */
function dealsFromCsv(text, kind) {
  const rows = csvRows(text); if (!rows.length) return [];
  const H = rows[0].map(h => h.toLowerCase()), col = (...w) => H.findIndex(h => w.some(x => h.includes(x)));
  const c = { d: col('date'), s: col('symbol'), n: col('security name', 'name'), cl: col('client'), bs: col('buy'), q: col('quantity'), p: col('price') };
  if (c.s < 0 || c.cl < 0 || c.q < 0) return [];
  return rows.slice(1).map(r => ({ date: r[c.d] || '', sym: (r[c.s] || '').toUpperCase(), name: r[c.n] || '', client: r[c.cl] || '', side: /^s/i.test(r[c.bs] || '') ? 'S' : 'B',
    qty: num(String(r[c.q]).replace(/,/g, '')), price: num(String(r[c.p]).replace(/,/g, '')), kind })).filter(x => x.sym && x.qty > 0);
}
function dealsFromApi(j) {
  const m = (a, kind) => (a || []).map(x => ({ date: x.date || '', sym: String(x.symbol || '').toUpperCase(), name: x.name || '', client: x.clientName || '', side: /^s/i.test(x.buySell || '') ? 'S' : 'B', qty: num(x.qty), price: num(x.watp), kind })).filter(x => x.sym && x.qty > 0);
  return m(j.BULK_DEALS_DATA, 'bulk').concat(m(j.BLOCK_DEALS_DATA, 'block'));
}
async function radarDeals() {
  return cached('rdeals', 600000, async () => {
    const errs = [];
    try {
      const [b, k] = await Promise.all([nseText(NSE_ARCH + '/content/equities/bulk.csv'), nseText(NSE_ARCH + '/content/equities/block.csv')]);
      const rows = dealsFromCsv(b, 'bulk').concat(dealsFromCsv(k, 'block'));
      if (rows.length || /symbol/i.test(b)) return { rows, src: 'nse-archives' };
    } catch (e) { errs.push('archives: ' + e.message); }
    try { const j = JSON.parse(await nseText(NSE_WWW + '/api/snapshot-capital-market-largedeal', true)); return { rows: dealsFromApi(j), src: 'nse-api' }; }
    catch (e) { errs.push('api: ' + e.message); }
    throw new Error('NSE did not give the deals file (' + errs.join('; ') + '). NSE often blocks cloud servers; import the CSV in the app instead.');
  });
}
/* NSE participant-wise F&O open interest (FII, DII, Pro, Client) */
const ddmmyyyy = d => d.slice(8, 10) + d.slice(5, 7) + d.slice(0, 4);
function partFromCsv(text) {
  const rows = csvRows(text.replace(/\t/g, '')), hi = rows.findIndex(r => /client type/i.test(r[0] || ''));
  if (hi < 0) return null;
  const H = rows[hi].map(h => h.toLowerCase().replace(/\s+/g, ' ')), out = {};
  for (const r of rows.slice(hi + 1)) {
    const who = (r[0] || '').trim().toUpperCase(); if (!who) continue;
    const o = {}; H.forEach((h, i) => { if (i) o[h] = num(String(r[i]).replace(/,/g, '')); }); out[who] = o;
  }
  return out;
}
async function partFor(d) {
  if (RAD.part.has(d)) return RAD.part.get(d);
  const p = nseText(NSE_ARCH + '/content/nsccl/fao_participant_oi_' + ddmmyyyy(d) + '.csv').then(partFromCsv);
  RAD.part.set(d, p); p.then(v => { if (!v) RAD.part.delete(d); }, () => RAD.part.delete(d));
  if (RAD.part.size > 40) RAD.part.delete(RAD.part.keys().next().value);
  return p;
}
async function radarParticipants() {
  return cached('rpart', 900000, async () => {
    const got = [], errs = []; let d = istNow();
    for (let i = 0; i < 12 && got.length < 2; i++, d = new Date(d - 864e5)) {
      const day = ymd(d), wd = d.getUTCDay(); if (wd == 0 || wd == 6) continue;
      try { const v = await partFor(day); if (v) got.push({ date: day, rows: v }); } catch (e) { if (e.status != 404) errs.push(day + ' ' + e.message); }
    }
    if (!got.length) throw new Error('NSE participant OI file not reachable' + (errs.length ? ' (' + errs[0] + ')' : '') + '. Import the CSV in the app instead.');
    return { days: got, src: 'nse-archives' };
  });
}
async function radarFiiDii() {
  return cached('rfii', 900000, async () => ({ rows: JSON.parse(await nseText(NSE_WWW + '/api/fiidiiTradeReact', true)), src: 'nse-api' }));
}
/* option chain recorder: one sample a minute in market hours, so the app sees volume and OI per strike since the open */
const CH17 = {};
async function chainSample() {
  const n = istNow(), wd = n.getUTCDay(), hm = n.toISOString().slice(11, 16);
  if (wd == 0 || wd == 6 || hm < '09:15' || hm > '15:31' || !dhanOn() || !dh.token) return;
  const day = istDate(); if (RAD.chain.day != day) RAD.chain = { day, NIFTY: [], SENSEX: [] };
  for (const index of ['NIFTY', 'SENSEX']) {
    try {
      const s = await dhanState(index, ''), I = INDEX[index], atm = Math.round(s.spot / I.step) * I.step, L = RAD.chain[index];
      const g = o => o ? [o.ltp, o.vol, o.oi, o.iv] : [0, 0, 0, 0];
      const smp = { t: hm, spot: +s.spot.toFixed(2), expiry: s.expiry, rows: s.rows.filter(r => Math.abs(r.k - atm) <= 15 * I.step).map(r => [r.k].concat(g(r.CE), g(r.PE))) };
      if (L.length && L[L.length - 1].t == hm) L[L.length - 1] = smp; else L.push(smp);
      try { const fs = require('fs'), fp = require('path').join(DATA_DIR, 'BlastX-chain-' + index + '-' + day + '.csv'); if (!fs.existsSync(fp)) fs.writeFileSync(fp, 'date,time,index,spot,expiry,strike,ce_ltp,ce_vol,ce_oi,ce_iv,pe_ltp,pe_vol,pe_oi,pe_iv\n'); if (!CH17[index + day + hm]) { CH17[index + day + hm] = 1; fs.appendFileSync(fp, smp.rows.map(r => [day, hm, index, smp.spot, smp.expiry].concat(r).join(',')).join('\n') + '\n'); } } catch (e) {} // 11.7: per-minute chain (LTP, volume, OI, IV) saved daily
    } catch (e) {}
  }
}
setInterval(() => chainSample().catch(() => {}), 60000);


/* ---------- 10.0: NIFTY 50 radar on the live feed + analyst engine (BlastX V6) ---------- */
// Only adds. Nothing above is renamed or removed. Still data reading only; no orders.
const N50 = [ // NIFTY 50, approx index weight % (late 2026). The app can send its own list with syms=...
  ['HDFCBANK', 13.0], ['ICICIBANK', 9.0], ['RELIANCE', 8.5], ['INFY', 4.9], ['BHARTIARTL', 4.7], ['LT', 4.0], ['ITC', 3.4], ['SBIN', 3.2], ['AXISBANK', 3.0], ['TCS', 2.9],
  ['KOTAKBANK', 2.7], ['M&M', 2.6], ['BAJFINANCE', 2.3], ['HINDUNILVR', 1.9], ['SUNPHARMA', 1.6], ['HCLTECH', 1.6], ['MARUTI', 1.6], ['ETERNAL', 1.5], ['NTPC', 1.4], ['TITAN', 1.3],
  ['BEL', 1.3], ['ULTRACEMCO', 1.2], ['TATASTEEL', 1.2], ['POWERGRID', 1.1], ['BAJAJFINSV', 1.0], ['INDIGO', 1.0], ['ASIANPAINT', 0.9], ['ADANIPORTS', 0.9], ['JSWSTEEL', 0.9], ['GRASIM', 0.9],
  ['TRENT', 0.9], ['HINDALCO', 0.9], ['ONGC', 0.8], ['TMPV', 0.8], ['TECHM', 0.8], ['SHRIRAMFIN', 0.8], ['JIOFIN', 0.8], ['BAJAJ-AUTO', 0.8], ['COALINDIA', 0.7], ['CIPLA', 0.7],
  ['NESTLEIND', 0.7], ['SBILIFE', 0.7], ['HDFCLIFE', 0.7], ['EICHERMOT', 0.7], ['DRREDDY', 0.6], ['APOLLOHOSP', 0.6], ['TATACONSUM', 0.6], ['WIPRO', 0.6], ['MAXHEALTH', 0.6], ['ADANIENT', 0.5]];
const N50W = Object.fromEntries(N50);
const eqT = new Map(), eqSubs = new Map(); // NSE cash ticks from the same Dhan feed (kept apart from option ticks)
function watchEq(ids) { const add = []; for (const id of ids) if (!eqSubs.has(id)) { eqSubs.set(id, 'NSE_EQ'); add.push([id, 'NSE_EQ']); } for (let i = 0; i < add.length; i += 90) sendSubs(add.slice(i, i + 90)); openFeed(); }
const SH = new Map(), IXH = []; // per stock [t, ltp] every 15 s for 25 min, and NIFTY
function hAgo(h, ms) { const t = Date.now() - ms; let best = null; for (const x of h) { if (x[0] <= t) best = x; else break; } return best || (h.length && Date.now() - h[0][0] > ms * .6 ? h[0] : null); }
let hAt = 0;
function hPush(rows, spot) {
  if (Date.now() - hAt < 15000) return; hAt = Date.now(); const t = hAt;
  for (const r of rows) { if (!r.ltp) continue; const h = SH.get(r.sym) || []; h.push([t, r.ltp]); while (h.length && t - h[0][0] > 25 * 60000) h.shift(); SH.set(r.sym, h); }
  if (spot) { IXH.push([t, spot]); while (IXH.length && t - IXH[0][0] > 25 * 60000) IXH.shift(); }
}
const PROG = [9, 6.2, 5.2, 4.6, 4.2, 3.9, 3.7, 3.5, 3.4, 3.3, 3.2, 3.1, 3.1, 3.1, 3.2, 3.3, 3.4, 3.6, 3.8, 4, 4.3, 4.7, 5.3, 6.1, 8.4], PSUM = PROG.reduce((a, b) => a + b, 0);
function dayFrac(t = Date.now()) { const n = new Date(t + 19800000), m = n.getUTCHours() * 60 + n.getUTCMinutes() + n.getUTCSeconds() / 60 - 555; if (m <= 0) return .02; if (m >= 375) return 1; const b = Math.floor(m / 15); let s = 0; for (let i = 0; i < b; i++) s += PROG[i]; return Math.max(.02, (s + PROG[b] * (m - b * 15) / 15) / PSUM); }
async function stocksFast(syms) { // REST quote every 4 s at most, live feed price on top when it is fresher
  const j = await cached('sf' + syms.join(), 2500, () => radarStocks(syms));
  const ids = await eqIds(syms); if (dh.token) watchEq(Object.values(ids).map(String));
  const rows = j.rows.map(r => { const t = eqT.get(String(ids[r.sym])); return t && Date.now() - t.at < 6000 && t.ltp > 0 ? { ...r, ltp: t.ltp, vol: Math.max(r.vol, t.vol || 0), atp: t.atp || r.atp, live: 1 } : r; });
  const sp = spots.get(String(INDEX.NIFTY.id)), index = { ...j.index }; if (sp && Date.now() - sp.at < 5000) index.NIFTY = { ...index.NIFTY, ltp: sp.ltp };
  return { rows, index, at: Date.now(), feed: rows.filter(r => r.live).length };
}
function moversOf(S, wOf) {
  const ix = S.index.NIFTY || {}, spot = ix.ltp || 0, frac = dayFrac(S.at); hPush(S.rows, spot);
  const ia = hAgo(IXH, 300000), rows = S.rows.filter(r => !r.missing && r.ltp > 0).map(r => { const w = wOf(r.sym), chg = r.prev ? r.ltp / r.prev - 1 : 0, ag = hAgo(SH.get(r.sym) || [], 300000), c5 = ag && ag[1] ? r.ltp / ag[1] - 1 : null;
    return { sym: r.sym, w, ltp: r.ltp, chg: +(chg * 100).toFixed(2), push: +(w / 100 * chg * spot).toFixed(2), push5: c5 == null ? null : +(w / 100 * c5 * spot).toFixed(2), pace: r.med20 ? +(r.vol / (r.med20 * frac)).toFixed(2) : null }; });
  const sum = rows.reduce((a, r) => a + r.push, 0), has5 = rows.some(r => r.push5 != null), sum5 = has5 ? rows.reduce((a, r) => a + (r.push5 || 0), 0) : null;
  const wUp = rows.filter(r => r.chg > 0).reduce((a, r) => a + r.w, 0), wDn = rows.filter(r => r.chg < 0).reduce((a, r) => a + r.w, 0), wsum = rows.reduce((a, r) => a + r.w, 0);
  return { rows, sum: +sum.toFixed(1), sum5: sum5 == null ? null : +sum5.toFixed(1), ups: rows.filter(r => r.chg > 0).length, n: rows.length, wUp, wDn, wsum, spot, prev: ix.prev || 0, ix5: ia ? +(spot - ia[1]).toFixed(1) : null, missing: S.rows.filter(r => r.missing).map(r => r.sym) };
}
function flowOf(rows, ref, spot, step) { // option flow vs ~5 min ago: writers running, buyers in, writing, unwinding
  if (!ref) return { flow: null, oi: null };
  const atm = Math.round(spot / step) * step, R = {}; for (const x of ref.rows) R[x[0]] = x;
  let bull = 0, bear = 0, dCE = 0, dPE = 0;
  for (const r of rows) { const o = R[r.k]; if (!o || Math.abs(r.k - atm) > 5 * step) continue;
    for (const ty of ['CE', 'PE']) { const L = r[ty]; if (!L) continue; const j = ty == 'CE' ? 1 : 5, p0 = o[j], v0 = o[j + 1], oi0 = o[j + 2];
      const dv = Math.max(0, L.vol - v0), doi = L.oi - oi0, dp = p0 > 0 ? (L.ltp / p0 - 1) * 100 : 0, tag = dp > .5 ? (doi < 0 ? 'SC' : 'LB') : dp < -.5 ? (doi > 0 ? 'SW' : 'LU') : '';
      if (Math.abs(r.k - atm) <= 3 * step) { if (ty == 'CE') dCE += doi; else dPE += doi; }
      if (ty == 'CE') { if (tag == 'SC' || tag == 'LB') bull += dv; if (tag == 'SW') bear += dv * .7; } else { if (tag == 'SC' || tag == 'LB') bear += dv; if (tag == 'SW') bull += dv * .7; } } }
  return { flow: { lean: bull + bear > 0 ? (bull - bear) / (bull + bear) : 0 }, oi: { dCE, dPE } };
}
function bookOf(b) { // 200-level NIFTY future book: who is bigger, and big walls near price
  if (!b || !b.bids.length || !b.asks.length || Date.now() - Math.min(b.bidAt, b.askAt) > 8000) return null;
  const sb = b.bids.reduce((a, r) => a + r[1], 0), sa = b.asks.reduce((a, r) => a + r[1], 0), q = b.bids.concat(b.asks).map(r => r[1]).sort((x, y) => x - y), med = q[Math.floor(q.length / 2)] || 1;
  const mid = (b.bids[0][0] + b.asks[0][0]) / 2, big = a => a.filter(r => r[1] >= med * 4 && Math.abs(r[0] - mid) / mid < .004).sort((x, y) => y[1] - x[1])[0];
  const wb = big(b.bids), wa = big(b.asks);
  return { imb: (sb - sa) / Math.max(1, sb + sa), src: 'future 200 depth', walls: { bid: wb ? wb[0] : null, ask: wa ? wa[0] : null }, bidQ: sb, askQ: sa, at: Math.min(b.bidAt, b.askAt) };
}
function structOf(c) { // c: 1-minute index candles, today's only
  if (!c || c.length < 20) return null;
  const cl = c.map(x => x[4]), ema = (n) => { let e = cl[0]; const k = 2 / (n + 1); for (const v of cl) e += (v - e) * k; return e; };
  let tp = 0; for (const x of c) tp += (x[2] + x[3] + x[4]) / 3; const vwap = tp / c.length; // index has no volume: time-weighted typical price
  let tr = 0; for (let i = Math.max(1, c.length - 14); i < c.length; i++) tr += Math.max(c[i][2] - c[i][3], Math.abs(c[i][2] - c[i - 1][4]), Math.abs(c[i][3] - c[i - 1][4])); const atr = tr / Math.min(14, c.length - 1);
  const a = c.slice(-15), b = c.slice(-30, -15), hiA = Math.max(...a.map(x => x[2])), loA = Math.min(...a.map(x => x[3])), hiB = b.length ? Math.max(...b.map(x => x[2])) : hiA, loB = b.length ? Math.min(...b.map(x => x[3])) : loA;
  const r30 = Math.max(...c.slice(-30).map(x => x[2])) - Math.min(...c.slice(-30).map(x => x[3]));
  return { vwap: +vwap.toFixed(2), emaF: +ema(9).toFixed(2), emaS: +ema(21).toFixed(2), hh: hiA > hiB && loA > loB, ll: hiA < hiB && loA < loB, atr: +atr.toFixed(2), range: r30 < atr * 6 };
}
function fiiOf(days) { // same rules as the app's FII tab
  if (!days || !days.length) return null;
  const g = (o, k) => { if (!o) return 0; const f = Object.keys(o).find(x => x.replace(/\s+/g, ' ').trim() == k); return f ? +o[f] || 0 : 0; };
  const c = rows => { const o = rows.FII; if (!o) return null; const fl = g(o, 'future index long'), fs = g(o, 'future index short'); return { fut: fl - fs, lp: fl + fs ? fl / (fl + fs) * 100 : 0, call: g(o, 'option index call long') - g(o, 'option index call short'), put: g(o, 'option index put long') - g(o, 'option index put short') }; };
  const f = c(days[0].rows), fb = days[1] ? c(days[1].rows) : null; if (!f) return null; let s = 0;
  if (fb) { const dF = f.fut - fb.fut, dL = f.lp - fb.lp, dC = f.call - fb.call, dP = f.put - fb.put; if (Math.abs(dF) > 2000) s += Math.sign(dF); if (Math.abs(dL) >= .5) s += Math.sign(dL); if (Math.abs(dC) > 5000) s += Math.sign(dC); if (Math.abs(dP) > 5000) s -= Math.sign(dP); }
  return { score: s, label: s >= 2 ? 'CE lean' : s <= -2 ? 'PE lean' : 'Neutral', longPct: +f.lp.toFixed(1), date: days[0].date };
}
function dealsOf(rows, set) { // NIFTY 50 bulk/block net value, churn (same party both sides) removed
  if (!rows) return null; const by = {};
  for (const d of rows) { if (!set.has(d.sym)) continue; const p = (by[d.sym + '|' + d.client] = by[d.sym + '|' + d.client] || { b: 0, s: 0 }); if (d.side == 'B') p.b += d.qty * d.price; else p.s += d.qty * d.price; }
  let net = 0; for (const k in by) { const p = by[k]; if (p.b > 0 && p.s > 0) continue; net += p.b - p.s; } return { net };
}
const bgv = new Map(); const bg = (key, ttl, fn) => { cached(key, ttl, fn).then(v => bgv.set(key, v), () => {}); return bgv.get(key) || null; }; // never waits: EOD files load in the background
async function buildPulse(symsIn) {
  const t0 = Date.now(), errs = {}, ages = {}, syms = symsIn && symsIn.length ? symsIn : N50.map(x => x[0]), set = new Set(syms), wOf = s => N50W[s] || 0;
  let S = null, M = null, st = null, ref = null, book = null, bars = null;
  await Promise.all([
    stocksFast(syms).then(v => { S = v; }, e => { errs.stocks = e.message; }),
    dhanState('NIFTY', '').then(v => { st = v; }, e => { errs.chain = e.message; }),
    cached('n50c', 20000, () => dhanCandles('NIFTY', 'IDX')).then(c => { const d = istDate(); bars = c.filter(x => istDate((x[0] < 1e12 ? x[0] * 1000 : x[0])) == d); }, e => { errs.bars = e.message; })]);
  if (S) { M = moversOf(S, wOf); ages.stocks = +((Date.now() - S.at) / 1000).toFixed(1); }
  if (dhanOn() && dh.token) { try { const x = await dhanInstrument('NIFTY', 'FUT'); book = bookOf(watch(x.id, x.seg)); if (book) ages.book = +((Date.now() - book.at) / 1000).toFixed(1); } catch (e) { errs.book = e.message; } }
  const spot = (st && st.spot) || (M && M.spot) || 0, step = INDEX.NIFTY.step;
  if (RAD.chain.day == istDate()) { const L = RAD.chain.NIFTY, hm = new Date(Date.now() + 19800000 - 300000).toISOString().slice(11, 16); for (const s of L) if (s.t <= hm) ref = s; if (!ref && L.length > 1) ref = L[0]; }
  const fl = st ? flowOf(st.rows, ref, spot, step) : { flow: null, oi: null }; if (st) ages.chain = 0;
  const part = bg('rpart', 900000, radarParticipants), fd = bg('rfii', 900000, radarFiiDii), dl = bg('rdeals', 600000, radarDeals);
  let cash = null; try { const rows = fd && fd.rows || []; const v = w => { const r = rows.find(x => new RegExp(w, 'i').test(x.category || '')); return r ? num(String(r.netValue).replace(/,/g, '')) : NaN; }; if (rows.length) cash = { fii: v('FII'), dii: v('DII') }; } catch (e) {}
  const sc = structOf(bars); if (sc) ages.bars = 0;
  const read = BXA.read({ spot, step, movers: M, flow: fl.flow, oi: fl.oi, big: book, struct: sc, fii: part ? fiiOf(part.days) : null, cash, deals: dl ? dealsOf(dl.rows, set) : null, ages });
  let pk = null; if (st) { const dte = Math.max(.3, (Date.parse(st.expiry + 'T15:30:00+05:30') - Date.now()) / 864e5); pk = BXA.pick(st.rows, { side: read.lean, spot, step, lo: 10, hi: 150, tYears: dte / 365, atr: sc && sc.atr }); }
  const g = o => o ? [o.ltp, o.vol, o.oi, o.iv] : [0, 0, 0, 0], atm = Math.round(spot / step) * step;
  return { ok: true, version: VERSION, at: Date.now(), ms: Date.now() - t0, index: 'NIFTY', spot, prev: st ? st.prev : M ? M.prev : 0, expiry: st ? st.expiry : '', read, pick: pk,
    movers: M ? { sum: M.sum, sum5: M.sum5, ups: M.ups, n: M.n, wUp: M.wUp, wDn: M.wDn, wsum: M.wsum, ix5: M.ix5, missing: M.missing, rows: M.rows } : null, feed: S ? S.feed : 0,
    chainNow: st ? { t: new Date(Date.now() + 19800000).toISOString().slice(11, 16), spot, expiry: st.expiry, rows: st.rows.filter(r => Math.abs(r.k - atm) <= 15 * step).map(r => [r.k].concat(g(r.CE), g(r.PE))) } : null,
    book, struct: sc, errs, ages };
}
const lives = new Set();
function liveStream(u, req, res) { // Server-Sent Events: the pulse every 2 s (market hours) so the app's analyst stays current without polling
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
  const syms = [...new Set((u.searchParams.get('syms') || '').toUpperCase().split(',').map(s => s.trim()).filter(SYM_OK))].slice(0, 60);
  const s = { res, syms, busy: false }; lives.add(s);
  const tick = async () => { if (s.busy) return; s.busy = true; try { const p = await cached('pulse' + syms.join(), 1800, () => buildPulse(syms)); res.write('data: ' + JSON.stringify(p) + '\n\n'); } catch (e) { res.write('data: ' + JSON.stringify({ ok: false, error: e.message }) + '\n\n'); } s.busy = false; };
  tick(); const iv = setInterval(tick, 2000); req.on('close', () => { clearInterval(iv); lives.delete(s); });
}
setInterval(() => { for (const s of lives) try { s.res.write(': keep-alive\n\n'); } catch (e) {} }, 15000).unref();
async function prewarm() { // 20-session volume history of the 50 stocks, once a day, paced on the Dhan history lane
  try { if (!dhanOn()) return; await dhanLogin(); const ids = await eqIds(N50.map(x => x[0])); for (const [s, id] of Object.entries(ids)) await eqHistory(s, id).catch(() => {}); log('NIFTY 50 history ready:', Object.keys(ids).length, 'stocks'); } catch (e) { log('prewarm', e.message); }
}
setInterval(() => { const hm = new Date(Date.now() + 19800000).toISOString().slice(11, 16); if (hm == '08:50') prewarm(); }, 60000).unref();
/* 11.8.2: keep the Dhan login alive by itself. If the first TOTP login after a wake/restart fails, or Dhan rejects the token, try again every minute (Dhan allows one new token per ~2 min, so dhanLogin waits 125 s between tries). */
setInterval(() => { if (!dhanOn() || dh.token || dh.login) return; dhanLogin().then(() => { log('Dhan login (auto retry) ok'); return dhanMaster(); }).catch(e => log('Dhan auto login:', e.message)); }, 60000).unref();

/* analyst engine, shared with the BlastX app (same code) */
/* BlastX V6 analyst engine (shared by the app and the backend, same code).
   Rule-based, no cloud AI: joins intraday flow (NIFTY 50 push, breadth, option flow, OI build, order book / big hands, structure)
   with end-of-day context (FII/DII index OI, FII/DII cash, NIFTY 50 bulk/block deals) into one read and picks the strike with the best target room.
   Pure functions: no DOM, no network. One call takes well under a millisecond. */
var BXA=(function(){
var cl=function(v,a,b){return v<a?a:v>b?b:v};
var W={push:18,breadth:8,flow:18,oi:10,big:16,struct:16,fii:7,cash:3,deals:4};
var NAME={push:'NIFTY 50 push',breadth:'Breadth',flow:'Option flow',oi:'OI build',big:'Big hands (book)',struct:'Structure',fii:'FII OI (EOD)',cash:'FII/DII cash (EOD)',deals:'Bulk/block (EOD)'};
function sg(v,d){d=d==null?1:d;return(v>0?'+':'')+(+v).toFixed(d)}
/* I: {spot, step, movers:{sum,sum5,ups,n,wUp,wDn,wsum}, flow:{lean}, oi:{dCE,dPE}, big:{imb,src,walls:{bid,ask}}, struct:{vwap,emaF,emaS,hh,ll,atr,range}, fii:{score,label}, cash:{fii,dii}, deals:{net}, ages:{...} } */
function read(I){I=I||{};var P=[],step=I.step||50;
  var add=function(k,v,txt,age){if(v==null||!isFinite(v))return;P.push({k:k,name:NAME[k],w:W[k],v:cl(v,-1,1),txt:txt,age:age==null?null:age})};
  var M=I.movers;if(M&&isFinite(M.sum)){var unit=step*.24,p5=M.sum5!=null?M.sum5:null;add('push',(p5!=null?p5*.65:0)/unit+M.sum/(unit*5)*.35,'Top stocks push '+sg(M.sum,1)+' pts aaj'+(p5!=null?', '+sg(p5,1)+' pts pichhle 5 min':''),I.ages&&I.ages.stocks)}
  if(M&&M.wsum>0&&M.wUp!=null)add('breadth',(M.wUp-M.wDn)/M.wsum*1.6,M.ups+'/'+M.n+' stocks hare (weight '+Math.round(M.wUp/M.wsum*100)+'% upar)',I.ages&&I.ages.stocks);
  var F=I.flow;if(F&&isFinite(F.lean))add('flow',F.lean*1.3,F.lean>.15?'Calls me kharid / puts me writing':F.lean<-.15?'Puts me kharid / calls me writing':'Calls aur puts barabar',I.ages&&I.ages.chain);
  var O=I.oi;if(O&&(O.dCE||O.dPE)){var t=Math.abs(O.dCE)+Math.abs(O.dPE);add('oi',t?(O.dPE-O.dCE)/t:0,'ATM ke paas OI: PE '+sg(O.dPE/1000,0)+'k, CE '+sg(O.dCE/1000,0)+'k ('+(O.dPE>O.dCE?'put writing = support':'call writing = upar rukawat')+')',I.ages&&I.ages.chain)}
  var G=I.big;if(G&&isFinite(G.imb))add('big',G.imb*1.5,(G.imb>.12?'Bade buyers aage':G.imb<-.12?'Bade sellers aage':'Book barabar')+' ('+(G.src||'book')+(G.walls&&(G.walls.bid||G.walls.ask)?', wall '+(G.walls.bid?'bid '+G.walls.bid:'')+(G.walls.ask?' ask '+G.walls.ask:''):'')+')',I.ages&&I.ages.book);
  var S=I.struct;if(S&&S.vwap&&I.spot){var a=Math.max(S.atr||step*.4,1),v1=cl((I.spot-S.vwap)/(a*2),-1,1),v2=S.emaF&&S.emaS?cl((S.emaF-S.emaS)/(a*.8),-1,1):0,v3=S.hh?.6:S.ll?-.6:0;
    add('struct',v1*.45+v2*.35+v3*.2,'Index VWAP se '+sg(I.spot-S.vwap,1)+' pts, EMA '+(S.emaF>S.emaS?'upar':'neeche')+(S.hh?', higher high':S.ll?', lower low':'')+(S.range?' · range market':''),I.ages&&I.ages.bars)}
  var Fi=I.fii;if(Fi&&isFinite(Fi.score))add('fii',Fi.score/3,Fi.label+' (score '+sg(Fi.score,0)+')',null);
  var Ca=I.cash;if(Ca&&(isFinite(Ca.fii)||isFinite(Ca.dii))){var net=(Ca.fii||0)+(Ca.dii||0)*.5;add('cash',net/3000,'FII '+sg(Ca.fii||0,0)+' Cr, DII '+sg(Ca.dii||0,0)+' Cr',null)}
  var D=I.deals;if(D&&isFinite(D.net)&&D.net)add('deals',D.net/5e9,'NIFTY 50 deals net '+(D.net>=0?'+':'-')+'₹'+(Math.abs(D.net)/1e7).toFixed(0)+' Cr',null);
  var tw=0,s=0,all=0;for(var k in W)all+=W[k];for(var i=0;i<P.length;i++){tw+=P[i].w;s+=P[i].v*P[i].w}
  var score=tw?s/tw*100:0,cov=tw/all,intra=P.filter(function(p){return p.age!==null}).reduce(function(a,p){return a+p.w},0);
  var agree=P.filter(function(p){return Math.abs(p.v)>.15&&Math.sign(p.v)===Math.sign(score)}).length,against=P.filter(function(p){return Math.abs(p.v)>.15&&Math.sign(p.v)===-Math.sign(score)}).length;
  var range=S&&S.range,need=range?45:30,lean=score>=need?'CE':score<=-need?'PE':'WAIT';
  var conf=Math.round(cl(Math.abs(score)*(.55+.45*cov)*(1+.04*(agree-against)),0,99));
  var why=P.slice().sort(function(a,b){return Math.abs(b.v*b.w)-Math.abs(a.v*a.w)}).slice(0,3).map(function(p){return p.name+': '+p.txt});
  var line=lean==='WAIT'?(range?'Range market, breakout ka intezaar':'Dono taraf barabar, ruko'):(lean==='CE'?'CE side':'PE side')+' · '+agree+' saath, '+against+' ulta';
  return{score:Math.round(score),lean:lean,conf:conf,cov:Math.round(cov*100),intraW:intra,parts:P,why:why,line:line,range:!!range}}
/* normal CDF */
function N(x){var t=1/(1+.2316419*Math.abs(x)),d=.3989423*Math.exp(-x*x/2),p=d*t*(.3193815+t*(-.3565638+t*(1.781478+t*(-1.821256+t*1.330274))));return x>0?1-p:p}
/* chain rows: [{k,CE:{ltp,vol,oi,iv},PE:{...}}]; opt: {side,spot,step,lo,hi,tYears,slPct,atr} */
function walls(rows,spot){var ce=null,pe=null;for(var i=0;i<rows.length;i++){var r=rows[i];if(r.k>spot&&r.CE&&(!ce||r.CE.oi>ce.oi))ce={k:r.k,oi:r.CE.oi};if(r.k<spot&&r.PE&&(!pe||r.PE.oi>pe.oi))pe={k:r.k,oi:r.PE.oi}}return{ce:ce&&ce.oi>0?ce.k:null,pe:pe&&pe.oi>0?pe.k:null}}
function pick(rows,o){if(!rows||!rows.length||!o||!o.side||o.side==='WAIT')return null;var side=o.side,spot=o.spot,step=o.step||50,wl=walls(rows,spot);
  var wall=side==='CE'?wl.ce:wl.pe,room=wall?Math.abs(wall-spot):step*4;var atr=o.atr||step*.6,move=cl(Math.min(room*.85,atr*3),step*.4,step*5);
  var vols=rows.map(function(r){return r[side]&&r[side].vol||0}).filter(function(v){return v>0}).sort(function(a,b){return a-b}),med=vols.length?vols[Math.floor(vols.length/2)]:0,T=Math.max(o.tYears||2/365,.4/365),out=[];
  for(var i=0;i<rows.length;i++){var r=rows[i],L=r[side];if(!L||!(L.ltp>0))continue;var otm=side==='CE'?(r.k-spot)/step:(spot-r.k)/step;if(otm<-2||otm>8)continue;if(L.ltp<(o.lo||5)||L.ltp>(o.hi||200))continue;if(med&&L.vol<med*.2)continue;
    var iv=(L.iv>1?L.iv/100:L.iv)||.13,d1=(Math.log(spot/r.k)+iv*iv/2*T)/(iv*Math.sqrt(T)),delta=side==='CE'?N(d1):1-N(d1),gamma=Math.exp(-d1*d1/2)/2.5066/(spot*iv*Math.sqrt(T));
    var gain=delta*move+.5*gamma*move*move,risk=L.ltp*(o.slPct||.25),rr=gain/Math.max(.05,risk),pct=gain/L.ltp;
    out.push({k:r.k,ty:side,ltp:L.ltp,delta:+delta.toFixed(2),gain:+gain.toFixed(1),rr:+rr.toFixed(2),pct:Math.round(pct*100),vol:L.vol,oi:L.oi,room:Math.round(room),wall:wall})}
  out.sort(function(a,b){return b.rr-a.rr});return{best:out[0]||null,top:out.slice(0,3),wall:wall,room:Math.round(room),move:Math.round(move),walls:wl}}
/* judge one entry (blast / RD card) against the read */
function judge(c,R,minS){if(!R||!c)return null;minS=minS||35;var side=c.ty,s=R.score,need=side==='CE'?s:-s;
  var v=Math.abs(s)<minS?'neutral':need>0?'with':'against';return{v:v,score:s,lean:R.lean,conf:R.conf,txt:v==='with'?'Radar saath ('+R.lean+' '+R.conf+'%)':v==='against'?'Radar ulta ('+R.lean+' '+R.conf+'%)':'Radar neutral ('+(s>0?'+':'')+s+')'}}
return{read:read,pick:pick,walls:walls,judge:judge,W:W,NAME:NAME}})();


/* ---------- routes ---------- */
const events = [];
const limits = { maxLots: 0, maxLossDay: 0, maxOrdersDay: 0, squareOff: '-' };
const NO_ORDERS = 'This backend is data only and cannot place orders. Keep Order route on "Practice in this app".';
function argsOf(u) {
  const index = (u.searchParams.get('index') || 'NIFTY').toUpperCase(), type = (u.searchParams.get('type') || 'IDX').toUpperCase();
  const strike = +u.searchParams.get('strike') || 0, expiry = u.searchParams.get('expiry') || '';
  if (!INDEX[index]) throw new Error('Only NIFTY and SENSEX are supported');
  if (!['IDX', 'CE', 'PE', 'FUT'].includes(type)) throw new Error('Unknown type ' + type);
  if ((type == 'CE' || type == 'PE') && !strike) throw new Error('Strike is missing');
  return [index, type, strike, expiry];
}
const routes = {
  '/health': async () => ({ ok: true, version: VERSION, api: API, mode: 'paper', orders: BOT.mode === 'live', bot: { mode: BOT.mode, on: BOT.on, killed: BOT.killed, engineAgo: BOT.engineAt ? Math.round((Date.now() - BOT.engineAt) / 1000) : null },
    dhan: { configured: dhanOn(), tokenOk: !!dh.token, tokenErr: dh.err },
    angel: { configured: angelOn(), err: an.err },
    live: { feed: { up: feed.up && Date.now() - feed.at < 30000 }, depth200: [...books.values()].filter(b => Date.now() - b.bidAt < 10000).length },
    stream: true, micro: true, streams: streams.size, recording: REC.size, radar: true,
    pulse: true, analyst: true, n50: N50.length, eqFeed: [...eqT.values()].filter(t => Date.now() - t.at < 10000).length, lives: lives.size }),
  '/state': async u => {
    const [index] = argsOf(u), wanted = u.searchParams.get('expiry') || '';
    const r = await either(() => dhanState(index, wanted), () => angelState(index, wanted));
    return { ok: true, api: API, index, lot: INDEX[index].lot, ...r.data, atr: 0, source: r.source, note: r.note, ticks: feed.up && Date.now() - feed.at < 5000,
      broker: { mode: 'paper', killed: false, limits, day: { total: 0, entries: 0 } } };
  },
  '/daycsv': async u => { // 11.2: one day's 1-min option CSV saved on this server (build=1 makes it now; after 15:36 it is made by itself)
    const q = u.searchParams, index = (q.get('index') || 'NIFTY').toUpperCase(), date = q.get('date') || istDate();
    if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return { ok: false, error: 'date YYYY-MM-DD' };
    const kind = q.get('kind') || ''; if (kind === 'depth' || kind === 'depth200' || kind === '30s' || kind === 'chain') { const fn = kind === 'chain' ? 'BlastX-chain-' + index + '-' + date + '.csv' : kind === 'depth' ? 'BlastX-depth-' + index + '-' + date + '.csv' : kind === '30s' ? 'BlastX-30s-' + index + '-' + date + '.csv' : 'BlastX-depth200-' + date + '.csv', fp2 = require('path').join(DATA_DIR, fn); try { return { ok: true, index, date, file: fn, csv: require('fs').readFileSync(fp2, 'utf8') }; } catch (e) { return { ok: false, error: fn + ' nahi mili' }; } }
    const fp = dayPath(index, date, 'csv'), fs = require('fs');
    if (q.get('build') === '1' || !fs.existsSync(fp)) { if (!dhanOn()) return { ok: false, error: 'Dhan login set nahi' }; const r = await dayRun(index, date, +q.get('w') || 8); if (!r.ok) return r; }
    return { ok: true, index, date, file: require('path').basename(fp), csv: fs.readFileSync(fp, 'utf8') };
  },
  '/vacuum': async u => { // 11.4: 200-level order-flow summary for one option (runner trail helper)
    const q = u.searchParams, index = (q.get('index') || 'NIFTY').toUpperCase(), ty = (q.get('ty') || 'CE').toUpperCase(), k = +q.get('k');
    if (!dhanOn()) return { ok: false, error: 'Dhan login set nahi' }; const d = await vacuumOf(index, ty, k, q.get('expiry') || ''); return d ? { ok: true, ...d } : { ok: false, error: 'depth abhi nahi' };
  },
  '/daylist': async () => ({ ok: true, days: dayList(), auto: dayAuto }),
  '/dayfiles': async u => { // 11.7: every file saved for one day (1-min options, 30s candles, chain, depth, depth200, bot trades)
    const date = u.searchParams.get('date') || istDate(), fs = require('fs'); if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return { ok: false, error: 'date YYYY-MM-DD' };
    let L = []; try { L = fs.readdirSync(DATA_DIR).filter(f => f.includes(date)).map(f => ({ file: f, kb: Math.round(fs.statSync(require('path').join(DATA_DIR, f)).size / 1024) })); } catch (e) {} return { ok: true, date, files: L };
  },
  '/dayfile': async u => { // 11.7: one saved file of a day, by name
    const f = String(u.searchParams.get('file') || ''); if (!/^[A-Za-z0-9._-]+$/.test(f) || !/\d{4}-\d{2}-\d{2}/.test(f)) return { ok: false, error: 'file naam galat' }; const fs = require('fs'), fp = require('path').join(DATA_DIR, f);
    if (!fs.existsSync(fp)) return { ok: false, error: 'file nahi mili' }; return { ok: true, file: f, csv: fs.readFileSync(fp, 'utf8') };
  },
  '/realday': async u => {
    const q0 = u.searchParams, own = dayLoad((q0.get('index') || 'NIFTY').toUpperCase(), q0.get('date') || ''); if (own) return own;
    if (!dhanOn()) return { ok: false, error: 'Dhan login set nahi (asli purana data sirf Dhan se)' };
    const q = u.searchParams, w = Math.max(1, Math.min(10, +q.get('w') || 10)), ec = Math.max(0, Math.min(3, q.get('ec') == null ? 1 : +q.get('ec')));
    return await realDay((q.get('index') || 'NIFTY').toUpperCase(), q.get('date') || '', w, ec);
  },
  '/realrange': async u => { // 11.8.1: from..to (max 31 days), ATM +-w (max 10), weekly or monthly expiry code 1-3
    const q = u.searchParams, index = (q.get('index') || 'NIFTY').toUpperCase(), from = q.get('from') || '', to = q.get('to') || from;
    if (!/^\d{4}-\d{2}-\d{2}$/.test(from) || !/^\d{4}-\d{2}-\d{2}$/.test(to) || from > to) return { ok: false, error: 'from / to YYYY-MM-DD' };
    if ((Date.parse(to) - Date.parse(from)) / 864e5 > 30) return { ok: false, error: 'ek baar me max 31 din (Dhan ki limit)' };
    if (!dhanOn()) return { ok: false, error: 'Dhan login set nahi (asli purana data sirf Dhan se)' };
    const w = Math.max(1, Math.min(10, +q.get('w') || 10)), ec = Math.max(1, Math.min(3, +q.get('ec') || 1)), flag = q.get('flag') === 'MONTH' ? 'MONTH' : 'WEEK';
    return await realRange(index, from, to, w, ec, flag);
  },
  '/idx1m': async u => { // 11.4.1: NIFTY / SENSEX index 1-min candles from Dhan /charts/intraday for from..to (max 85 days per call)
    const q = u.searchParams, index = (q.get('index') || 'NIFTY').toUpperCase(), I = INDEX[index], from = q.get('from') || '', to = q.get('to') || from;
    if (!I) return { ok: false, error: 'index NIFTY ya SENSEX' };
    if (!/^\d{4}-\d{2}-\d{2}$/.test(from) || !/^\d{4}-\d{2}-\d{2}$/.test(to) || from > to) return { ok: false, error: 'from / to YYYY-MM-DD' };
    if ((Date.parse(to) - Date.parse(from)) / 864e5 > 85) return { ok: false, error: 'ek baar me max 85 din' };
    if (!dhanOn()) return { ok: false, error: 'Dhan login set nahi' };
    const j = await dhan('/charts/intraday', { securityId: String(I.id), exchangeSegment: 'IDX_I', instrument: 'INDEX', interval: '1', oi: false, fromDate: from + ' 09:15:00', toDate: to + ' 15:31:00' }, 'dhist', 260);
    const c = (j.timestamp || []).map((t, i) => [t < 1e12 ? t * 1000 : t, +j.open[i], +j.high[i], +j.low[i], +j.close[i]]);
    return { ok: true, index, from, to, n: c.length, c };
  },
  '/candles': async u => {
    const a = argsOf(u), r = await cached('c' + a.join(), 15000, () => either(() => dhanCandles(...a), () => angelCandles(...a)));
    return { ok: true, candles: r.data, source: r.source, note: r.note };
  },
  '/ticks': async u => { // 11.9.2: fast prices for the app (it asks every 0.4 s): live feed LTP/bid/ask/volume of ATM +-TICK_STRIKES, no Dhan REST call
    const index = (u.searchParams.get('index') || 'NIFTY').toUpperCase(), I = INDEX[index]; if (!I) return { ok: false, error: 'index NIFTY ya SENSEX' };
    if (!dhanOn()) return { ok: false, error: 'Dhan login set nahi' }; tickSubs(index, u.searchParams.get('expiry') || '').catch(() => {});
    const now = Date.now(), sp = spots.get(String(I.id)), px = {}; let n = 0;
    for (const [id, m] of TK.map) { if (m.u !== index) continue; const t = ticks.get(id); if (!t || now - t.at > 15000 || !(t.ltp > 0)) continue; px[m.k + m.ty] = [t.ltp, t.bid || 0, t.ask || 0, t.vol || 0]; n++; }
    return { ok: true, index, spot: sp && now - sp.at < 15000 ? sp.ltp : 0, n, px, feed: feed.up && now - feed.at < 15000 };
  },
  '/depth': async u => {
    const a = argsOf(u); if (a[1] == 'IDX') a[1] = 'FUT';
    const r = await either(() => dhanDepth(...a), () => angelDepth(...a));
    if (r.source == 'dhan' && a[1] != 'FUT') recFor(...a).catch(() => {});
    const levels = Math.max(1, Math.min(200, +u.searchParams.get('levels') || 200)), d = r.data;
    return { ok: true, ...d, bids: d.bids.slice(0, levels), asks: d.asks.slice(0, levels), source: r.source, note: r.note };
  },
  '/focus': async u => {
    const a = argsOf(u);
    if (dhanOn() && dh.token) dhanInstrument(...a).then(x => watch(x.id, x.seg)).catch(() => {});
    if (dhanOn() && dh.token && (a[1] == 'CE' || a[1] == 'PE')) recFor(...a).catch(() => {});
    return { ok: true };
  },
  '/log/ev': async (u, body) => { for (const r of (body && body.rows) || []) events.push(r); events.splice(0, Math.max(0, events.length - 3000)); return { ok: true }; },
  '/report': async () => ({ ok: true, rows: events }),
  '/micro': async u => { // 9.1: per-second rows recorded from the Dhan live feed
    if (u.searchParams.get('probe')) return { ok: true, micro: 1, ready: dhanOn() && !!dh.token, recording: REC.size };
    const a = argsOf(u);
    if (a[1] != 'CE' && a[1] != 'PE') throw new Error('micro rows are for CE or PE');
    if (!dhanOn()) throw new Error('micro rows need the Dhan live feed (DHAN_ variables)');
    await dhanLogin();
    const { r } = await recFor(...a), from = +u.searchParams.get('from') || 0;
    return { ok: true, rows: r.rows.filter(x => x[0] >= from), src: 'dhan-feed', now: +istSec().toFixed(3) };
  },
  '/broker': async () => ({ ok: true, mode: 'paper', exec: 'paper', dhanReady: false, angelReady: false, positions: [], events: [], limits, day: { total: 0, entries: 0 }, killed: false, killReason: '', liveBotAllowed: false })
};
for (const p of ['/order', '/exit', '/modify', '/kill', '/bot', '/exec']) routes[p] = async () => ({ ok: false, error: NO_ORDERS });
routes['/radar/stocks'] = async u => { // 9.2 (10.0: no syms = NIFTY 50, up to 60 symbols, live feed prices)
  let syms = [...new Set((u.searchParams.get('syms') || '').toUpperCase().split(',').map(s => s.trim()).filter(SYM_OK))].slice(0, 60);
  if (!syms.length) syms = N50.map(x => x[0]);
  return { ok: true, ...(await stocksFast(syms)), weights: N50W };
};
routes['/radar/pulse'] = async u => { // 10.0: stocks + chain + book + structure + EOD context + analyst read, one call
  const syms = [...new Set((u.searchParams.get('syms') || '').toUpperCase().split(',').map(s => s.trim()).filter(SYM_OK))].slice(0, 60);
  return cached('pulse' + syms.join(), 1800, () => buildPulse(syms));
};
routes['/analyst'] = async u => { const p = await routes['/radar/pulse'](u); return { ok: true, at: p.at, ms: p.ms, spot: p.spot, read: p.read, pick: p.pick, ages: p.ages, errs: p.errs }; }; // 10.0
routes['/radar/live'] = async () => ({ ok: false, error: '/radar/live is an event stream; open it with EventSource' }); // 10.0, handled below
routes['/radar/n50'] = async () => ({ ok: true, list: N50 }); // 10.0
routes['/radar/chain'] = async u => { // 9.2: per-minute chain samples recorded on the server since the open
  const [index] = argsOf(u), from = u.searchParams.get('from') || '';
  const L = RAD.chain.day == istDate() ? RAD.chain[index] : [];
  return { ok: true, index, day: RAD.chain.day, step: INDEX[index].step, cols: 'k,ceLtp,ceVol,ceOi,ceIv,peLtp,peVol,peOi,peIv', samples: L.filter(x => x.t > from), recording: dhanOn() && !!dh.token };
};
routes['/radar/deals'] = async () => ({ ok: true, ...(await radarDeals()) }); // 9.2
routes['/radar/participants'] = async () => ({ ok: true, ...(await radarParticipants()) }); // 9.2
routes['/radar/fiidii'] = async () => ({ ok: true, ...(await radarFiiDii()) }); // 9.2
routes['/tape'] = async () => ({ ok: false, error: '/tape is an event stream; open it with EventSource' });
routes['/tapehist'] = async () => ({ ok: false, error: 'tapehist' });
routes['/stream'] = async () => ({ ok: false, error: '/stream is an event stream; open it with EventSource' }); // handled in the server below

/* ---------- 11.0: BlastX bot. Real Dhan orders ONLY when BOT_MODE=live. Default is dry run (logs the exact order, sends nothing). ---------- */
// Orders come only from the BlastX engine running on this same server (bot.js, localhost + BOT_SECRET).
// The phone app can see the bot, switch it on/off and press KILL; it cannot send an order itself.
const BOT = {
  mode: String(E.BOT_MODE || 'dry').toLowerCase() === 'live' ? 'live' : 'dry',
  on: String(E.BOT_START || 'off').toLowerCase() === 'on',
  lots: Math.max(1, Math.min(+E.BOT_LOTS || 1, +E.BOT_LOTS_HARDCAP || 2)),
  slPts: +E.BOT_SL_PTS || 10, tgPts: +E.BOT_TGT_PTS || 15, trail: +E.BOT_TRAIL_PTS || 0,
  dayT: +E.BOT_DAY_TARGET_PTS || 25, dayL: +E.BOT_DAY_LOSS_PTS || 20, maxTrades: +E.BOT_MAX_TRADES || 4, maxOpen: +E.BOT_MAX_OPEN || 1,
  cool: (+E.BOT_COOLDOWN_SEC || 180) * 1000, buf: E.BOT_LIMIT_BUF != null ? +E.BOT_LIMIT_BUF : 0.5, product: E.BOT_PRODUCT || 'INTRADAY',
  secret: E.BOT_SECRET || '', fillWait: (+E.BOT_FILL_WAIT_SEC || 20) * 1000, from: E.BOT_FROM || '09:16', until: E.BOT_LAST_ENTRY || '15:00', sqoff: E.BOT_SQUAREOFF || '15:15',
  index: String(E.BOT_INDEX || 'NIFTY,SENSEX').toUpperCase().split(',').map(s => s.trim()).filter(Boolean),
  style: String(E.BOT_STYLE || 'managed').toLowerCase() === 'super' ? 'super' : 'managed',
  killed: false, day: '', trades: [], log: [], file: E.BOT_STATE_FILE || require('path').join(process.cwd(), 'bot-state.json')
};
const botLog = (...a) => { const l = istStamp(Date.now()).slice(11) + ' ' + a.join(' '); BOT.log.unshift(l); if (BOT.log.length > 80) BOT.log.length = 80; log('[bot]', ...a) };
const r05 = v => Math.round(v * 20) / 20, hmNow = () => istStamp(Date.now()).slice(11, 16);
function botSave() { try { require('fs').writeFileSync(BOT.file, JSON.stringify({ day: BOT.day, on: BOT.on, killed: BOT.killed, trades: BOT.trades, log: BOT.log.slice(0, 40) })) } catch (e) {} }
function botLoad() { try { const j = JSON.parse(require('fs').readFileSync(BOT.file, 'utf8')); if (j.day === istDate()) { BOT.day = j.day; BOT.trades = j.trades || []; BOT.killed = !!j.killed; BOT.on = !!j.on; BOT.log = j.log || [] } } catch (e) {} }
function botDay() { const d = istDate(); if (BOT.day !== d) { if (BOT.day && BOT.trades.length) try { require('fs').writeFileSync(require('path').join(DATA_DIR, 'BlastX-bot-' + BOT.day + '.json'), JSON.stringify({ day: BOT.day, mode: BOT.mode, trades: BOT.trades, log: BOT.log })) } catch (e) {} BOT.day = d; BOT.trades = []; BOT.killed = false; botSave() } }
botLoad();
function botStats() { botDay(); let pts = 0, loss = 0, open = 0; for (const t of BOT.trades) { if (t.status === 'done') { pts += t.pts; if (t.pts < 0) loss += -t.pts } if (t.status === 'open' || t.status === 'sent') open++ }
  return { pts: +pts.toFixed(2), lossPts: +loss.toFixed(2), trades: BOT.trades.filter(t => t.status !== 'rejected' && t.status !== 'cancelled').length, open, stop: pts >= BOT.dayT ? 'din ka target pura' : pts <= -BOT.dayL ? 'din ka loss limit' : '' } }
async function dhanCall(method, path, body) { // GET / PUT / DELETE / POST on the order lane, spaced under Dhan's 10 per second
  const token = await dhanLogin();
  return spaced('dorder', 150, async () => getJson(CFG.url.dapi + path, { method, headers: { 'access-token': token, 'client-id': CFG.dhan.id, 'Content-Type': 'application/json', Accept: 'application/json' }, body: body ? JSON.stringify(body) : undefined }));
}
async function botLtp(seg, id) { const j = await dhanCall('POST', '/marketfeed/ltp', { [seg]: [+id] }); const d = j && j.data && j.data[seg]; const x = d && (d[id] || d[String(id)]); return x ? num(x.last_price) : 0 }
async function botOrder(sig) {
  botDay(); const S = botStats(), why = [];
  const index = String(sig.index || sig.idx || '').toUpperCase(), ty = String(sig.ty || '').toUpperCase(), k = Math.round(+sig.k), I = INDEX[index];
  if (!BOT.on) why.push('bot band hai'); if (BOT.killed) why.push('KILL laga hai');
  if (!I || !['CE', 'PE'].includes(ty) || !(k > 0)) why.push('galat signal');
  if (I && !BOT.index.includes(index)) why.push(index + ' bot list me nahi');
  const hm = hmNow(); if (hm < BOT.from || hm > BOT.until) why.push('entry ka samay nahi (' + BOT.from + '-' + BOT.until + ')');
  if (E.BOT_NO_LIMIT !== '1') { if (S.stop) why.push(S.stop); if (S.trades >= BOT.maxTrades) why.push('aaj ke ' + BOT.maxTrades + ' trade pure'); } if (S.open >= BOT.maxOpen) why.push('pehle se ' + S.open + ' position khuli');
  const lastLoss = BOT.trades.filter(t => t.index === index && t.ty === ty && t.status === 'done' && t.pts < 0).map(t => t.exitAt || 0).sort().pop();
  if (lastLoss && Date.now() - lastLoss < BOT.cool) why.push('SL ke baad ' + Math.round(BOT.cool / 60000) + ' min ruko');
  if (BOT.trades.some(t => t.index === index && t.k === k && t.ty === ty && Date.now() - t.at < 300000)) why.push('isi strike par 5 min me entry ho chuki');
  if (why.length) { botLog('SKIP', index, k, ty, '-', why.join(', ')); return { ok: false, skipped: why } }
  const ins = await dhanInstrument(index, ty, k, sig.expiry || undefined); const ltp = await botLtp(ins.seg, ins.id).catch(() => 0);
  const ref = num(sig.entry) || ltp; if (!(ref > 0)) { botLog('SKIP', index, k, ty, '- bhav nahi mila'); return { ok: false, skipped: ['bhav nahi mila'] } }
  if (ltp > 0 && Math.abs(ltp - ref) > Math.max(3, ref * .15)) { botLog('SKIP', index, k, ty, '- bhav bhaag gaya', ltp, 'vs', ref); return { ok: false, skipped: ['bhav signal se door (' + ltp + ' vs ' + ref + ')'] } }
  const price = r05(Math.max(ltp || ref, ref) + BOT.buf), useApp = E.BOT_USE_APP_SLTG === '1' && num(sig.sl) > 0 && num(sig.tg) > ref, slD = useApp ? Math.min(ref - num(sig.sl), +E.BOT_SL_MAX_PTS || 20) : BOT.slPts, tgD = useApp ? num(sig.tg) - ref : BOT.tgPts, sl = r05(Math.max(.05, price - slD)), tg = r05(price + tgD), qty = BOT.lots * I.lot;
  const body = { dhanClientId: CFG.dhan.id, correlationId: 'bx' + Date.now().toString(36), transactionType: 'BUY', exchangeSegment: ins.seg, productType: BOT.product, orderType: 'LIMIT', securityId: String(ins.id), quantity: qty, price, targetPrice: tg, stopLossPrice: sl, trailingJump: BOT.trail };
  if (BOT.style === 'managed') { delete body.targetPrice; delete body.stopLossPrice; delete body.trailingJump; body.validity = 'DAY' }
  const t = { id: body.correlationId, at: Date.now(), index, k, ty, secId: String(ins.id), seg: ins.seg, qty, qtyOpen: qty, lot: I.lot, lots: BOT.lots, price, sl, tg: BOT.style === 'managed' ? 0 : tg, mode: BOT.mode, style: BOT.style, status: 'sent', grade: sig.grade || '', type: sig.type || '', body, real: 0 };
  if (BOT.mode !== 'live') { t.status = 'open'; t.fill = price; t.orderId = 'DRY-' + t.id; BOT.trades.push(t); botSave(); botLog('DRY RUN order (nahi bheja):', JSON.stringify(body)); return { ok: true, dry: true, order: body } }
  if (BOT.style === 'managed') { try { const j = await dhanCall('POST', '/orders', body); t.orderId = String(j.orderId || (j.data && j.data.orderId) || ''); t.status = /REJECT/i.test(j.orderStatus || '') ? 'rejected' : 'sent'; BOT.trades.push(t); botSave(); botLog('LIVE entry bheja', index, k, ty, 'qty', qty, '@', price, '(SL ' + sl + ' fill ke baad broker par)', 'id', t.orderId); return { ok: true, live: true, orderId: t.orderId } } catch (e) { t.status = 'rejected'; t.err = e.message; BOT.trades.push(t); botSave(); botLog('ORDER ERROR', index, k, ty, e.message); return { ok: false, error: e.message } } }
  try { const j = await dhanCall('POST', '/super/orders', body); t.orderId = String(j.orderId || (j.data && j.data.orderId) || ''); t.status = /REJECT/i.test(j.orderStatus || '') ? 'rejected' : 'sent'; BOT.trades.push(t); botSave(); botLog('LIVE order bheja', index, k, ty, 'qty', qty, '@', price, 'SL', sl, 'TGT', tg, 'id', t.orderId, j.orderStatus || ''); return { ok: true, live: true, orderId: t.orderId, status: j.orderStatus || '' } }
  catch (e) { t.status = 'rejected'; t.err = e.message; BOT.trades.push(t); botSave(); botLog('ORDER ERROR', index, k, ty, e.message); return { ok: false, error: e.message } }
}
/* ---- managed style: plain entry, broker-side SL-M order that the engine moves up, partial exits ---- */
const slBody = t => ({ dhanClientId: CFG.dhan.id, correlationId: t.id + 's' + Date.now().toString(36).slice(-4), transactionType: 'SELL', exchangeSegment: t.seg, productType: BOT.product, orderType: 'STOP_LOSS_MARKET', validity: 'DAY', securityId: t.secId, quantity: t.qtyOpen, price: 0, triggerPrice: t.sl });
async function mgPlaceSL(t) { if (!(t.qtyOpen > 0)) return; const j = await dhanCall('POST', '/orders', slBody(t)); t.slOrd = String(j.orderId || (j.data && j.data.orderId) || ''); botLog('SL broker par', t.k, t.ty, 'qty', t.qtyOpen, 'trigger', t.sl, 'id', t.slOrd) }
async function mgSlGone(t) { // cancel the SL order; true if it had already traded
  if (!t.slOrd) return false; const id = t.slOrd; await dhanCall('DELETE', '/orders/' + id).catch(e => botLog('SL cancel err', e.message));
  const o = await dhanCall('GET', '/orders/' + id).catch(() => null), st = String((o && (o.orderStatus || (o.data && o.data.orderStatus))) || '').toUpperCase(); t.slOrd = '';
  if (/TRADED/.test(st)) { const px = num(o.averageTradedPrice || (o.data && o.data.averageTradedPrice)) || t.sl; t.real += (px - t.fill) * t.qtyOpen; t.qtyOpen = 0; return true } return false }
function mgDone(t, why) { t.status = 'done'; t.exitAt = Date.now(); t.pts = +(t.real / Math.max(1, t.qty)).toFixed(2); t.exit = +(t.fill + t.pts).toFixed(2); t.out = why; botLog('CLOSED', t.k, t.ty, t.pts + ' pt', why) }
async function mgExit(t, frac, why) { // frac 1 = all, 0.5 = half of the lots
  if (t.status !== 'open') return; let q = frac >= 1 ? t.qtyOpen : Math.floor(t.lots / 2) * t.lot; if (q >= t.qtyOpen) q = t.qtyOpen; if (!(q > 0)) { botLog('Aadha exit nahi (1 lot)', t.k, t.ty); return }
  const px = await botLtp(t.seg, t.secId).catch(() => 0) || t.fill;
  if (t.mode !== 'live') { t.real += (px - t.fill) * q; t.qtyOpen -= q; botLog('DRY exit', q === t.qty ? 'pura' : 'qty ' + q, t.k, t.ty, '@', px, why); if (t.qtyOpen <= 0) mgDone(t, why); return }
  if (await mgSlGone(t)) { mgDone(t, 'SL (broker)'); return }
  await dhanCall('POST', '/orders', { dhanClientId: CFG.dhan.id, correlationId: t.id + 'x' + Date.now().toString(36).slice(-4), transactionType: 'SELL', exchangeSegment: t.seg, productType: BOT.product, orderType: 'MARKET', validity: 'DAY', securityId: t.secId, quantity: q, price: 0 })
    .then(() => botLog('EXIT market sell', t.k, t.ty, 'qty', q, why)).catch(e => botLog('EXIT ERROR', t.k, t.ty, e.message));
  t.real += (px - t.fill) * q; t.qtyOpen -= q; if (t.qtyOpen > 0) await mgPlaceSL(t).catch(e => botLog('SL place err', e.message)); else mgDone(t, why) }
async function mgMoveSL(t, sl) { sl = r05(sl); if (t.status !== 'open' || !(sl > t.sl + .45)) return; const old = t.sl; t.sl = sl;
  if (t.mode !== 'live') { botLog('DRY SL upar', t.k, t.ty, old, '->', sl); return }
  if (await mgSlGone(t)) { mgDone(t, 'SL (broker)'); return } await mgPlaceSL(t).catch(e => botLog('SL place err', e.message)); botLog('SL upar', t.k, t.ty, old, '->', sl) }
async function botExit(t, why) { // close one trade now
  if (t.style === 'managed' && t.status === 'open') return mgExit(t, 1, why);
  if (t.mode !== 'live') { const px = await botLtp(t.seg, t.secId).catch(() => 0); t.status = 'done'; t.exit = px || t.fill; t.pts = +(t.exit - t.fill).toFixed(2); t.exitAt = Date.now(); t.out = why; botLog('DRY exit', t.k, t.ty, t.exit, '(' + t.pts + ' pt)', why); return }
  if (t.status === 'sent') { await dhanCall('DELETE', '/super/orders/' + t.orderId + '/ENTRY_LEG').catch(e => botLog('cancel entry err', e.message)); t.status = 'cancelled'; t.out = why; botLog('Entry cancel', t.k, t.ty, why); return }
  for (const leg of ['TARGET_LEG', 'STOP_LOSS_LEG']) await dhanCall('DELETE', '/super/orders/' + t.orderId + '/' + leg).catch(e => botLog('cancel', leg, e.message));
  await dhanCall('POST', '/orders', { dhanClientId: CFG.dhan.id, correlationId: t.id + 'x', transactionType: 'SELL', exchangeSegment: t.seg, productType: BOT.product, orderType: 'MARKET', validity: 'DAY', securityId: t.secId, quantity: t.qty, price: 0 })
    .then(() => botLog('EXIT market sell', t.k, t.ty, 'qty', t.qty, why)).catch(e => botLog('EXIT ERROR', t.k, t.ty, e.message));
  t.exitReq = why;
}
let botBusy = false;
async function botTick() {
  if (botBusy || !BOT.trades.length) return; botBusy = true;
  try {
    botDay(); const act = BOT.trades.filter(t => t.status === 'open' || t.status === 'sent'); if (!act.length) return;
    const late = hmNow() >= BOT.sqoff;
    for (const t of act.filter(t => t.mode === 'live' && t.style === 'managed')) {
      if (t.status === 'sent') { const o = await dhanCall('GET', '/orders/' + t.orderId).catch(() => null), st = String((o && (o.orderStatus || (o.data && o.data.orderStatus))) || '').toUpperCase();
        if (/TRADED/.test(st)) { t.status = 'open'; t.fill = num(o.averageTradedPrice || (o.data && o.data.averageTradedPrice)) || t.price; t.sl = r05(Math.min(t.sl, t.fill - .05)); botLog('FILL', t.k, t.ty, '@', t.fill); await mgPlaceSL(t).catch(e => botLog('SL place err', e.message)) }
        else if (/REJECT|CANCEL/.test(st)) { t.status = st.includes('REJECT') ? 'rejected' : 'cancelled'; t.err = (o && (o.omsErrorDescription || o.orderStatus)) || ''; botLog('Order', st, t.k, t.ty, t.err) }
        else if (Date.now() - t.at > BOT.fillWait) { await dhanCall('DELETE', '/orders/' + t.orderId).catch(e => botLog('cancel entry err', e.message)); t.status = 'cancelled'; t.out = 'fill nahi hua'; botLog('Entry cancel', t.k, t.ty, 'fill nahi hua') } continue }
      if (t.status === 'open' && t.slOrd) { const o = await dhanCall('GET', '/orders/' + t.slOrd).catch(() => null), st = String((o && (o.orderStatus || (o.data && o.data.orderStatus))) || '').toUpperCase();
        if (/TRADED/.test(st)) { t.real += ((num(o.averageTradedPrice || (o.data && o.data.averageTradedPrice)) || t.sl) - t.fill) * t.qtyOpen; t.qtyOpen = 0; t.slOrd = ''; mgDone(t, 'SL (broker)') } else if (late) await mgExit(t, 1, BOT.sqoff + ' square off') }
    }
    for (const t of act.filter(t => t.mode !== 'live' && t.style === 'managed' && t.status === 'open')) { const px = await botLtp(t.seg, t.secId).catch(() => 0); if (!(px > 0)) continue; t.last = px;
      if (px <= t.sl) { t.real += (Math.min(px, t.sl) - t.fill) * t.qtyOpen; t.qtyOpen = 0; mgDone(t, 'DRY SL (SL-M, fill ' + px + ')') } else if (late) await mgExit(t, 1, BOT.sqoff + ' square off') }
    if (act.some(t => t.mode === 'live' && t.style !== 'managed')) {
      const so = await dhanCall('GET', '/super/orders').catch(e => { botLog('super orders read err', e.message); return null });
      const pos = await dhanCall('GET', '/positions').catch(() => null);
      const L = Array.isArray(so) ? so : (so && so.data) || [], PS = Array.isArray(pos) ? pos : (pos && pos.data) || [];
      for (const t of act.filter(t => t.mode === 'live' && t.style !== 'managed')) {
        const o = L.find(x => String(x.orderId) === t.orderId), st = String((o && o.orderStatus) || '').toUpperCase();
        if (t.status === 'sent') { if (/TRADED|PART/.test(st)) { t.status = 'open'; t.fill = num(o.averageTradedPrice) || t.price; botLog('FILL', t.k, t.ty, '@', t.fill) } else if (/REJECT|CANCEL/.test(st)) { t.status = st.includes('REJECT') ? 'rejected' : 'cancelled'; t.err = (o && (o.omsErrorDescription || o.orderStatus)) || ''; botLog('Order', st, t.k, t.ty, t.err) } else if (Date.now() - t.at > BOT.fillWait) await botExit(t, 'fill nahi hua ' + Math.round(BOT.fillWait / 1000) + ' sec me') }
        if (t.status === 'open') { const p = PS.find(x => String(x.securityId) === t.secId); if (p && num(p.netQty) === 0 && num(p.buyQty) > 0) { t.status = 'done'; t.exit = num(p.sellAvg); t.pts = +(t.exit - num(p.buyAvg)).toFixed(2); t.exitAt = Date.now(); t.out = t.exitReq || 'SL/target/trail'; botLog('CLOSED', t.k, t.ty, t.pts + ' pt', t.out) } else if (late && !t.exitReq) await botExit(t, BOT.sqoff + ' square off') }
      }
    }
    for (const t of act.filter(t => t.mode !== 'live' && t.style !== 'managed' && t.status === 'open')) {
      const px = await botLtp(t.seg, t.secId).catch(() => 0); if (!(px > 0)) continue; t.last = px;
      if (BOT.trail > 0) t.sl = Math.max(t.sl, r05(px - BOT.slPts));
      if (px <= t.sl) { t.status = 'done'; t.exit = t.sl; t.pts = +(t.sl - t.fill).toFixed(2); t.exitAt = Date.now(); t.out = 'SL'; botLog('DRY SL', t.k, t.ty, t.pts + ' pt') }
      else if (px >= t.tg) { t.status = 'done'; t.exit = t.tg; t.pts = +(t.tg - t.fill).toFixed(2); t.exitAt = Date.now(); t.out = 'Target'; botLog('DRY TARGET', t.k, t.ty, '+' + t.pts + ' pt') }
      else if (late) await botExit(t, BOT.sqoff + ' square off');
    }
    botSave();
  } catch (e) { botLog('tick err', e.message) } finally { botBusy = false }
}
setInterval(botTick, 2000).unref();
async function botKill() { BOT.killed = true; BOT.on = false; botLog('KILL dabaya: nayi entry band, khuli position bahar'); for (const t of BOT.trades.filter(t => t.status === 'open' || t.status === 'sent')) await botExit(t, 'KILL'); botSave() }
const isLocal = req => { if (req.headers['x-forwarded-for'] || req.headers['x-real-ip'] || req.headers['forwarded']) return false; const a = String(req.socket.remoteAddress || ''); return a === '127.0.0.1' || a === '::1' || a === '::ffff:127.0.0.1' };
async function botRoute(u, body, req) {
  const p = u.pathname, q = u.searchParams;
  if (p === '/bot/order') { // only the engine on this server may ask for an order
    const sec = Buffer.from(String((body && body.secret) || '')), my = Buffer.from(BOT.secret);
    if (!isLocal(req) || !BOT.secret || sec.length !== my.length || !crypto.timingSafeEqual(sec, my)) return { ok: false, error: 'order sirf server ke engine se' };
    return await botOrder(body || {});
  }
  if (p === '/bot/exit') { // engine saw a failed structure (fake CHoCH/BOS): close that trade
    const sec = Buffer.from(String((body && body.secret) || '')), my = Buffer.from(BOT.secret);
    if (!isLocal(req) || !BOT.secret || sec.length !== my.length || !crypto.timingSafeEqual(sec, my)) return { ok: false, error: 'sirf server ke engine se' };
    const t = BOT.trades.find(t => (t.status === 'open' || t.status === 'sent') && t.index === String(body.index || '').toUpperCase() && t.k === Math.round(+body.k) && t.ty === String(body.ty || '').toUpperCase());
    if (!t) return { ok: true, none: true }; const why = String(body.why || 'engine exit').slice(0, 60), fr = +body.frac || 1;
    if (t.style === 'managed') await mgExit(t, fr, why); else if (fr >= 1) await botExit(t, why); else botLog('Aadha exit sirf managed style me', t.k, t.ty); botSave(); return { ok: true } }
  if (p === '/bot/sl') { const sec = Buffer.from(String((body && body.secret) || '')), my = Buffer.from(BOT.secret);
    if (!isLocal(req) || !BOT.secret || sec.length !== my.length || !crypto.timingSafeEqual(sec, my)) return { ok: false, error: 'sirf server ke engine se' };
    const t = BOT.trades.find(t => t.status === 'open' && t.style === 'managed' && t.index === String(body.index || '').toUpperCase() && t.k === Math.round(+body.k) && t.ty === String(body.ty || '').toUpperCase());
    if (!t) return { ok: true, none: true }; await mgMoveSL(t, num(body.sl)); botSave(); return { ok: true, sl: t.sl } }
  if (p === '/bot/state') { const S = botStats(); return { ok: true, mode: BOT.mode, style: BOT.style, on: BOT.on, killed: BOT.killed, stats: S, cfg: { lots: BOT.lots, slPts: BOT.slPts, tgPts: BOT.tgPts, trail: BOT.trail, dayT: BOT.dayT, dayL: BOT.dayL, maxTrades: BOT.maxTrades, maxOpen: BOT.maxOpen, cooldownMin: BOT.cool / 60000, from: BOT.from, until: BOT.until, sqoff: BOT.sqoff, index: BOT.index },
    trades: BOT.trades.slice(-12).reverse().map(t => ({ at: istStamp(t.at).slice(11), index: t.index, k: t.k, ty: t.ty, qty: t.qty, price: t.price, sl: t.sl, tg: t.tg, status: t.status, fill: t.fill, exit: t.exit, pts: t.pts, qtyOpen: t.qtyOpen, out: t.out || t.err || '', mode: t.mode, last: t.last })), log: BOT.log.slice(0, 25), engine: { seenAt: BOT.engineAt || 0, ago: BOT.engineAt ? Math.round((Date.now() - BOT.engineAt) / 1000) : null } } }
  if (p === '/bot/csv') { const d = q.get('date') || istDate(); let T = null, M = BOT.mode; if (d === istDate()) { botDay(); T = BOT.trades } else { try { const j = JSON.parse(require('fs').readFileSync(require('path').join(DATA_DIR, 'BlastX-bot-' + d + '.json'), 'utf8')); T = j.trades; M = j.mode } catch (e) {} }
    if (!T) return { ok: false, error: d + ' ka bot record nahi' }; const L = ['date,time,mode,index,strike,type,lots,qty,entry,sl_last,exit,pts,status,exit_time,why'];
    for (const t of T) L.push([d, istStamp(t.at).slice(11), t.mode || M, t.index, t.k, t.ty, t.lots, t.qty, t.fill != null ? t.fill : t.price, t.sl, t.exit != null ? t.exit : '', t.pts != null ? t.pts : '', t.status, t.exitAt ? istStamp(t.exitAt).slice(11) : '', '"' + String(t.out || t.err || '').replace(/"/g, "'") + '"'].join(','));
    return { ok: true, date: d, file: 'BlastX-bot-' + d + '.csv', csv: L.join('\n') + '\n', n: T.length } }
  if (p === '/bot/days') { try { return { ok: true, days: require('fs').readdirSync(DATA_DIR).filter(f => /^BlastX-bot-\d{4}-\d{2}-\d{2}\.json$/.test(f)).map(f => f.slice(11, 21)).sort().reverse().slice(0, 60) } } catch (e) { return { ok: true, days: [] } } }
  if (p === '/bot/on') { botDay(); const v = q.get('v') === '1'; if (v && BOT.killed) return { ok: false, error: 'KILL laga hai. Reset ke liye /bot/reset' }; BOT.on = v; botSave(); botLog('Bot', v ? 'ON' : 'OFF', '(app se)'); return { ok: true, on: BOT.on } }
  if (p === '/bot/kill') { await botKill(); return { ok: true, killed: true } }
  if (p === '/bot/reset') { BOT.killed = false; botSave(); botLog('KILL hataya (bot abhi OFF hai)'); return { ok: true } }
  if (p === '/bot/ping') { if (isLocal(req)) BOT.engineAt = Date.now(); return { ok: true } }
  if (p === '/bot/setip') { const ip = q.get('ip'), flag = (q.get('flag') || 'PRIMARY').toUpperCase(); if (!/^\d+\.\d+\.\d+\.\d+$/.test(ip || '')) return { ok: false, error: 'ip=1.2.3.4 do' }; const j = await dhanCall('POST', '/ip/setIP', { dhanClientId: CFG.dhan.id, ip, ipFlag: flag }); botLog('Static IP set', ip, flag); return { ok: true, dhan: j } }
  if (p === '/bot/getip') { const j = await dhanCall('GET', '/ip/getIP'); return { ok: true, dhan: j } }
  return { ok: false, error: 'no route ' + p };
}


/* ---------- 11.9.4: 5-second recorder. NIFTY + SENSEX, ATM +-REC5_STRIKES (CE + PE): spot, LTP, bid, ask, volume, OI, IV (BS from LTP), chain IV, total buy/sell qty ---------- */
// Only adds. Reads the same Dhan live feed (no extra REST calls). One line per 5 s per index in DATA_DIR/BlastX-5s-INDEX-DATE.ndjson.
const R5 = { on: String(E.REC5_ON || 'true').toLowerCase() !== 'false', w: Math.max(2, Math.min(25, +E.REC5_STRIKES || 15)), keep: Math.max(1, Math.min(60, +E.REC5_KEEP_DAYS || 5)),
  map: new Map(), atm: {}, exp: {}, at: {}, busy: {}, n: { NIFTY: 0, SENSEX: 0 }, last: {}, idx: {}, err: '', lastTs: 0, cleaned: '' };
const R5COLS = 'strike,type(C/P),ltp,bid,ask,volume,oi,iv,iv_chain,total_buy_qty,total_sell_qty';
function r5Path(index, date) { return require('path').join(DATA_DIR, 'BlastX-5s-' + index + '-' + date + '.ndjson'); }
function r5N(x) { const t = 1 / (1 + .2316419 * Math.abs(x)), d = .3989423 * Math.exp(-x * x / 2), p = d * t * (.3193815 + t * (-.3565638 + t * (1.781478 + t * (-1.821256 + t * 1.330274)))); return x > 0 ? 1 - p : p; }
function r5Iv(ty, S, K, T, price) { // Black-Scholes implied volatility in %, r = 6.5%
  if (!(S > 0) || !(K > 0) || !(T > 0) || !(price > 0)) return 0; const r = 0.065, df = Math.exp(-r * T), intr = ty === 'C' ? Math.max(0, S - K * df) : Math.max(0, K * df - S); if (price <= intr + 0.01) return 0;
  const bs = v => { const sq = v * Math.sqrt(T), d1 = (Math.log(S / K) + (r + v * v / 2) * T) / sq, d2 = d1 - sq; return ty === 'C' ? S * r5N(d1) - K * df * r5N(d2) : K * df * r5N(-d2) - S * r5N(-d1); };
  let lo = 0.005, hi = 6; if (bs(hi) < price) return 0; for (let i = 0; i < 40; i++) { const m = (lo + hi) / 2; if (bs(m) > price) hi = m; else lo = m; } return +((lo + hi) * 50).toFixed(2);
}
async function r5Subs(index) { // keep ATM +-R5.w of the nearest expiry on the live feed, re-centred when ATM moves
  const I = INDEX[index], now = Date.now(); if (R5.busy[index] || !dh.token) return; watchTicks(String(I.id), 'IDX_I');
  const sp = spots.get(String(I.id)); let spot = sp && now - sp.at < 30000 ? sp.ltp : 0;
  if (!spot) { if (now - (R5.at[index] || 0) < 15000) return; R5.at[index] = now; try { spot = (await dhanState(index, '')).spot; } catch (e) { R5.err = index + ': ' + e.message; return; } }
  const atm = Math.round(spot / I.step) * I.step; if (R5.atm[index] === atm && R5.exp[index] && now - (R5.at[index] || 0) < 120000) return; if (now - (R5.at[index] || 0) < 10000 && R5.exp[index]) return;
  R5.busy[index] = true; R5.at[index] = now;
  try { const exp = (await dhanExpiries(index))[0]; R5.exp[index] = exp; R5.atm[index] = atm;
    for (let r = -R5.w - 2; r <= R5.w + 2; r++) for (const ty of ['CE', 'PE']) { const k = atm + r * I.step; if ([...R5.map.values()].some(m => m.u === index && m.k === k && m.ty === ty && m.exp === exp)) continue;
      try { const x = await dhanInstrument(index, ty, k, exp); watchTicks(String(x.id), x.seg); R5.map.set(String(x.id), { u: index, k, ty, exp, seg: x.seg }); } catch (e) {} }
    for (const [id, m] of R5.map) if (m.u === index && (m.exp !== exp || Math.abs(m.k - atm) > (R5.w + 6) * I.step)) R5.map.delete(id);
    R5.err = '';
  } catch (e) { R5.err = index + ': ' + e.message; } finally { R5.busy[index] = false; }
}
function r5ChainIv(index, k, ty) { const L = (RAD.chain && RAD.chain.day == istDate() && RAD.chain[index]) || []; const s = L[L.length - 1]; if (!s) return 0; const r = s.rows.find(x => x[0] == k); return r ? num(ty === 'C' ? r[4] : r[8]) : 0; }
function r5Index(index, date) { // byte offset of every snapshot line, so the app can ask "everything after time X" cheaply
  let o = R5.idx[index + date]; const fp = r5Path(index, date), fs = require('fs'); let size = 0; try { size = fs.statSync(fp).size; } catch (e) { return null; }
  if (o && o.size === size) return o;
  if (!o || o.size > size) o = { ts: [], off: [], size: 0 };
  const fd = fs.openSync(fp, 'r'); try { let pos = o.size, rest = ''; const buf = Buffer.alloc(1 << 20);
    while (pos < size) { const n = fs.readSync(fd, buf, 0, Math.min(buf.length, size - pos), pos); if (!n) break; const txt = rest + buf.toString('latin1', 0, n); let start = 0, base = pos - Buffer.byteLength(rest, 'latin1');
      for (let i = txt.indexOf('\n'); i >= 0; i = txt.indexOf('\n', start)) { const line = txt.slice(start, i); const m = /^\[(\d+)/.exec(line); if (m) { o.ts.push(+m[1]); o.off.push(base + start); } start = i + 1; }
      rest = txt.slice(start); pos += n; }
    o.size = size - Buffer.byteLength(rest, 'latin1'); } finally { fs.closeSync(fd); }
  R5.idx[index + date] = o; for (const key of Object.keys(R5.idx)) if (key !== index + date && !key.endsWith(istDate())) delete R5.idx[key]; return o;
}
function r5Read(index, date, from, max) { // snapshots with ts > from (at most max), as parsed arrays
  const o = r5Index(index, date); if (!o || !o.ts.length) return { snaps: [], more: false, total: 0 };
  let lo = 0, hi = o.ts.length; while (lo < hi) { const m = (lo + hi) >> 1; if (o.ts[m] <= from) lo = m + 1; else hi = m; }
  const end = Math.min(o.ts.length, lo + max); if (lo >= end) return { snaps: [], more: false, total: o.ts.length };
  const a = o.off[lo], b = end < o.ts.length ? o.off[end] : o.size, fs = require('fs'), fd = fs.openSync(r5Path(index, date), 'r'), buf = Buffer.alloc(b - a);
  try { fs.readSync(fd, buf, 0, b - a, a); } finally { fs.closeSync(fd); }
  const snaps = []; for (const line of buf.toString('utf8').split('\n')) if (line) try { snaps.push(JSON.parse(line)); } catch (e) {}
  return { snaps, more: end < o.ts.length, total: o.ts.length };
}
function r5Tick() { // one snapshot per index, on every 5th second (hh:mm:00, :05, :10 ...)
  if (!R5.on) return; const now = Date.now(), ts = Math.floor(now / 5000) * 5000; if (ts === R5.lastTs) return;
  const n = istNow(), wd = n.getUTCDay(), hms = n.toISOString().slice(11, 19); if (wd == 0 || wd == 6 || hms < '09:13:00' || hms > '15:31:00' || !dhanOn() || !dh.token || !FEED_ON) return;
  R5.lastTs = ts; const date = istDate(), fs = require('fs');
  if (R5.cleaned !== date) { R5.cleaned = date; try { fs.mkdirSync(DATA_DIR, { recursive: true }); const lim = istDate(Date.now() - R5.keep * 864e5); for (const f of fs.readdirSync(DATA_DIR)) { const m = /^BlastX-5s-\w+-(\d{4}-\d{2}-\d{2})\.ndjson$/.exec(f); if (m && m[1] < lim) fs.unlinkSync(require('path').join(DATA_DIR, f)); } } catch (e) {} }
  for (const index of ['NIFTY', 'SENSEX']) {
    r5Subs(index).catch(() => {}); if (hms < '09:15:00') continue;
    const I = INDEX[index], sp = spots.get(String(I.id)), spot = sp && now - sp.at < 60000 ? sp.ltp : 0, exp = R5.exp[index]; if (!spot || !exp) continue;
    const atm = Math.round(spot / I.step) * I.step, T = Math.max((Date.parse(exp + 'T15:30:00+05:30') - now) / (365 * 864e5), 1 / (365 * 24 * 60)), rows = [];
    for (const [id, m] of R5.map) { if (m.u !== index || m.exp !== exp || Math.abs(m.k - atm) > R5.w * I.step) continue; if (!feed.subs.has(id)) watchTicks(id, m.seg);
      const t = ticks.get(id); if (!t || !(t.ltp > 0) || now - t.at > 300000) continue; const ty = m.ty === 'CE' ? 'C' : 'P';
      rows.push([m.k, ty, t.ltp, t.bid || 0, t.ask || 0, t.vol || 0, t.oi || 0, r5Iv(ty, spot, m.k, T, t.ltp), r5ChainIv(index, m.k, ty), t.tbq || 0, t.tsq || 0]); }
    if (!rows.length) continue; rows.sort((x, y) => x[0] - y[0] || (x[1] < y[1] ? -1 : 1));
    try { fs.mkdirSync(DATA_DIR, { recursive: true }); fs.appendFileSync(r5Path(index, date), JSON.stringify([ts, spot, exp, rows]) + '\n'); R5.n[index] = (R5.n[index] || 0) + 1; R5.last[index] = ts; } catch (e) { R5.err = 'file: ' + e.message; }
  }
}
setInterval(() => { try { r5Tick(); } catch (e) { R5.err = e.message; } }, 1000).unref();
function r5Days() { try { const fs = require('fs'); return fs.readdirSync(DATA_DIR).map(f => /^BlastX-5s-(\w+)-(\d{4}-\d{2}-\d{2})\.ndjson$/.exec(f)).filter(Boolean).map(m => { const o = m[2] === istDate() ? r5Index(m[1], m[2]) : null; return { index: m[1], date: m[2], kb: Math.round(fs.statSync(r5Path(m[1], m[2])).size / 1024), snaps: o ? o.ts.length : null }; }).sort((a, b) => b.date.localeCompare(a.date) || a.index.localeCompare(b.index)); } catch (e) { return []; } }
function r5Csv(index, date, q) { // whole day (or a time window) as one long CSV: one row per strike per 5 s
  const w = +q.get('w') || 0, tf = q.get('from') || '', tt = q.get('to') || '', out = ['date,time,index,spot,expiry,strike,type,ltp,bid,ask,volume,vol_5s,oi,oi_chg_5s,iv,iv_chain,total_buy_qty,total_sell_qty']; let from = 0, prev = {};
  for (;;) { const r = r5Read(index, date, from, 2000); for (const s of r.snaps) { const hms = new Date(s[0] + 19800000).toISOString().slice(11, 19); from = s[0]; if (tf && hms < tf) { for (const x of s[3]) prev[x[0] + x[1]] = x; continue; } if (tt && hms > tt) continue; const atm = Math.round(s[1] / INDEX[index].step) * INDEX[index].step;
      for (const x of s[3]) { const p = prev[x[0] + x[1]]; prev[x[0] + x[1]] = x; if (w && Math.abs(x[0] - atm) > w * INDEX[index].step) continue; out.push([date, hms, index, s[1], s[2], x[0], x[1] === 'C' ? 'CE' : 'PE', x[2], x[3], x[4], x[5], p ? Math.max(0, x[5] - p[5]) : 0, x[6], p ? x[6] - p[6] : 0, x[7], x[8], x[9], x[10]].join(',')); } }
    if (!r.more) break; }
  return out.join('\n') + '\n';
}
routes['/rec5'] = async u => { // 11.9.4: 5-second snapshots after ?from= (ms), up to ?max= (default 360 = 30 min), for the Recorder app
  const q = u.searchParams, index = (q.get('index') || 'NIFTY').toUpperCase(), date = q.get('date') || istDate(); if (!INDEX[index]) return { ok: false, error: 'index NIFTY ya SENSEX' };
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return { ok: false, error: 'date YYYY-MM-DD' };
  const r = r5Read(index, date, +q.get('from') || 0, Math.max(1, Math.min(1500, +q.get('max') || 360)));
  return { ok: true, v: 1, index, date, cols: R5COLS, step: INDEX[index].step, on: R5.on, recording: R5.on && !!dh.token && feed.up, w: R5.w, total: r.total, more: r.more, snaps: r.snaps, last: R5.last[index] || 0 };
};
routes['/rec5days'] = async () => ({ ok: true, on: R5.on, w: R5.w, keep: R5.keep, days: r5Days() });
routes['/rec5csv'] = async () => ({ ok: false, error: 'rec5csv' }); // handled in the server below (plain CSV file)
routes['/rec5status'] = async () => ({ ok: true, on: R5.on, w: R5.w, keep: R5.keep, n: R5.n, last: R5.last, atm: R5.atm, exp: R5.exp, subs: R5.map.size, err: R5.err });
const r5Health = routes['/health']; routes['/health'] = async u => ({ ...(await r5Health(u)), rec5: { on: R5.on, strikes: R5.w, subs: R5.map.size, last: R5.last, err: R5.err } }); // 11.9.4
function r5Count(index) { try { const o = r5Index(index, istDate()); return o ? o.ts.length : 0; } catch (e) { return 0; } }


/* ---------- 12.0 XBlast: 1-minute order-flow recorder (futures + Rec5 strikes). Only adds; reads the same live feed. ---------- */
const FL = { on: String(E.FLOW_ON || 'true').toLowerCase() !== 'false', keep: Math.max(1, Math.min(90, +E.FLOW_KEEP_DAYS || 10)), fut: new Map(), futAt: 0, cur: new Map(), prev: new Map(), minute: 0, n: { NIFTY: 0, SENSEX: 0 }, last: {}, err: '', cleaned: '' };
const FLCOLS = 'strike,type(C/P),open,high,low,close,buy_vol,sell_vol,ofi,book_imb,oi,total_buy_qty,total_sell_qty';
function flPath(index, date) { return require('path').join(DATA_DIR, 'BlastX-flow-' + index + '-' + date + '.ndjson'); }
function flMeta(id) { return FL.fut.get(id) || R5.map.get(id) || null; }
function flBar(id, p) { let b = FL.cur.get(id); if (!b) { b = { o: p, h: p, l: p, c: p, bv: 0, sv: 0, ofi: 0, imS: 0, imN: 0, oi: 0, tbq: 0, tsq: 0 }; FL.cur.set(id, b); } return b; }
function flTrade(id, p, q, side) { if (!FL.on || !(q > 0) || !(p > 0) || !flMeta(id)) return; const b = flBar(id, p); b.h = Math.max(b.h, p); b.l = Math.min(b.l, p); b.c = p; if (side > 0) b.bv += q; else if (side < 0) b.sv += q; }
function flBook(id, t) { if (!FL.on || !flMeta(id) || !(t.ltp > 0)) return; const b = flBar(id, t.ltp); b.h = Math.max(b.h, t.ltp); b.l = Math.min(b.l, t.ltp); b.c = t.ltp; b.oi = t.oi || b.oi; b.tbq = t.tbq || 0; b.tsq = t.tsq || 0;
  const bids = t.bids || [], asks = t.asks || []; if (!bids.length || !asks.length) return; let bq = 0, aq = 0; for (const x of bids) bq += x[1] || 0; for (const x of asks) aq += x[1] || 0; if (bq + aq > 0) { b.imS += (bq - aq) / (bq + aq); b.imN++; }
  const pb = bids[0][0], qb = bids[0][1], pa = asks[0][0], qa = asks[0][1], o = FL.prev.get(id); if (o) b.ofi += (pb >= o.pb ? qb : 0) - (pb <= o.pb ? o.qb : 0) - (pa <= o.pa ? qa : 0) + (pa >= o.pa ? o.qa : 0); FL.prev.set(id, { pb, qb, pa, qa }); }
async function flFut() { if (!dh.token || Date.now() - FL.futAt < 60000) return; FL.futAt = Date.now(); for (const index of ['NIFTY', 'SENSEX']) { try { const x = await dhanInstrument(index, 'FUT'); for (const [id, m] of FL.fut) if (m.u === index && id !== String(x.id)) FL.fut.delete(id); FL.fut.set(String(x.id), { u: index, k: 0, ty: 'FUT', seg: x.seg }); watchTicks(String(x.id), x.seg); } catch (e) { FL.err = index + ' future: ' + e.message; } } }
function flFlush(mts) { const n = istNow(), wd = n.getUTCDay(), hm = new Date(mts + 19800000).toISOString().slice(11, 16); const cur = FL.cur; FL.cur = new Map(); if (wd == 0 || wd == 6 || hm < '09:15' || hm > '15:30') return;
  const date = istDate(mts), fs = require('fs'), R = { NIFTY: { fut: null, rows: [] }, SENSEX: { fut: null, rows: [] } };
  for (const [id, b] of cur) { const m = flMeta(id); if (!m || !R[m.u]) continue; const im = b.imN ? +(b.imS / b.imN).toFixed(3) : 0;
    if (m.ty === 'FUT') R[m.u].fut = [b.o, b.h, b.l, b.c, b.bv, b.sv, Math.round(b.ofi), im, b.oi]; else R[m.u].rows.push([m.k, m.ty === 'CE' ? 'C' : 'P', b.o, b.h, b.l, b.c, b.bv, b.sv, Math.round(b.ofi), im, b.oi, b.tbq, b.tsq]); }
  for (const index of ['NIFTY', 'SENSEX']) { const r = R[index]; if (!r.fut && !r.rows.length) continue; r.rows.sort((x, y) => x[0] - y[0] || (x[1] < y[1] ? -1 : 1)); const sp = spots.get(String(INDEX[index].id));
    try { fs.mkdirSync(DATA_DIR, { recursive: true }); fs.appendFileSync(flPath(index, date), JSON.stringify([mts, sp ? sp.ltp : 0, R5.exp[index] || '', r.fut, r.rows]) + '\n'); FL.n[index] = (FL.n[index] || 0) + 1; FL.last[index] = mts; } catch (e) { FL.err = 'file: ' + e.message; } }
  if (FL.cleaned !== date) { FL.cleaned = date; try { const lim = istDate(Date.now() - FL.keep * 864e5); for (const f of fs.readdirSync(DATA_DIR)) { const m = /^BlastX-flow-\w+-(\d{4}-\d{2}-\d{2})\.ndjson$/.exec(f); if (m && m[1] < lim) fs.unlinkSync(require('path').join(DATA_DIR, f)); } } catch (e) {} } }
setInterval(() => { try { if (!FL.on) return; const now = Date.now(), mts = Math.floor(now / 60000) * 60000; if (!FL.minute) FL.minute = mts; if (mts !== FL.minute) { const done = FL.minute; FL.minute = mts; flFlush(done); }
  const hms = istNow().toISOString().slice(11, 19); if (hms >= '09:12:00' && hms <= '15:31:00' && dhanOn() && FEED_ON) flFut().catch(() => {}); } catch (e) { FL.err = e.message; } }, 1000).unref();
function flLines(index, date) { try { return require('fs').readFileSync(flPath(index, date), 'utf8').split('\n').filter(Boolean).map(l => { try { return JSON.parse(l); } catch (e) { return null; } }).filter(Boolean); } catch (e) { return []; } }
function flDays() { try { const fs = require('fs'); return fs.readdirSync(DATA_DIR).map(f => /^BlastX-flow-(\w+)-(\d{4}-\d{2}-\d{2})\.ndjson$/.exec(f)).filter(Boolean).map(m => ({ index: m[1], date: m[2], kb: Math.round(fs.statSync(flPath(m[1], m[2])).size / 1024) })).sort((a, b) => b.date.localeCompare(a.date) || a.index.localeCompare(b.index)); } catch (e) { return []; } }
function flCsv(index, date) { const out = ['date,time,index,spot,expiry,kind,strike,open,high,low,close,buy_vol,sell_vol,delta,cvd_day,ofi,book_imb,oi,total_buy_qty,total_sell_qty'], cvd = {};
  for (const L of flLines(index, date)) { const hm = new Date(L[0] + 19800000).toISOString().slice(11, 16), f = L[3];
    if (f) { const d = f[4] - f[5]; cvd.F = (cvd.F || 0) + d; out.push([date, hm, index, L[1], L[2], 'FUT', '', f[0], f[1], f[2], f[3], f[4], f[5], d, cvd.F, f[6], f[7], f[8], '', ''].join(',')); }
    for (const x of L[4] || []) { const key = x[0] + x[1], d = x[6] - x[7]; cvd[key] = (cvd[key] || 0) + d; out.push([date, hm, index, L[1], L[2], x[1] === 'C' ? 'CE' : 'PE', x[0], x[2], x[3], x[4], x[5], x[6], x[7], d, cvd[key], x[8], x[9], x[10], x[11], x[12]].join(',')); } }
  return out.join('\n') + '\n'; }
routes['/flow'] = async u => { const q = u.searchParams, index = (q.get('index') || 'NIFTY').toUpperCase(), date = q.get('date') || istDate(), from = +q.get('from') || 0; if (!INDEX[index]) return { ok: false, error: 'index NIFTY ya SENSEX' }; if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return { ok: false, error: 'date YYYY-MM-DD' };
  const L = flLines(index, date).filter(x => x[0] > from); return { ok: true, v: 1, index, date, cols: FLCOLS, futCols: 'open,high,low,close,buy_vol,sell_vol,ofi,book_imb,oi', on: FL.on, minutes: L }; };
routes['/flowcsv'] = async () => ({ ok: false, error: 'flowcsv' }); // handled in the server below (plain CSV file)
routes['/flowdays'] = async () => ({ ok: true, on: FL.on, keep: FL.keep, days: flDays() });
routes['/flowstatus'] = async () => ({ ok: true, on: FL.on, keep: FL.keep, n: FL.n, last: FL.last, fut: [...FL.fut.values()].map(m => m.u), strikes: R5.map.size, err: FL.err });
const flHealth = routes['/health']; routes['/health'] = async u => ({ ...(await flHealth(u)), flow: { on: FL.on, n: FL.n, last: FL.last, fut: FL.fut.size, err: FL.err } }); // 12.0

/* 11.8: public status page at the root URL (no secrets, only counts) */
function statusJson() {
  const fUp = feed.up && Date.now() - feed.at < 30000, dUp = [...books.values()].filter(b => Date.now() - b.bidAt < 15000).length;
  let rows = 0; for (const ix of ['NIFTY', 'SENSEX']) { const L = RAD.chain[ix] || []; if (L.length) rows += L[L.length - 1].rows.length; }
  let files = 0; try { files = require('fs').readdirSync(DATA_DIR).filter(f => f.includes(istDate())).length; } catch (e) {}
  return { ok: true, name: E.BACKEND_NAME || 'BlastX Backend', version: VERSION, online: true, upMin: Math.round(process.uptime() / 60),
    dhan: { configured: dhanOn(), token: !!dh.token, err: dh.token ? '' : String(dh.err || '').replace(/[0-9]{6,}/g, '#').slice(0, 200), feed: FEED_ON ? (fUp ? 'CONNECTED' : 'DISCONNECTED') : 'OFF', depth: DEPTH_ON ? (dUp ? 'CONNECTED' : (books.size ? 'CONNECTING' : 'IDLE')) : 'OFF', depthBooks: dUp },
    ticks: ST18.ticks, packets: ST18.packets, memMb: ST18.rssMb || 0, guardCatches: ST18.crashes || 0, lastGuard: ST18.lastCrash || '', tapeEvents: TP.ring.length, tapeClients: TP.clients.size, subscriptions: feed.subs.size + (typeof eqSubs !== 'undefined' ? eqSubs.size : 0), chainRows: rows, filesToday: files, bot: { mode: BOT.mode, on: BOT.on }, rec5: { on: R5.on, strikes: R5.w, NIFTY: r5Count('NIFTY'), SENSEX: r5Count('SENSEX'), lastAt: Math.max(R5.last.NIFTY || 0, R5.last.SENSEX || 0) ? istStamp(Math.max(R5.last.NIFTY || 0, R5.last.SENSEX || 0)).slice(11) + ':' + new Date(Math.max(R5.last.NIFTY || 0, R5.last.SENSEX || 0)).toISOString().slice(17, 19) : '', err: R5.err ? String(R5.err).slice(0, 120) : '' } };
}
function statusPage() {
  const j = statusJson(), c = v => v === 'CONNECTED' ? '#4ade80' : v === 'OFF' || v === 'IDLE' ? '#94a3b8' : '#f87171', h = v => String(v).replace(/[<>&"]/g, '');
  return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${h(j.name)} ${h(VERSION)}</title><meta http-equiv="refresh" content="15">
<style>body{margin:0;background:#0b1020;color:#e8edf7;font:16px system-ui,sans-serif}.c{max-width:640px;margin:24px auto;background:#131b2e;border-radius:18px;padding:22px 24px}h1{font-size:34px;margin:0 0 10px}.on{color:#4ade80;font-size:20px}.dot{display:inline-block;width:12px;height:12px;border-radius:50%;background:#4ade80;margin-right:8px}code{background:#1e293b;padding:3px 8px;border-radius:6px}.m{color:#94a3b8;line-height:1.7}a{color:#7cc4ff}input{background:#0b1020;border:1px solid #334155;color:#fff;border-radius:8px;padding:6px;width:160px}</style></head><body><div class="c">
<h1>${h(j.name)}</h1><div class="on"><span class="dot"></span>ONLINE</div><p>BlastX data, live feed aur bot backend (NIFTY, SENSEX).</p>
<p>Version: <code>${h(VERSION)}</code></p><p>Dhan login: <b style="color:${j.dhan.token ? '#4ade80' : '#f87171'}">${j.dhan.token ? 'OK' : j.dhan.configured ? 'TOKEN NAHI (har minute khud dobara koshish)' : 'SET NAHI'}</b>${!j.dhan.token && j.dhan.err ? '<br><small style="color:#fca5a5">' + h(j.dhan.err).slice(0, 160) + '</small>' : ''}</p>
<p>Dhan feed: <b style="color:${c(j.dhan.feed)}">${j.dhan.feed}</b></p><p>Depth feed (200): <b style="color:${c(j.dhan.depth)}">${j.dhan.depth}</b></p>
<p class="m">Ticks: ${j.ticks} · Packets: ${j.packets} · Subscriptions: ${j.subscriptions} · Chain rows: ${j.chainRows} · Order flow events: ${j.tapeEvents}<br>Aaj ki data files: ${j.filesToday} · Bot: ${j.bot.mode}${j.bot.on ? ' ON' : ' off'} · Chalu: ${j.upMin} min · Memory: ${j.memMb} MB${j.guardCatches ? ' · Galti pakdi: ' + j.guardCatches : ''}</p>
<p>5 sec record: <b style="color:${j.rec5.on ? (j.rec5.lastAt ? '#4ade80' : '#facc15') : '#94a3b8'}">${j.rec5.on ? 'ON' : 'OFF'}</b> <span class="m">· ATM ±${j.rec5.strikes} · NIFTY ${j.rec5.NIFTY} · SENSEX ${j.rec5.SENSEX} snapshot aaj${j.rec5.lastAt ? ' · aakhri ' + h(j.rec5.lastAt) : ' · bazaar ke waqt chalega'}${j.rec5.err ? ' · ' + h(j.rec5.err) : ''}</span></p>
<p>Order flow record (1 min): <b style="color:${FL.on ? ((FL.last.NIFTY || FL.last.SENSEX) ? '#4ade80' : '#facc15') : '#94a3b8'}">${FL.on ? 'ON' : 'OFF'}</b> <span class="m">· NIFTY ${FL.n.NIFTY || 0} · SENSEX ${FL.n.SENSEX || 0} minute aaj · futures ${FL.fut.size}${(FL.last.NIFTY || FL.last.SENSEX) ? ' · aakhri ' + h(new Date(Math.max(FL.last.NIFTY || 0, FL.last.SENSEX || 0) + 19800000).toISOString().slice(11, 16)) : ' · bazaar ke waqt chalega'}${FL.err ? ' · ' + h(FL.err) : ''}</span></p>
<p><a href="/health">Health</a> · <a href="/status">API Health JSON</a> · <a class="k" href="/state?index=NIFTY">State</a> · <a class="k" href="/report">Analytics</a> · <a class="k" href="/state?index=SENSEX">Option Chain (SENSEX)</a> · <a class="k" href="/dayfiles">Aaj ki files</a> · <a class="k" href="/rec5days">5 sec record ke din</a> · <a class="k" href="/flowdays">Order flow ke din</a> · <a class="k" href="/flowcsv?index=NIFTY">NIFTY flow CSV</a> · <a class="k" href="/flowcsv?index=SENSEX">SENSEX flow CSV</a> · <a class="k" href="/rec5csv?index=NIFTY">NIFTY 5 sec CSV</a> · <a class="k" href="/rec5csv?index=SENSEX">SENSEX 5 sec CSV</a></p>
<p class="m">State, Analytics, Chain aur files ke liye App key chahiye: <input id="k" type="password" placeholder="App key"> (sirf is browser me rehti hai)</p></div>
<script>const i=document.getElementById('k');i.value=localStorage.getItem('bxk')||'';const f=()=>{localStorage.setItem('bxk',i.value);document.querySelectorAll('a.k').forEach(a=>{const u=new URL(a.getAttribute('href'),location.href);if(i.value)u.searchParams.set('key',i.value);else u.searchParams.delete('key');a.href=u.pathname+u.search})};i.oninput=f;f()</script></body></html>`;
}
const sameKey = a => { const x = Buffer.from(String(a || '')), y = Buffer.from(CFG.appKey); return x.length == y.length && crypto.timingSafeEqual(x, y); };
const server = http.createServer((req, res) => {
  const send = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); };
  res.setHeader('Access-Control-Allow-Origin', E.CORS_ORIGIN || '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, X-Trade-Key');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  if (req.method == 'OPTIONS') { res.writeHead(204); return res.end(); }
  let body = '';
  req.on('data', c => { body += c; if (body.length > 200000) req.destroy(); });
  req.on('end', async () => {
    try {
      const u = new URL(req.url, 'http://x');
      if (u.pathname == '/') { if (u.searchParams.get('json') == '1') return send(200, { ok: true, name: 'BlastX backend (NiftyDojo data API)', version: VERSION }); res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' }); return res.end(statusPage()); }
      if (u.pathname == '/status') return send(200, statusJson());
      const h = Object.hasOwn(routes, u.pathname) ? routes[u.pathname] : null;
      if (!h && !u.pathname.startsWith('/bot/')) return send(404, { ok: false, error: 'This backend (' + VERSION + ') has no ' + u.pathname + ' route. Update the backend.' });
      if (u.pathname != '/health' && u.pathname != '/status') {
        if (!CFG.appKey) return send(403, { ok: false, error: 'Set APP_KEY on the server first' });
        if (!sameKey(u.searchParams.get('key'))) return send(401, { ok: false, error: 'Wrong App key' });
      }
      if (u.pathname == '/stream') return stream(u, req, res);
      if (u.pathname == '/tape') return tapeStream(u, req, res);
      if (u.pathname == '/tapehist') { const ix = (u.searchParams.get('index') || '').toUpperCase(), L = TP.ring.filter(e => !ix || e.u === ix); res.writeHead(200, { 'Content-Type': 'application/x-ndjson', 'Cache-Control': 'no-store' }); return res.end(L.map(e => JSON.stringify(e)).join('\n')); }
      if (u.pathname == '/radar/live') return liveStream(u, req, res);
      if (u.pathname.startsWith('/bot/')) { let b = null; if (body) try { b = JSON.parse(body); } catch (e) {} return send(200, await botRoute(u, b, req)); }
      let parsed = null; if (body) try { parsed = JSON.parse(body); } catch (e) {}
      if (u.pathname == '/flowcsv') { const q = u.searchParams, index = (q.get('index') || 'NIFTY').toUpperCase(), date = q.get('date') || istDate(); if (!INDEX[index] || !/^\d{4}-\d{2}-\d{2}$/.test(date)) return send(200, { ok: false, error: 'index NIFTY/SENSEX, date YYYY-MM-DD' }); if (!require('fs').existsSync(flPath(index, date))) return send(200, { ok: false, error: 'is din ka order flow record server par nahi hai' }); res.writeHead(200, { 'Content-Type': 'text/csv; charset=utf-8', 'Content-Disposition': 'attachment; filename="BlastX-flow-' + index + '-' + date + '.csv"', 'Cache-Control': 'no-store' }); return res.end(flCsv(index, date)); }
      if (u.pathname == '/rec5csv') { const q = u.searchParams, index = (q.get('index') || 'NIFTY').toUpperCase(), date = q.get('date') || istDate(); if (!INDEX[index] || !/^\d{4}-\d{2}-\d{2}$/.test(date)) return send(200, { ok: false, error: 'index NIFTY/SENSEX, date YYYY-MM-DD' }); if (!require('fs').existsSync(r5Path(index, date))) return send(200, { ok: false, error: 'is din ka 5 sec record server par nahi hai' }); const out = Buffer.from(r5Csv(index, date, q)), hd = { 'Content-Type': 'text/csv; charset=utf-8', 'Content-Disposition': 'attachment; filename="BlastX-5s-' + index + '-' + date + '.csv"', 'Cache-Control': 'no-store' }; if (/gzip/.test(req.headers['accept-encoding'] || '')) { res.writeHead(200, { ...hd, 'Content-Encoding': 'gzip' }); return res.end(require('zlib').gzipSync(out, { level: 6 })); } res.writeHead(200, hd); return res.end(out); } // 11.9.4
      if (u.pathname == '/rec5') { const out = Buffer.from(JSON.stringify(await h(u, parsed))); if (/gzip/.test(req.headers['accept-encoding'] || '')) { res.writeHead(200, { 'Content-Type': 'application/json', 'Content-Encoding': 'gzip', 'Cache-Control': 'no-store' }); return res.end(require('zlib').gzipSync(out, { level: 6 })); } res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); return res.end(out); } // 11.9.4
      if (u.pathname == '/realrange') { const out = Buffer.from(JSON.stringify(await h(u, parsed))); if (/gzip/.test(req.headers['accept-encoding'] || '')) { res.writeHead(200, { 'Content-Type': 'application/json', 'Content-Encoding': 'gzip', 'Cache-Control': 'no-store' }); return res.end(require('zlib').gzipSync(out, { level: 6 })); } res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); return res.end(out); } // 11.8.1
      send(200, await h(u, parsed));
    } catch (e) { send(200, { ok: false, error: e.message }); }
  });
});
server.listen(CFG.port, E.HOST || '0.0.0.0', () => {
  log('BlastX backend ' + VERSION + ' on port ' + CFG.port, '| Dhan', dhanOn() ? 'set' : 'not set', '| Angel One', angelOn() ? 'set' : 'not set');
  if (dhanOn()) dhanLogin().then(dhanMaster).then(prewarm).catch(e => log(e.message));
});
/* 11.8: RUN_BOT=1 starts the headless bot engine inside this same service (for Render, which runs one process) */
if (E.RUN_BOT === '1') { const { spawn } = require('child_process'); const start = () => { const c = spawn(process.execPath, [require('path').join(__dirname, 'bot.js')], { stdio: 'inherit', env: process.env }); c.on('exit', () => setTimeout(start, 15000)); }; setTimeout(start, 20000); }
/* 11.9.1: one bad packet or a bug in a timer must never take the whole backend down (a crash = Render 502 + today's files wiped). Log it, keep running. */
process.on('uncaughtException', e => { ST18.crashes = (ST18.crashes || 0) + 1; ST18.lastCrash = istStamp(Date.now()) + ' ' + String(e && e.message || e).slice(0, 160); log('[guard] uncaught:', e && e.stack || e); });
process.on('unhandledRejection', e => { log('[guard] unhandled:', e && e.message || e); });
setInterval(() => { const m = process.memoryUsage(); ST18.rssMb = Math.round(m.rss / 1048576); ST18.heapMb = Math.round(m.heapUsed / 1048576); if (ST18.rssMb > 430) { TP.ring.splice(0, Math.floor(TP.ring.length / 2)); for (const t of ticks.values()) if (t.tape && t.tape.length > 100) t.tape.length = 100; log('[guard] memory high', ST18.rssMb, 'MB: trimmed buffers'); } }, 30000).unref();
