// BlastX headless engine for the AWS bot. Runs the same BlastX app (app.html) on the server, 24x7, with no screen.
// When the app's Auto pilot takes a blast, it asks the backend on this same machine (localhost) to place the order.
// The backend decides (risk checks, dry run or live). Secrets come from the .env file, never from here.
const { JSDOM } = require('jsdom'), fs = require('fs'), path = require('path'), E = process.env;
const PORT = +E.PORT || 3000, BASE = 'http://127.0.0.1:' + PORT, KEY = E.APP_KEY || '', SECRET = E.BOT_SECRET || '';
const ist = () => new Date(Date.now() + 19800000).toISOString().slice(11, 16);
const log = (...a) => console.log(new Date(Date.now() + 19800000).toISOString().slice(0, 19).replace('T', ' '), ...a);
if (!KEY || !SECRET) { log('APP_KEY aur BOT_SECRET .env me chahiye'); process.exit(1); }
const html = fs.readFileSync(path.join(__dirname, 'app.html'), 'utf8');
const cfg = { src: 'live', url: BASE, key: KEY, idx: (E.BOT_INDEX || 'NIFTY').split(',')[0].trim().toUpperCase(), auto: '1', sound: false, pop: '0', rev: E.BOT_REVERSE === '1' ? '1' : '0', revSLTG: E.BOT_REV_SLTG === '0' ? '0' : '1', dayLim: E.BOT_NO_LIMIT === '1' ? '0' : '1', x12: E.BOT_X12 === '0' ? '0' : '1' };
const post = (p, b) => fetch(BASE + p + '?key=' + encodeURIComponent(KEY), { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(Object.assign({ secret: SECRET }, b)) }).then(r => r.json()).catch(e => ({ ok: false, error: e.message }));
const dom = new JSDOM(html, { runScripts: 'dangerously', pretendToBeVisual: true, url: 'https://blastx-bot.local/', beforeParse(w) {
  w.localStorage.setItem('bx_cfg', JSON.stringify(cfg));
  w.fetch = (u, o) => fetch(u, o); w.AbortSignal = AbortSignal;
  const noop = () => {}, ctx = new Proxy({}, { get: (t, k) => k === 'measureText' ? () => ({ width: 0 }) : k === 'createLinearGradient' || k === 'createRadialGradient' ? () => ({ addColorStop: noop }) : k === 'getImageData' ? () => ({ data: [] }) : k === 'canvas' ? null : noop, set: () => true });
  w.HTMLCanvasElement.prototype.getContext = () => ctx; w.HTMLCanvasElement.prototype.toDataURL = () => '';
  w.speechSynthesis = { speaking: false, getVoices: () => [], speak: noop, cancel: noop }; w.SpeechSynthesisUtterance = function () {};
  w.AudioContext = function () { return { resume: noop, state: 'running', currentTime: 0, destination: {}, createOscillator: () => ({ frequency: { value: 0, setValueAtTime: noop }, type: '', connect: noop, start: noop, stop: noop }), createGain: () => ({ gain: { value: 0, setValueAtTime: noop, exponentialRampToValueAtTime: noop }, connect: noop }) } };
  w.navigator.vibrate = () => true; w.Notification = function () {}; w.Notification.permission = 'denied'; w.Notification.requestPermission = () => Promise.resolve('denied');
  w.HTMLElement.prototype.scrollIntoView = noop; w.HTMLCanvasElement.prototype.setPointerCapture = noop;
  w.BX_BOT = s => { log('BLAST ->', s.index, s.k, s.ty, '@', s.entry, s.grade || '', s.type || ''); post('/bot/order', s).then(r => log('backend:', JSON.stringify(r).slice(0, 300))); };
  w.BX_BOTU = s => { post('/bot/sl', s).then(r => { if (r && r.sl) log('SL ->', s.index, s.k, s.ty, r.sl) }); };
  w.BX_BOTX = s => { log('EXIT ->', s.index, s.k, s.ty, s.frac < 1 ? 'aadha' : 'pura', s.why); post('/bot/exit', s).then(r => log('backend:', JSON.stringify(r).slice(0, 200))); };
  w.addEventListener('error', e => log('app error:', e.message));
} });
log('BlastX headless engine chalu. Backend', BASE, '| index', cfg.idx, '| reverse', cfg.rev === '1' ? 'ON' : 'off', '| din ki limit', cfg.dayLim === '1' ? 'ON' : 'off', '| A box + A+ ulta 1:2', cfg.x12 === '1' ? 'ON' : 'off');
setInterval(() => { post('/bot/ping', {}).catch(() => {}); }, 15000);
let started = Date.now();
setInterval(() => { if (ist() === '08:55' && Date.now() - started > 15 * 60000) { log('Roz subah naya din: engine restart'); process.exit(0); } }, 30000);
process.on('unhandledRejection', e => log('unhandled:', e && e.message));
