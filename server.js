// DroneTogs production server for Render/Node.
// Includes caching, NOAA cache-file ingestion, nearest-station ranking, station metadata city/state, and diagnostics.

import express from 'express';
import path from 'path';
import { fileURLToPath } from 'url';
import zlib from 'zlib';
import { promisify } from 'util';

const gunzip = promisify(zlib.gunzip);
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const app = express();
const PORT = process.env.PORT || 3000;

const APP_VERSION = '2.1.0-production-citystate-optimized';
const METAR_CACHE_URL = 'https://aviationweather.gov/data/cache/metars.cache.csv.gz';
const TAF_CACHE_URL = 'https://aviationweather.gov/data/cache/tafs.cache.xml.gz';
const STATIONS_CACHE_URL = 'https://aviationweather.gov/data/cache/stations.cache.xml.gz';

const TTL = {
  metarText: 60_000,
  metarParsed: 60_000,
  tafText: 10 * 60_000,
  tafParsed: 10 * 60_000,
  stationText: 24 * 60 * 60_000,
  stationParsed: 24 * 60 * 60_000,
  stale: 30 * 60_000,
  nearbyResponse: 30_000
};

const textCache = new Map();
const parsedCache = new Map();
const responseCache = new Map();
const inFlight = new Map();

function nowIso() { return new Date().toISOString(); }
function toRad(d) { return d * Math.PI / 180; }
function num(v) {
  if (v === undefined || v === null || v === '') return null;
  const n = Number.parseFloat(String(v).trim());
  return Number.isFinite(n) ? n : null;
}
function haversineMi(lat1, lon1, lat2, lon2) {
  const R = 3958.8;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a = Math.sin(dLat / 2) ** 2 + Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(a));
}
function normalizeIcao(id = '') { return String(id).trim().toUpperCase(); }
function csvParse(text) {
  const rows = [];
  let row = [], cell = '', q = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (q) {
      if (c === '"' && text[i + 1] === '"') { cell += '"'; i++; }
      else if (c === '"') q = false;
      else cell += c;
    } else {
      if (c === '"') q = true;
      else if (c === ',') { row.push(cell); cell = ''; }
      else if (c === '\n') { row.push(cell); rows.push(row); row = []; cell = ''; }
      else if (c !== '\r') cell += c;
    }
  }
  if (cell || row.length) { row.push(cell); rows.push(row); }
  return rows.filter(r => r.some(v => String(v).trim() !== ''));
}
function xmlDecode(s = '') {
  return String(s).replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, '&');
}
function tag(block, name) {
  const re = new RegExp(`<${name}[^>]*>([\\s\\S]*?)<\\/${name}>`, 'i');
  const m = block.match(re);
  return m ? xmlDecode(m[1].trim()) : '';
}
async function fetchWithTimeout(url, timeoutMs = 25_000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const r = await fetch(url, {
      signal: controller.signal,
      headers: { Accept: '*/*', 'User-Agent': 'DroneTogs production weather app contact: www.dronetogs.com' }
    });
    if (!r.ok) throw new Error(`NOAA HTTP ${r.status}`);
    const buf = Buffer.from(await r.arrayBuffer());
    return (buf[0] === 0x1f && buf[1] === 0x8b) ? (await gunzip(buf)).toString('utf8') : buf.toString('utf8');
  } finally { clearTimeout(timer); }
}
async function getTextCached(key, url, ttlMs) {
  const hit = textCache.get(key);
  if (hit && hit.expires > Date.now()) return { text: hit.text, cache: 'fresh', fetchedAt: hit.fetchedAt };
  if (inFlight.has(key)) return inFlight.get(key);
  const promise = (async () => {
    try {
      const text = await fetchWithTimeout(url);
      const fetchedAt = nowIso();
      textCache.set(key, { text, fetchedAt, expires: Date.now() + ttlMs, staleUntil: Date.now() + TTL.stale });
      return { text, cache: 'miss', fetchedAt };
    } catch (err) {
      const stale = textCache.get(key);
      if (stale && stale.staleUntil > Date.now()) return { text: stale.text, cache: 'stale-if-error', fetchedAt: stale.fetchedAt, warning: err.message };
      throw err;
    } finally { inFlight.delete(key); }
  })();
  inFlight.set(key, promise);
  return promise;
}
async function getParsedCached(key, ttlMs, parseFn, textKey, textUrl, textTtl) {
  const hit = parsedCache.get(key);
  if (hit && hit.expires > Date.now()) return { items: hit.items, cache: hit.cache || 'fresh', fetchedAt: hit.fetchedAt, parsedAt: hit.parsedAt };
  const data = await getTextCached(textKey, textUrl, textTtl);
  const items = parseFn(data.text);
  const parsedAt = nowIso();
  parsedCache.set(key, { items, cache: data.cache, fetchedAt: data.fetchedAt, parsedAt, expires: Date.now() + ttlMs });
  return { items, cache: data.cache, fetchedAt: data.fetchedAt, parsedAt };
}
function parseMetars(text) {
  const rows = csvParse(text);
  if (rows.length < 2) return [];
  const headers = rows[0].map(h => String(h).trim());
  const idx = Object.fromEntries(headers.map((h, i) => [h, i]));
  const val = (r, ...names) => {
    for (const n of names) if (idx[n] !== undefined) return r[idx[n]] || '';
    return '';
  };
  const latestByStation = new Map();
  for (const r of rows.slice(1)) {
    const icaoId = normalizeIcao(val(r, 'station_id', 'icaoId'));
    const rawOb = val(r, 'raw_text', 'rawOb');
    const lat = num(val(r, 'latitude', 'lat'));
    const lon = num(val(r, 'longitude', 'lon'));
    if (!icaoId || !rawOb || !Number.isFinite(lat) || !Number.isFinite(lon)) continue;
    const cover = val(r, 'sky_cover');
    const base = num(val(r, 'cloud_base_ft_agl'));
    const clouds = cover ? [{ cover, base }] : [];
    const item = {
      icaoId, rawOb, reportTime: val(r, 'observation_time', 'reportTime'), lat, lon,
      temp: num(val(r, 'temp_c', 'temp')), dewp: num(val(r, 'dewpoint_c', 'dewp')),
      wdir: val(r, 'wind_dir_degrees', 'wdir'), wspd: num(val(r, 'wind_speed_kt', 'wspd')), wgst: num(val(r, 'wind_gust_kt', 'wgst')),
      visib: val(r, 'visibility_statute_mi', 'visib'), altim: val(r, 'altim_in_hg', 'altim'), clouds,
      fltCat: val(r, 'flight_category', 'fltCat'), name: ''
    };
    const prev = latestByStation.get(icaoId);
    if (!prev || String(item.reportTime) > String(prev.reportTime)) latestByStation.set(icaoId, item);
  }
  return [...latestByStation.values()];
}
function parseTafs(text) {
  const blocks = [...text.matchAll(/<TAF>([\s\S]*?)<\/TAF>/gi)].map(m => m[1]);
  const latestByStation = new Map();
  for (const b of blocks) {
    const icaoId = normalizeIcao(tag(b, 'station_id'));
    const rawTAF = tag(b, 'raw_text');
    const lat = num(tag(b, 'latitude'));
    const lon = num(tag(b, 'longitude'));
    if (!icaoId || !rawTAF || !Number.isFinite(lat) || !Number.isFinite(lon)) continue;
    const item = { icaoId, rawTAF, reportTime: tag(b, 'issue_time'), validTimeFrom: tag(b, 'valid_time_from'), validTimeTo: tag(b, 'valid_time_to'), lat, lon, name: '' };
    const prev = latestByStation.get(icaoId);
    if (!prev || String(item.reportTime) > String(prev.reportTime)) latestByStation.set(icaoId, item);
  }
  return [...latestByStation.values()];
}
function firstNonEmpty(...vals) {
  for (const v of vals) { const s = String(v || '').trim(); if (s) return s; }
  return '';
}
function cleanStationName(s = '') { return String(s).replace(/\s+/g, ' ').replace(/\s*,\s*/g, ', ').trim(); }
function normalizeCityState(city = '', state = '', country = '') {
  const c = cleanStationName(city);
  const st = String(state || '').trim().toUpperCase();
  const co = String(country || '').trim().toUpperCase();
  if (c && st && (co === 'US' || !co)) return `${c}, ${st}`;
  if (c && co && co !== 'US') return `${c}, ${co}`;
  if (c) return c;
  if (st) return st;
  return '';
}
function parseStations(text) {
  const blocks = [...text.matchAll(/<Station>([\s\S]*?)<\/Station>/gi)].map(m => m[1]);
  const byId = new Map();
  for (const b of blocks) {
    const stationId = normalizeIcao(firstNonEmpty(tag(b, 'station_id'), tag(b, 'icao_id'), tag(b, 'icao')));
    const faaId = normalizeIcao(tag(b, 'faa_id'));
    const city = cleanStationName(firstNonEmpty(tag(b, 'city'), tag(b, 'site')));
    const stationName = cleanStationName(firstNonEmpty(tag(b, 'site'), tag(b, 'site_name'), tag(b, 'name')));
    const state = String(tag(b, 'state') || '').trim().toUpperCase();
    const country = String(tag(b, 'country') || '').trim().toUpperCase();
    const lat = num(tag(b, 'latitude'));
    const lon = num(tag(b, 'longitude'));
    if (!stationId && !faaId) continue;
    const meta = { stationId: stationId || faaId, faaId, stationName, cityState: normalizeCityState(city, state, country), state, country, lat, lon };
    for (const id of [stationId, faaId].filter(Boolean)) byId.set(id, meta);
  }
  return byId;
}
function attachStationMeta(items, stations) {
  return items.map(item => {
    const meta = stations.get(item.icaoId) || stations.get(String(item.icaoId || '').replace(/^K/, ''));
    if (!meta) return item;
    return { ...item, stationName: meta.stationName || item.stationName || item.name || '', cityState: meta.cityState || item.cityState || item.name || '', state: meta.state || item.state || '', country: meta.country || item.country || '', faaId: meta.faaId || item.faaId || '' };
  });
}
async function getMetars() { return getParsedCached('metars:parsed', TTL.metarParsed, parseMetars, 'metars:text', METAR_CACHE_URL, TTL.metarText); }
async function getTafs() { return getParsedCached('tafs:parsed', TTL.tafParsed, parseTafs, 'tafs:text', TAF_CACHE_URL, TTL.tafText); }
async function getStations() { return getParsedCached('stations:parsed', TTL.stationParsed, parseStations, 'stations:text', STATIONS_CACHE_URL, TTL.stationText); }
function getFlightCategoryScore(cat = '') {
  switch (String(cat).toUpperCase()) { case 'LIFR': return 0; case 'IFR': return 1; case 'MVFR': return 2; case 'VFR': return 3; default: return 4; }
}
function rankedNearest(items, lat, lon, limit, options = {}) {
  const maxMiles = options.maxMiles ?? 900;
  const preferIcaos = options.preferIcaos || new Set();
  const type = options.type || 'metar';
  return items.map(item => {
      const dist = haversineMi(lat, lon, item.lat, item.lon);
      const crossProductBonus = preferIcaos.has(item.icaoId) ? -8 : 0;
      const categoryTie = type === 'metar' ? getFlightCategoryScore(item.fltCat) * 0.01 : 0;
      return { ...item, _dist: dist, _rank: dist + crossProductBonus + categoryTie };
    })
    .filter(item => item._dist <= maxMiles)
    .sort((a, b) => a._rank - b._rank || a._dist - b._dist || a.icaoId.localeCompare(b.icaoId))
    .slice(0, limit);
}
function roundCoord(n) { return Math.round(n * 1000) / 1000; }
function responseCacheKey(lat, lon, metars, tafs) { return `nearby:${roundCoord(lat)},${roundCoord(lon)}:${metars}:${tafs}`; }

app.disable('x-powered-by');
app.use((req, res, next) => { res.setHeader('X-Content-Type-Options', 'nosniff'); next(); });

app.get('/health', (_req, res) => { res.setHeader('Cache-Control', 'no-store'); res.json({ ok: true, version: APP_VERSION, time: nowIso() }); });

app.get('/api/test-weather', async (_req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  try {
    const [m, t, st] = await Promise.all([getMetars(), getTafs(), getStations()]);
    res.json({ ok: true, version: APP_VERSION, counts: { metars: m.items.length, tafs: t.items.length, stations: st.items.size || 0 }, cache: { metars: m.cache, tafs: t.cache, stations: st.cache }, fetchedAt: { metars: m.fetchedAt, tafs: t.fetchedAt, stations: st.fetchedAt }, parsedAt: { metars: m.parsedAt, tafs: t.parsedAt, stations: st.parsedAt } });
  } catch (err) { res.status(502).json({ ok: false, error: err.message || 'Weather test failed' }); }
});

app.get('/api/nearby', async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  const lat = Number.parseFloat(req.query.lat);
  const lon = Number.parseFloat(req.query.lon);
  const metarLimit = Math.min(Math.max(Number.parseInt(req.query.metars || '5', 10) || 5, 1), 10);
  const tafLimit = Math.min(Math.max(Number.parseInt(req.query.tafs || '5', 10) || 5, 1), 10);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return res.status(400).json({ error: 'Missing or invalid lat/lon' });
  if (lat < -90 || lat > 90 || lon < -180 || lon > 180) return res.status(400).json({ error: 'lat/lon out of range' });
  const key = responseCacheKey(lat, lon, metarLimit, tafLimit);
  const cached = responseCache.get(key);
  if (cached && cached.expires > Date.now()) {
    res.setHeader('Cache-Control', 'public, max-age=30, stale-while-revalidate=60');
    res.setHeader('X-DroneTogs-Cache', 'nearby-hit');
    return res.json(cached.body);
  }
  try {
    const [mData, tData, sData] = await Promise.all([getMetars(), getTafs(), getStations()]);
    const metarIcaos = new Set(mData.items.map(m => m.icaoId));
    const tafIcaos = new Set(tData.items.map(t => t.icaoId));
    const metars = attachStationMeta(rankedNearest(mData.items, lat, lon, metarLimit, { maxMiles: 750, preferIcaos: tafIcaos, type: 'metar' }), sData.items);
    const tafs = attachStationMeta(rankedNearest(tData.items, lat, lon, tafLimit, { maxMiles: 1000, preferIcaos: metarIcaos, type: 'taf' }), sData.items);
    const body = { ok: true, version: APP_VERSION, query: { lat, lon, metars: metarLimit, tafs: tafLimit }, generatedAt: nowIso(), cache: { metars: mData.cache, tafs: tData.cache, stations: sData.cache }, sourceUpdatedAt: { metars: mData.fetchedAt, tafs: tData.fetchedAt, stations: sData.fetchedAt }, metars, tafs };
    responseCache.set(key, { body, expires: Date.now() + TTL.nearbyResponse });
    res.setHeader('Cache-Control', 'public, max-age=30, stale-while-revalidate=60');
    res.setHeader('X-DroneTogs-Cache', 'nearby-miss');
    return res.json(body);
  } catch (err) { return res.status(502).json({ error: err?.message || 'Unable to fetch NOAA cache files' }); }
});

app.get('/api/weather', async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  const raw = req.query.url;
  if (!raw) return res.status(400).send('Missing url parameter');
  let target;
  try {
    target = new URL(Array.isArray(raw) ? raw[0] : raw);
    if (target.protocol !== 'https:') throw new Error('Only HTTPS is allowed');
    if (target.hostname !== 'aviationweather.gov') throw new Error('Only aviationweather.gov allowed');
    if (!target.pathname.startsWith('/api/data/')) throw new Error('Only /api/data endpoints are allowed');
  } catch (err) { return res.status(400).send(err.message || 'Invalid url parameter'); }
  try {
    const text = await fetchWithTimeout(target.toString(), 12_000);
    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Cache-Control', target.pathname.includes('/taf') ? 'public, max-age=900' : 'public, max-age=180');
    return res.status(200).send(text);
  } catch (err) { return res.status(502).send(err?.message || 'Weather proxy failed'); }
});

app.use(express.static(__dirname, { extensions: ['html'], maxAge: '1h', setHeaders(res, filePath) { if (filePath.endsWith('index.html')) res.setHeader('Cache-Control', 'public, max-age=60'); } }));
app.get('*', (_req, res) => res.sendFile(path.join(__dirname, 'index.html')));

app.listen(PORT, () => {
  console.log(`DroneTogs ${APP_VERSION} running on port ${PORT}`);
  console.log('Health: /health');
  console.log('Weather test: /api/test-weather');
  console.log('Nearby test: /api/nearby?lat=40.6413&lon=-73.7781');
});
