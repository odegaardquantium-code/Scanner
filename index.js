require('dotenv').config();
const { Telegraf } = require('telegraf');
const Database = require('better-sqlite3');

// --------- ENV (defaults already set for SpyTON) ----------
const BOT_TOKEN = process.env.BOT_TOKEN;

const SCANNER_CHANNEL_ID = Number(process.env.SCANNER_CHANNEL_ID || "-1002469576278");
const TRENDING_CHANNEL_ID = Number(process.env.TRENDING_CHANNEL_ID || "-1002379265999");

const SCANNER_CHANNEL_URL = process.env.SCANNER_CHANNEL_URL || "https://t.me/SpytonScanner";
const BOOKING_URL = process.env.BOOKING_URL || "https://t.me/SpyTONTrndBot";
const TRENDING_URL = process.env.TRENDING_URL || null;

const POST_TO_TRENDING = (process.env.POST_TO_TRENDING ?? "1") !== "0";
const MIN_LIQ_USD = Number(process.env.MIN_LIQ_USD || 1000);
const POLL_SEC = Math.max(2, Number(process.env.POLL_SEC || 6));
const HOT_EVERY_MIN = Math.max(5, Number(process.env.HOT_EVERY_MIN || 60));

const DISABLE_NEW_ACTIVITY = (process.env.DISABLE_NEW_ACTIVITY ?? "0") === "1";
const DISABLE_HOT_NOW = (process.env.DISABLE_HOT_NOW ?? "0") === "1";

const STONFI_BASE = process.env.STONFI_BASE || "https://api.ston.fi";
const DB_PATH = process.env.DB_PATH || "scanner.db";

if (!BOT_TOKEN) {
  console.error("Missing BOT_TOKEN");
  process.exit(1);
}

const bot = new Telegraf(BOT_TOKEN);

// --------- DB ----------
const db = new Database(DB_PATH);
db.pragma('journal_mode = WAL');
db.exec(`
  CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
  CREATE TABLE IF NOT EXISTS tokens_seen (
    token_address TEXT PRIMARY KEY,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    symbol TEXT,
    best_pair_url TEXT,
    dex_id TEXT
  );
  CREATE TABLE IF NOT EXISTS swaps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    dex TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    token_address TEXT NOT NULL,
    usd_est REAL
  );
  CREATE UNIQUE INDEX IF NOT EXISTS swaps_uniq ON swaps(dex, tx_hash, token_address);
  CREATE TABLE IF NOT EXISTS posted (key TEXT PRIMARY KEY, ts INTEGER NOT NULL);
`);

const kvGet = db.prepare('SELECT value FROM kv WHERE key=?');
const kvSet = db.prepare('INSERT INTO kv(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value');
const postedGet = db.prepare('SELECT ts FROM posted WHERE key=?');
const postedSet = db.prepare('INSERT INTO posted(key, ts) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET ts=excluded.ts');

function getKv(key, fallback=null) {
  const row = kvGet.get(key);
  return row ? row.value : fallback;
}
function setKv(key, value) { kvSet.run(key, String(value)); }
function wasPostedRecently(key, withinMs) {
  const row = postedGet.get(key);
  if (!row) return false;
  return (Date.now() - Number(row.ts)) < withinMs;
}
function markPosted(key) { postedSet.run(key, Date.now()); }

function shortAddr(addr) {
  if (!addr || addr.length < 10) return addr || '';
  return addr.slice(0, 4) + '…' + addr.slice(-4);
}
function tonTxUrl(txHash) { return `https://tonviewer.com/transaction/${txHash}`; }
function fmtUsd0(x) {
  if (x == null || !Number.isFinite(Number(x))) return null;
  return Number(x).toLocaleString(undefined, { maximumFractionDigits: 0 });
}
function fmtNum(x, maxFrac=6) {
  if (x == null || !Number.isFinite(Number(x))) return null;
  return Number(x).toLocaleString(undefined, { maximumFractionDigits: maxFrac });
}

// --------- DexScreener enrichment ----------
const DS_CACHE = new Map();

async function fetchJson(url) {
  const res = await fetch(url, { headers: { "accept":"application/json" } });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return await res.json();
}

async function dsPairs(tokenAddress) {
  const key = `ton:${tokenAddress}`;
  const now = Date.now();
  const hit = DS_CACHE.get(key);
  if (hit && now - hit.ts < 20_000) return hit.val;
  const url = `https://api.dexscreener.com/token-pairs/v1/ton/${tokenAddress}`;
  const val = await fetchJson(url);
  DS_CACHE.set(key, { ts: now, val });
  return val;
}

function chooseBestPair(pairs, preferDexIds=["stonfi","dedust"]) {
  if (!Array.isArray(pairs) || !pairs.length) return null;
  const scored = pairs.map(p => {
    const liq = Number(p?.liquidity?.usd || 0) || 0;
    const dexId = String(p?.dexId || '').toLowerCase();
    const prefer = preferDexIds.includes(dexId) ? 1 : 0;
    return { p, score: prefer * 1e12 + liq };
  });
  scored.sort((a,b)=>b.score-a.score);
  return scored[0]?.p || null;
}

async function enrich(tokenAddress) {
  try {
    const pairs = await dsPairs(tokenAddress);
    const best = chooseBestPair(pairs);
    if (!best) return null;
    return {
      symbol: (best.baseToken?.symbol || best.quoteToken?.symbol || "TOKEN").toUpperCase(),
      priceUsd: best.priceUsd != null ? Number(best.priceUsd) : null,
      liquidityUsd: best.liquidity?.usd != null ? Number(best.liquidity.usd) : null,
      mcapUsd: best.marketCap != null ? Number(best.marketCap) : (best.fdv != null ? Number(best.fdv) : null),
      dexsUrl: best.url || null,
      dexId: String(best.dexId || '').toLowerCase() || null
    };
  } catch (_) { return null; }
}

// --------- STON.fi polling ----------
async function stonfiLatestBlock() {
  const url = `${STONFI_BASE}/export/dexscreener/v1/latest-block`;
  const data = await fetchJson(url);
  return Number(data.latest_block ?? data.latestBlock ?? data.block ?? data);
}

async function stonfiEvents(fromBlock, toBlock) {
  const url = `${STONFI_BASE}/export/dexscreener/v1/events?from_block=${fromBlock}&to_block=${toBlock}`;
  const data = await fetchJson(url);
  return data.events || data.data || data || [];
}

function normalizeEvent(e) {
  const txHash = e.txHash || e.tx_hash || e.transactionHash || e.hash || null;
  const type = String(e.type || e.eventType || e.kind || e.event || '').toLowerCase();
  const baseToken = e.baseToken?.address || e.token0?.address || e.token0 || null;
  const quoteToken = e.quoteToken?.address || e.token1?.address || e.token1 || null;
  const tokenOut = Number(e.tokenOut || e.token_out || e.amountOut || 0) || 0;
  return { txHash, type, baseToken, quoteToken, tokenOut };
}

function tokenCandidates(n) {
  const s = new Set();
  if (n.baseToken) s.add(n.baseToken);
  if (n.quoteToken) s.add(n.quoteToken);
  return Array.from(s);
}

function upsertTokenSeen(tokenAddress, fields) {
  const now = Date.now();
  const row = db.prepare('SELECT first_seen FROM tokens_seen WHERE token_address=?').get(tokenAddress);
  if (!row) {
    db.prepare(`INSERT INTO tokens_seen(token_address, first_seen, last_seen, symbol, best_pair_url, dex_id)
                VALUES(?, ?, ?, ?, ?, ?)`)
      .run(tokenAddress, now, now, fields.symbol || null, fields.best_pair_url || null, fields.dex_id || null);
    return { firstSeen: now, isNew: true };
  }
  db.prepare(`UPDATE tokens_seen SET last_seen=?, symbol=COALESCE(?, symbol), best_pair_url=COALESCE(?, best_pair_url), dex_id=COALESCE(?, dex_id)
              WHERE token_address=?`)
    .run(now, fields.symbol || null, fields.best_pair_url || null, fields.dex_id || null, tokenAddress);
  return { firstSeen: Number(row.first_seen), isNew: false };
}

function insertSwap(dex, txHash, tokenAddress, usd_est) {
  try {
    db.prepare(`INSERT OR IGNORE INTO swaps(ts, dex, tx_hash, token_address, usd_est) VALUES(?, ?, ?, ?, ?)`)
      .run(Date.now(), dex, txHash, tokenAddress, usd_est ?? null);
  } catch (_) {}
}

// --------- Telegram send ----------
function keyboard(dexsUrl) {
  const kb = [];
  if (BOOKING_URL) kb.push([{ text: "Promote Your Token", url: BOOKING_URL }]);
  if (TRENDING_URL) kb.push([{ text: "Trending", url: TRENDING_URL }]);
  if (dexsUrl) kb.push([{ text: "Open DexS", url: dexsUrl }]);
  return kb.length ? { inline_keyboard: kb } : undefined;
}

async function sendTo(chatId, html, dexsUrl=null) {
  try {
    await bot.telegram.sendMessage(chatId, html, {
      parse_mode: 'HTML',
      disable_web_page_preview: true,
      reply_markup: keyboard(dexsUrl)
    });
  } catch (_) {}
}
async function broadcast(html, dexsUrl=null) {
  await sendTo(SCANNER_CHANNEL_ID, html, dexsUrl);
  if (POST_TO_TRENDING && TRENDING_CHANNEL_ID) await sendTo(TRENDING_CHANNEL_ID, html, dexsUrl);
}

// --------- Message templates ----------
function newActivityMsg({ symbol, tokenAddress, dexId, priceUsd, liquidityUsd, mcapUsd, dexsUrl, txHash, ageMin }) {
  const lines = [];
  lines.push(`🛰 <b>SpyTON Scanner — New Activity!</b>`);
  lines.push(`🪙 <b>$${(symbol||"TOKEN").toUpperCase()}</b> (TON)`);
  lines.push(`📍 Source: <b>${(dexId||"DEX").toUpperCase()}</b>`);
  lines.push(``);
  if (liquidityUsd != null) lines.push(`💧 Liquidity: <b>$${fmtUsd0(liquidityUsd)}</b>`);
  if (priceUsd != null) lines.push(`💵 Price: $${fmtNum(priceUsd, 6)}`);
  if (mcapUsd != null) lines.push(`🏦 MCap: <b>$${fmtUsd0(mcapUsd)}</b>`);
  lines.push(``);
  lines.push(`🔎 CA: <code>${shortAddr(tokenAddress)}</code>`);
  if (ageMin != null) lines.push(`⏱ Age: <b>${Math.max(0, Math.floor(ageMin))}m</b>`);
  lines.push(``);
  const footer = [
    txHash ? `<a href="${tonTxUrl(txHash)}">TX</a>` : null,
    dexsUrl ? `<a href="${dexsUrl}">DexS</a>` : null,
    TRENDING_URL ? `<a href="${TRENDING_URL}">Trending</a>` : null
  ].filter(Boolean).join(" | ");
  if (footer) lines.push(footer);
  lines.push(``);
  lines.push(`————————————`);
  lines.push(`<i>Want SpyTON exposure? Book Trending</i>`);
  return lines.join("\n");
}

function hotNowMsg(rows) {
  const lines = [];
  lines.push(`🔥 <b>SpyTON Scanner — HOT NOW (1H)</b>`);
  if (!rows.length) {
    lines.push(`No data yet.`);
  } else {
    rows.forEach((r, i) => {
      lines.push(`${i+1}) <b>$${(r.symbol||"TOKEN").toUpperCase()}</b> — Vol <b>$${fmtUsd0(r.volUsd)}</b> | Tx <b>${r.txnCount}</b> | Liq <b>$${fmtUsd0(r.liqUsd)}</b>`);
    });
  }
  lines.push(``);
  lines.push(`————————————`);
  lines.push(`<i>Want SpyTON exposure? Book Trending</i>`);
  return lines.join("\n");
}

// --------- Core ----------
async function handleToken(tokenAddress, txHash, tokenOut) {
  const enr = await enrich(tokenAddress);
  if (!enr) return;

  const seen = upsertTokenSeen(tokenAddress, { symbol: enr.symbol, best_pair_url: enr.dexsUrl, dex_id: enr.dexId });

  // Best-effort USD estimate
  let usdEst = null;
  if (enr.priceUsd != null && tokenOut != null) usdEst = enr.priceUsd * Number(tokenOut);

  insertSwap("STON.fi", txHash, tokenAddress, usdEst);

  if (DISABLE_NEW_ACTIVITY) return;
  if (seen.isNew && (enr.liquidityUsd == null || enr.liquidityUsd >= MIN_LIQ_USD)) {
    const postKey = `new:${tokenAddress}`;
    if (!wasPostedRecently(postKey, 24*60*60*1000)) {
      markPosted(postKey);
      const ageMin = (Date.now() - seen.firstSeen) / 60000;
      await broadcast(newActivityMsg({
        symbol: enr.symbol,
        tokenAddress,
        dexId: enr.dexId,
        priceUsd: enr.priceUsd,
        liquidityUsd: enr.liquidityUsd,
        mcapUsd: enr.mcapUsd,
        dexsUrl: enr.dexsUrl,
        txHash,
        ageMin
      }), enr.dexsUrl);
    }
  }
}

async function pollOnce() {
  const latest = await stonfiLatestBlock();
  if (!Number.isFinite(latest)) return;

  const key = "stonfi:lastBlock";
  const last = Number(getKv(key, String(latest - 1)));
  const fromBlock = Math.max(0, last + 1);
  const toBlock = latest;
  if (toBlock < fromBlock) return;

  const events = await stonfiEvents(fromBlock, toBlock);
  for (const e of events) {
    const n = normalizeEvent(e);
    const isSwap = n.type.includes("swap") || n.type.includes("trade");
    if (!isSwap || !n.txHash) continue;

    const toks = tokenCandidates(n);
    for (const t of toks) {
      await handleToken(t, n.txHash, n.tokenOut || null);
    }
  }
  setKv(key, String(toBlock));
}

async function postHotNow() {
  if (DISABLE_HOT_NOW) return;

  const bucket = Math.floor(Date.now() / (HOT_EVERY_MIN * 60 * 1000));
  const key = `hotnow:${bucket}`;
  if (wasPostedRecently(key, (HOT_EVERY_MIN - 1) * 60 * 1000)) return;
  markPosted(key);

  const since = Date.now() - (60*60*1000);
  const rows = db.prepare(`
    SELECT token_address as token,
           COUNT(*) as txnCount,
           COALESCE(SUM(COALESCE(usd_est,0)),0) as volUsd
    FROM swaps
    WHERE ts >= ?
    GROUP BY token
    ORDER BY volUsd DESC
    LIMIT 10
  `).all(since);

  const out = [];
  for (const r of rows) {
    const meta = db.prepare(`SELECT symbol, best_pair_url FROM tokens_seen WHERE token_address=?`).get(r.token) || {};
    const enr = await enrich(r.token);
    out.push({
      symbol: meta.symbol || enr?.symbol || "TOKEN",
      txnCount: Number(r.txnCount || 0),
      volUsd: Number(r.volUsd || 0),
      liqUsd: enr?.liquidityUsd ?? 0
    });
  }

  await broadcast(hotNowMsg(out), null);
}

async function main() {
  while (true) {
    try { await pollOnce(); } catch (_) {}
    try { await postHotNow(); } catch (_) {}
    await new Promise(r => setTimeout(r, POLL_SEC * 1000));
  }
}

bot.start(async (ctx) => {
  await ctx.reply([
    "SpyTON Scanner bot is running ✅",
    "",
    `Scanner: ${SCANNER_CHANNEL_URL}`,
    `Mirror to Trending: ${POST_TO_TRENDING && TRENDING_CHANNEL_ID ? "ON" : "OFF"}`
  ].join("\n"));
});

bot.launch().then(() => {
  console.log("SpyTON Scanner launched");
  main();
});

process.once('SIGINT', () => bot.stop('SIGINT'));
process.once('SIGTERM', () => bot.stop('SIGTERM'));
