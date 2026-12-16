#!/usr/bin/env node
'use strict';
try { require('v8').setFlagsFromString('--optimize-for-size'); } catch {}

/*
 * zen-node single-file deployment
 *
 * Template: warp-pool
 * Version:  2026.12.14.6-o2a
 *
 * Deploy:
 *   1) Put this file on the host as index.js
 *   2) Set PORT (platform-provided), NODE_TOKEN, optional PUBLIC_URL
 *   3) node index.js
 *
 * Gateway: opencode2api (anonymous, builtin WARP disabled) + external
 * wgcf/wireproxy warm pre-registered WARP standby pool.
 *
 * Public:
 *   GET /healthz              platform liveness
 *   GET /health               gateway health (run_id / egress_ip / pool / probe)
 *   /v1/*                     OpenAI-compatible data plane (SSE passthrough)
 *   GET /                     tiny status page
 *
 * Management (Bearer NODE_TOKEN):
 *   GET  /_zen/node/v1/manifest
 *   GET  /_zen/node/v1/status
 *   GET  /_zen/node/v1/logs?tail=200
 *   POST /_zen/node/v1/start
 *   POST /_zen/node/v1/stop
 *   POST /_zen/node/v1/restart
 *   POST /_zen/node/v1/rotate
 *   POST /_zen/node/v1/reload      re-check the release and swap changed binaries
 *   POST /_zen/node/v1/apply
 *   POST /_zen/node/v1/update      self-update from base64 or https URL
 *   POST /_zen/node/v1/rollback    restore index.js.bak
 */

const http = require('http');
const https = require('https');
const net = require('net');
const tls = require('tls');
const fs = require('fs');
const fsp = fs.promises;
const path = require('path');
const crypto = require('crypto');
const { spawn } = require('child_process');
const { Transform } = require('stream');
const { pipeline } = require('stream/promises');

// Keep idle socket buffers bounded; the default agent keeps up to 256 free
// sockets alive, which shows up as RSS on long-running small hosts.
http.globalAgent.maxSockets = 32;
http.globalAgent.maxFreeSockets = 4;
http.globalAgent.keepAliveMsecs = 1000;

const TEMPLATE = 'warp-pool';
const VERSION = '2026.12.14.6-o2a';
const DEFAULT_NODE_ID = 'warp-pool-1';
const DEFAULT_ASSETS_BASE = 'https://github.com/2061969365/zen-node-assets/releases/download/v2026.12.02';

// ---- config file ---------------------------------------------------------
function parseEnvFile(text) {
  const out = {};
  for (const raw of String(text).split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith('#')) continue;
    const eq = line.indexOf('=');
    if (eq <= 0) continue;
    const key = line.slice(0, eq).trim();
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) continue;
    let val = line.slice(eq + 1).trim();
    if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
      val = val.slice(1, -1);
    }
    val = val.replace(/\s+#.*$/, '');
    out[key] = val;
  }
  return out;
}

function loadEnvFile() {
  const bootLogDir = path.resolve(process.env.LOG_DIR || '.zen');
  const candidates = [
    path.join(process.cwd(), '.zen.env'),
    path.join(bootLogDir, 'config.env'),
    path.resolve('.zen', 'config.env'),
  ];
  const seen = new Set();
  const unique = candidates.filter((f) => {
    const k = path.resolve(f);
    if (seen.has(k)) return false;
    seen.add(k);
    return true;
  });
  for (const file of unique) {
    try {
      if (!fs.existsSync(file)) continue;
      const parsed = parseEnvFile(fs.readFileSync(file, 'utf8'));
      let applied = 0;
      for (const [k, v] of Object.entries(parsed)) {
        if (process.env[k] != null && process.env[k] !== '') continue;
        process.env[k] = v;
        applied++;
      }
      return { file, applied, keys: Object.keys(parsed) };
    } catch {}
  }
  return null;
}

const ENV_FILE = loadEnvFile();

const env = process.env;
const PORT = Number(env.PORT || env.SERVER_PORT || env.P_SERVER_PORT || env.KATABUMP_PORT || 0);
if (!Number.isInteger(PORT) || PORT <= 0 || PORT > 65535) {
  console.error('PORT is required: set PORT or SERVER_PORT to the platform-provided port');
  process.exit(1);
}

const NODE_ID = env.NODE_ID || DEFAULT_NODE_ID;

function distinctPort(value, exclude) {
  let p = Number(value);
  if (!Number.isInteger(p) || p <= 0 || p > 65535) p = 18080;
  while (exclude.includes(p)) p = p >= 65000 ? p - 1 : p + 1;
  return p;
}

let ZEN_PORT = distinctPort(env.ZEN_PORT || 18081, [PORT]);
const WARP_LIVE_TUNNELS = Math.min(4, Math.max(1, Number(env.WARP_LIVE_TUNNELS == null ? 4 : env.WARP_LIVE_TUNNELS)));
const EGRESS_PORTS = [];
{
  const basePort = Number(env.EGRESS_PORT || 18080);
  for (let i = 0; i < WARP_LIVE_TUNNELS; i++) {
    EGRESS_PORTS.push(distinctPort(basePort + i, [PORT, ZEN_PORT, ...EGRESS_PORTS]));
  }
}
const EGRESS_PORT = EGRESS_PORTS[0];
let PROBE_INTERVAL_SEC = Math.max(30, Number(env.PROBE_INTERVAL_SEC || 300));
let BOOT_PROBE_TRIES = Math.max(0, Number(env.BOOT_PROBE_TRIES == null ? 3 : env.BOOT_PROBE_TRIES));
const BOOT_PROBE_TIMEOUT_SEC = Math.max(10, Number(env.BOOT_PROBE_TIMEOUT_SEC || 60));
const BOOT_PROBE_RETRY_SEC = Math.max(0, Number(env.BOOT_PROBE_RETRY_SEC == null ? 2 : env.BOOT_PROBE_RETRY_SEC));
let PROBE_CHAT_INTERVAL_SEC = Math.max(0, Number(env.PROBE_CHAT_INTERVAL_SEC == null ? 0 : env.PROBE_CHAT_INTERVAL_SEC));
const PROBE_LOOP_DELAY_SEC = Math.max(1, Number(env.PROBE_LOOP_DELAY_SEC == null ? 5 : env.PROBE_LOOP_DELAY_SEC));
const PROBE_LOOP_MAX_DELAY_SEC = Math.max(PROBE_LOOP_DELAY_SEC, Number(env.PROBE_LOOP_MAX_DELAY_SEC || 30));
const ROTATE_429_COOLDOWN_SEC = Math.max(0, Number(env.ROTATE_429_COOLDOWN_SEC == null ? 15 : env.ROTATE_429_COOLDOWN_SEC));
const DUP_PREFIX_PAUSE_SEC = Math.max(0, Number(env.DUP_PREFIX_PAUSE_SEC == null ? 300 : env.DUP_PREFIX_PAUSE_SEC));
const HEARTBEAT_SEC = Math.max(0, Number(env.HEARTBEAT_SEC == null ? 300 : env.HEARTBEAT_SEC));
const PROBE_MODEL = String(env.PROBE_MODEL || 'deepseek-v4.1-flash-free');
const LOG_DIR = path.resolve(env.LOG_DIR || '.zen');
const ASSET_DIR = path.join(LOG_DIR, 'assets');
const SCRIPT_DIR = path.join(LOG_DIR, 'scripts');
const WARP_POOL_DIR = path.join(LOG_DIR, 'warp-pool');
const ASSETS_BASE_URL = String(env.ASSETS_BASE_URL || DEFAULT_ASSETS_BASE).replace(/\/+$/, '');
const LOG_MAX_MB = Number(env.LOG_MAX_MB || 10);
const LOG_KEEP = Number(env.LOG_KEEP || 3);
const BOOT_ID = crypto.randomUUID();

// WARP Pool Manager configuration
const WARP_POOL_SIZE = Math.min(8, Math.max(1, Number(env.WARP_POOL_SIZE == null ? 4 : env.WARP_POOL_SIZE)));
const WARP_REG_INTERVAL_SEC = Math.max(1, Number(env.WARP_REG_INTERVAL_SEC == null ? 15 : env.WARP_REG_INTERVAL_SEC));
const WARP_RESOLVE_STRATEGY = String(env.WARP_RESOLVE_STRATEGY || 'ipv6');
const WARP_ENDPOINTS = [
  '162.159.192.1:2408',
];
let WGCF_PATH = env.WGCF_PATH ? path.resolve(env.WGCF_PATH) : path.join(ASSET_DIR, 'wgcf');
let WIREPROXY_PATH = env.WIREPROXY_PATH ? path.resolve(env.WIREPROXY_PATH) : path.join(ASSET_DIR, 'wireproxy');
const WIREPROXY_CONF = path.join(LOG_DIR, 'wireproxy-0.conf');

const DEFAULT_NODE_TOKEN = '3f9a7c1e5b2d8460a1c9e7f3b5d28064e6a4c2f8d1b7e93a';
let NODE_TOKEN = String(env.NODE_TOKEN || DEFAULT_NODE_TOKEN).trim() || DEFAULT_NODE_TOKEN;
fs.mkdirSync(LOG_DIR, { recursive: true });
fs.writeFileSync(path.join(LOG_DIR, 'node-token'), NODE_TOKEN + '\n', { mode: 0o600 });

function resolvePublicUrl() {
  const clean = (v) => String(v || '').replace(/\/+$/, '');
  if (env.PUBLIC_URL) return clean(env.PUBLIC_URL);
  if (env.RENDER_EXTERNAL_URL) return clean(env.RENDER_EXTERNAL_URL);
  if (env.RAILWAY_PUBLIC_DOMAIN) return 'https://' + clean(env.RAILWAY_PUBLIC_DOMAIN).replace(/^https?:\/\//, '');
  if (env.KOYEB_PUBLIC_DOMAIN) return 'https://' + clean(env.KOYEB_PUBLIC_DOMAIN).replace(/^https?:\/\//, '');
  if (env.FLY_APP_NAME) return 'https://' + env.FLY_APP_NAME + '.fly.dev';
  if (env.ZEABUR_WEB_URL) return clean(env.ZEABUR_WEB_URL);
  return '';
}
let PUBLIC_URL = resolvePublicUrl();

const LOOPBACK_HOSTS = new Set(['127.0.0.1', 'localhost', '0.0.0.0', '::1', '[::1]']);
let learnedHost = '';

function hostFromRequest(req) {
  const raw = String(req.headers['x-forwarded-host'] || req.headers['host'] || '').split(',')[0].trim();
  if (!raw) return '';
  const host = raw.replace(/:\d+$/, '').toLowerCase();
  if (!host || LOOPBACK_HOSTS.has(host)) return '';
  if (/^[0-9.]+$/.test(host) || host.includes(':')) return '';
  return host;
}

let onPublicUrlLearned = null;

function learnHost(req) {
  if (env.PUBLIC_URL || !req) return;
  if (PUBLIC_URL) return;
  const host = hostFromRequest(req);
  if (!host || host === learnedHost) return;
  learnedHost = host;
  const proto = String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim();
  PUBLIC_URL = `${proto === 'https' || (req.socket && req.socket.encrypted) ? 'https' : 'http'}://${host}`;
  log(`public url learned from request: ${PUBLIC_URL}`);
  state.learnedPublicUrl = PUBLIC_URL;
  if (typeof onPublicUrlLearned === 'function') {
    try { onPublicUrlLearned(PUBLIC_URL); } catch (e) { log('public url hook failed:', e.message); }
  }
}

const LOG_FILE = path.join(LOG_DIR, 'node.log');
const ring = [];
let logBytes = 0;
let logOps = 0;

function redact(line) {
  let s = String(line);
  if (NODE_TOKEN && NODE_TOKEN.length >= 8) s = s.split(NODE_TOKEN).join('***');
  s = s.replace(/(Bearer\s+)[A-Za-z0-9._~+\/=-]+/gi, '$1***');
  s = s.replace(/(private_key|PrivateKey|privatekey)(["'\s:=]+)[^\s"',]+/g, '$1$2***');
  return s;
}

function rotateLog() {
  try {
    if (fs.statSync(LOG_FILE).size <= LOG_MAX_MB * 1024 * 1024) return;
    for (let i = LOG_KEEP - 1; i >= 1; i--) {
      const a = `${LOG_FILE}.${i}`;
      const b = `${LOG_FILE}.${i + 1}`;
      if (fs.existsSync(a)) fs.renameSync(a, b);
    }
    fs.renameSync(LOG_FILE, `${LOG_FILE}.1`);
  } catch {}
}

const LOG_SWEEP_INTERVAL_SEC = Math.max(60, Number(env.LOG_SWEEP_INTERVAL_SEC || 600));
const LOG_CHILD_MAX_MB = Math.max(1, Number(env.LOG_CHILD_MAX_MB || LOG_MAX_MB));
const LOG_MAX_AGE_DAYS = Math.max(0, Number(env.LOG_MAX_AGE_DAYS || 7));
let lastLogSweepAt = 0;
let logSweepTimer = null;

function sweepLogs() {
  const maxBytes = LOG_CHILD_MAX_MB * 1024 * 1024;
  const maxAgeMs = LOG_MAX_AGE_DAYS * 86400000;
  let names;
  try { names = fs.readdirSync(LOG_DIR); } catch { return; }
  const now = Date.now();
  let trimmed = 0;
  let removed = 0;
  for (const name of names) {
    if (name === 'node.log' || !/\.log(\.\d+)?$/.test(name)) continue;
    const p = path.join(LOG_DIR, name);
    let st;
    try { st = fs.statSync(p); } catch { continue; }
    if (!st.isFile()) continue;
    if (maxAgeMs > 0 && now - st.mtimeMs > maxAgeMs) {
      try { fs.unlinkSync(p); removed++; } catch {}
      continue;
    }
    if (st.size <= maxBytes) continue;
    try {
      const keep = Math.min(st.size, 128 * 1024);
      const fd = fs.openSync(p, 'r');
      const buf = Buffer.alloc(keep);
      try { fs.readSync(fd, buf, 0, keep, st.size - keep); } finally { fs.closeSync(fd); }
      fs.writeFileSync(p, `--- truncated ${new Date().toISOString()} was=${st.size}B ---\n` + buf.toString('utf8'));
      trimmed++;
    } catch {
      try { fs.truncateSync(p, 0); trimmed++; } catch {}
    }
  }
  lastLogSweepAt = now;
  if (trimmed || removed) log(`logs swept: trimmed=${trimmed} removed=${removed}`);
}

function startLogSweeper() {
  if (logSweepTimer) return;
  sweepLogs();
  logSweepTimer = setInterval(sweepLogs, LOG_SWEEP_INTERVAL_SEC * 1000);
  if (logSweepTimer.unref) logSweepTimer.unref();
}

function log(...args) {
  const line = `${new Date().toISOString()} ${args.map((a) => (typeof a === 'string' ? a : JSON.stringify(a))).join(' ')}`;
  const safe = redact(line);
  console.log(safe);
  ring.push(safe);
  if (ring.length > 100) ring.shift();
  try {
    fs.mkdirSync(LOG_DIR, { recursive: true });
    fs.appendFileSync(LOG_FILE, safe + '\n');
    logBytes += safe.length + 1;
    if (++logOps % 50 === 0 && logBytes > LOG_MAX_MB * 1024 * 1024) {
      logBytes = 0;
      rotateLog();
    }
  } catch {}
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function openDownload(url, timeoutMs, redirects = 5) {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const mod = u.protocol === 'https:' ? https : http;
    const req = mod.request({
      protocol: u.protocol,
      hostname: u.hostname,
      port: u.port || (u.protocol === 'https:' ? 443 : 80),
      path: u.pathname + u.search,
      method: 'GET',
      headers: { 'user-agent': `zen-node/${VERSION}`, 'accept-encoding': 'identity' },
      timeout: timeoutMs,
    }, (res) => {
      const code = res.statusCode || 0;
      if (code >= 300 && code < 400 && res.headers.location && redirects > 0) {
        res.resume();
        let next;
        try { next = new URL(res.headers.location, url).toString(); } catch { reject(new Error(`bad redirect from ${url}`)); return; }
        resolve(openDownload(next, timeoutMs, redirects - 1));
        return;
      }
      if (code < 200 || code >= 300) {
        res.resume();
        reject(new Error(`GET ${url} -> ${code}`));
        return;
      }
      resolve(res);
    });
    req.on('timeout', () => req.destroy(new Error(`GET ${url} timeout`)));
    req.on('error', reject);
    req.end();
  });
}

async function fetchBuffer(url, timeoutMs = 180000) {
  const res = await openDownload(url, timeoutMs);
  const chunks = [];
  try {
    for await (const chunk of res) chunks.push(chunk);
  } catch (e) {
    res.destroy();
    throw e;
  }
  return Buffer.concat(chunks);
}

async function fetchText(url, timeoutMs = 30000) {
  return (await fetchBuffer(url, timeoutMs)).toString('utf8');
}

function sha256File(file) {
  return new Promise((resolve, reject) => {
    const hash = crypto.createHash('sha256');
    const stream = fs.createReadStream(file);
    stream.on('data', (c) => hash.update(c));
    stream.on('end', () => resolve(hash.digest('hex')));
    stream.on('error', reject);
  });
}

const shaCache = new Map();
async function sha256FileCached(file) {
  const st = fs.statSync(file);
  const hit = shaCache.get(file);
  if (hit && hit.mtimeMs === st.mtimeMs && hit.size === st.size) return hit.sha;
  const sha = await sha256File(file);
  shaCache.set(file, { mtimeMs: st.mtimeMs, size: st.size, sha });
  return sha;
}

const CHECKSUM_TTL_MS = 5 * 60 * 1000;
let checksums = null;
let checksumsAt = 0;

async function loadChecksums(force = false) {
  if (!force && checksums && (Date.now() - checksumsAt) < CHECKSUM_TTL_MS) return checksums;
  try {
    const text = await fetchText(`${ASSETS_BASE_URL}/sha256sums.txt`, 30000);
    const map = {};
    for (const line of text.split(/\r?\n/)) {
      const m = line.trim().match(/^([0-9a-f]{64})\s+\*?(.+)$/i);
      if (m) map[m[2]] = m[1].toLowerCase();
    }
    checksums = map;
    checksumsAt = Date.now();
    log(`checksums loaded (${Object.keys(map).length})`);
  } catch (e) {
    log('checksums unavailable:', e.message);
    checksums = {};
    checksumsAt = Date.now();
  }
  return checksums;
}

async function downloadToFile(url, dest, want, executable) {
  const res = await openDownload(url, 600000);
  const tmp = `${dest}.part-${process.pid}-${Date.now()}`;
  const hash = crypto.createHash('sha256');
  const hasher = new Transform({
    transform(chunk, _enc, cb) {
      hash.update(chunk);
      cb(null, chunk);
    },
  });
  try {
    await pipeline(
      res,
      hasher,
      fs.createWriteStream(tmp, { mode: executable ? 0o755 : 0o644 }),
    );
    const got = hash.digest('hex');
    if (want && got !== want) {
      throw new Error(`checksum mismatch for ${path.basename(dest)}: got ${got} want ${want}`);
    }
    await fsp.rename(tmp, dest);
    if (executable) fs.chmodSync(dest, 0o755);
    return { bytes: fs.statSync(dest).size, sha: got };
  } catch (e) {
    try { await fsp.rm(tmp, { force: true }); } catch {}
    throw e;
  }
}

async function ensureAsset(name, url, executable, dir = ASSET_DIR) {
  const dest = path.join(dir, name);
  const sums = await loadChecksums();
  const want = sums[name];
  if (fs.existsSync(dest)) {
    if (!want) {
      if (executable) {
        try { fs.chmodSync(dest, 0o755); } catch {}
      }
      return dest;
    }
    const got = await sha256File(dest);
    if (got === want) {
      if (executable) {
        try { fs.chmodSync(dest, 0o755); } catch {}
      }
      return dest;
    }
    try { fs.copyFileSync(dest, `${dest}.bak`); } catch (e) { log(`backup ${name} failed:`, e.message); }
    log(`asset ${name} checksum mismatch, redownloading`);
  }
  fs.mkdirSync(dir, { recursive: true });
  log(`downloading ${url}`);
  const { bytes, sha } = await downloadToFile(url, dest, want, executable);
  log(`asset ${name} ready (${bytes} bytes sha=${sha.slice(0, 12)})`);
  return dest;
}

function runCommand(cmd, args, opts = {}) {
  return new Promise((resolve) => {
    const logPath = opts.logFile || path.join(LOG_DIR, 'command.log');
    fs.mkdirSync(path.dirname(logPath), { recursive: true });
    const fd = fs.openSync(logPath, 'a');
    let p;
    try {
      p = spawn(cmd, args, {
        cwd: opts.cwd || LOG_DIR,
        env: opts.env || process.env,
        stdio: ['ignore', fd, fd],
      });
    } catch (e) {
      try { fs.closeSync(fd); } catch {}
      log(`command ${cmd} spawn failed: ${e.message}`);
      resolve(1);
      return;
    }
    try { fs.closeSync(fd); } catch {}
    let settled = false;
    const done = (code) => {
      if (settled) return;
      settled = true;
      resolve(code == null ? 1 : code);
    };
    let timer = null;
    if (opts.timeoutMs) {
      timer = setTimeout(() => {
        log(`command ${cmd} timeout after ${opts.timeoutMs}ms`);
        try { p.kill('SIGKILL'); } catch {}
      }, opts.timeoutMs);
    }
    p.on('exit', (code) => {
      if (timer) clearTimeout(timer);
      done(code);
    });
    p.on('error', (err) => {
      if (timer) clearTimeout(timer);
      log(`command ${cmd} error: ${err.message}`);
      done(1);
    });
  });
}

class Child {
  constructor(name, cmd, args, opts = {}) {
    this.name = name;
    this.cmd = cmd;
    this.args = args;
    this.opts = opts;
    this.proc = null;
    this.exited = false;
    this.exitInfo = null;
  }

  start() {
    if (this.proc) return;
    this.exited = false;
    this.exitInfo = null;
    const logPath = this.opts.logFile || path.join(LOG_DIR, `${this.name}.log`);
    fs.mkdirSync(path.dirname(logPath), { recursive: true });
    const fd = fs.openSync(logPath, 'a');
    try {
      this.proc = spawn(this.cmd, this.args, {
        cwd: this.opts.cwd || LOG_DIR,
        env: this.opts.env || process.env,
        stdio: ['ignore', fd, fd],
      });
    } catch (e) {
      try { fs.closeSync(fd); } catch {}
      log(`${this.name} spawn failed: ${e.message}`);
      this.exited = true;
      return;
    }
    try { fs.closeSync(fd); } catch {}
    this.proc.on('exit', (code, signal) => {
      this.exited = true;
      this.exitInfo = { code, signal };
      log(`${this.name} exited code=${code} signal=${signal}`);
    });
    this.proc.on('error', (err) => {
      this.exited = true;
      log(`${this.name} error: ${err.message}`);
    });
    log(`${this.name} started pid=${this.proc.pid}`);
  }

  async stop(timeoutMs = 10000) {
    if (!this.proc || this.exited) {
      this.proc = null;
      return;
    }
    const p = this.proc;
    try { p.kill('SIGTERM'); } catch {}
    const deadline = Date.now() + timeoutMs;
    while (!this.exited && Date.now() < deadline) await sleep(200);
    if (!this.exited) {
      try { p.kill('SIGKILL'); } catch {}
      await sleep(500);
    }
    this.proc = null;
  }

  get pid() {
    return this.proc && !this.exited ? this.proc.pid : 0;
  }

  get alive() {
    return !!this.proc && !this.exited;
  }
}

function waitTcp(port, timeoutMs = 30000) {
  return new Promise((resolve) => {
    const deadline = Date.now() + timeoutMs;
    const tick = () => {
      const s = net.connect({ host: '127.0.0.1', port });
      s.once('connect', () => { s.destroy(); resolve(true); });
      s.once('error', () => {
        s.destroy();
        if (Date.now() < deadline) setTimeout(tick, 250);
        else resolve(false);
      });
    };
    tick();
  });
}

function proxyConnectTunnel(proxyPort, host, port, timeoutMs) {
  return new Promise((resolve, reject) => {
    const req = http.request({
      host: '127.0.0.1',
      port: proxyPort,
      method: 'CONNECT',
      path: `${host}:${port}`,
      headers: { Host: `${host}:${port}` },
      timeout: timeoutMs,
    });
    req.on('connect', (res, socket) => {
      socket.on('error', () => {
        try { socket.destroy(); } catch {}
      });
      if (res.statusCode !== 200) {
        socket.destroy();
        reject(new Error(`CONNECT ${res.statusCode}`));
        return;
      }
      resolve(socket);
    });
    req.on('timeout', () => req.destroy(new Error('connect timeout')));
    req.on('error', reject);
    req.end();
  });
}

function proxyHttpsGet(proxyPort, targetUrl, timeoutMs) {
  const u = new URL(targetUrl);
  const port = Number(u.port || 443);
  return proxyConnectTunnel(proxyPort, u.hostname, port, timeoutMs)
    .then((socket) => new Promise((resolve, reject) => {
      let settled = false;
      const done = (err, res) => {
        if (settled) return;
        settled = true;
        if (err) reject(err);
        else resolve(res);
      };
      const reqPath = `${u.pathname || '/'}${u.search || ''}`;
      const t = tls.connect({ socket, servername: u.hostname }, () => {
        t.write(
          `GET ${reqPath} HTTP/1.1\r\nHost: ${u.host}\r\nUser-Agent: zen-node/${VERSION}\r\nAccept-Encoding: identity\r\nConnection: close\r\n\r\n`,
        );
      });
      let data = '';
      t.setEncoding('utf8');
      t.on('data', (c) => { data += c; });
      t.on('end', () => {
        const idx = data.indexOf('\r\n\r\n');
        const body = idx >= 0 ? data.slice(idx + 4) : data;
        const status = Number((data.match(/^HTTP\/\d\.\d\s+(\d+)/) || [])[1] || 0);
        done(null, { status, body });
      });
      t.on('error', (e) => {
        try { t.destroy(); } catch {}
        done(e);
      });
      socket.on('error', (e) => {
        try { t.destroy(e); } catch {}
        done(e);
      });
      t.setTimeout(timeoutMs, () => {
        const err = new Error('tls timeout');
        try { t.destroy(err); } catch {}
        done(err);
      });
    }));
}

function proxyHttpGet(proxyPort, targetUrl, timeoutMs = 10000) {
  if (String(targetUrl).startsWith('https://')) {
    return proxyHttpsGet(proxyPort, targetUrl, timeoutMs);
  }
  return new Promise((resolve, reject) => {
    const u = new URL(targetUrl);
    const req = http.request({
      host: '127.0.0.1',
      port: proxyPort,
      method: 'GET',
      path: targetUrl,
      headers: { Host: u.host, 'User-Agent': `zen-node/${VERSION}` },
      timeout: timeoutMs,
    }, (res) => {
      let data = '';
      res.setEncoding('utf8');
      res.on('data', (c) => { data += c; });
      res.on('end', () => resolve({ status: res.statusCode, body: data }));
    });
    req.on('timeout', () => req.destroy(new Error('timeout')));
    req.on('error', reject);
    req.end();
  });
}

const EGRESS_CHECK_URLS = env.EGRESS_CHECK_URL
  ? [String(env.EGRESS_CHECK_URL)]
  : [
    'https://api.ipify.org',
    'https://icanhazip.com',
    'https://checkip.amazonaws.com',
    'https://ipinfo.io/ip',
    'http://api.ipify.org',
    'http://icanhazip.com',
    'http://checkip.amazonaws.com',
    'http://ipinfo.io/ip',
  ];

const EGRESS_IPV6_URLS = env.EGRESS_IPV6_URL
  ? [String(env.EGRESS_IPV6_URL)]
  : [
    'https://ipv6.icanhazip.com/',
    'https://api6.ipify.org/',
  ];

function httpGetJson(port, pathname, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port, path: pathname, method: 'GET', timeout: timeoutMs }, (res) => {
      let data = '';
      res.setEncoding('utf8');
      res.on('data', (c) => { data += c; });
      res.on('end', () => {
        try {
          resolve({ status: res.statusCode, json: data ? JSON.parse(data) : null, body: data });
        } catch {
          resolve({ status: res.statusCode, json: null, body: data });
        }
      });
    });
    req.on('timeout', () => req.destroy(new Error('timeout')));
    req.on('error', reject);
    req.end();
  });
}

function httpPostJson(port, pathname, body, timeoutMs = 60000, authorization = '') {
  return new Promise((resolve, reject) => {
    const data = Buffer.from(body);
    const req = http.request({
      host: '127.0.0.1',
      port,
      path: pathname,
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'content-length': data.length,
        authorization: authorization || `Bearer ${LOCAL_KEY}`,
        'user-agent': `zen-node/${VERSION}`,
      },
      timeout: timeoutMs,
    }, (res) => {
      let text = '';
      res.setEncoding('utf8');
      res.on('data', (c) => { text += c; });
      res.on('end', () => resolve({ status: res.statusCode, body: text }));
    });
    req.on('timeout', () => req.destroy(new Error('timeout')));
    req.on('error', reject);
    req.end(data);
  });
}

async function probeChat() {
  const body = JSON.stringify({
    model: PROBE_MODEL,
    messages: [{ role: 'user', content: '只回复 ok' }],
    max_tokens: 8,
    stream: true,
  });
  return httpPostJson(
    ZEN_PORT,
    '/v1/chat/completions',
    body,
    BOOT_PROBE_TIMEOUT_SEC * 1000,
    `Bearer ${LOCAL_KEY}`,
  );
}

function probeBodyLooksLikeCompletion(text) {
  return /"choices"\s*:/.test(String(text || ''));
}

function probeBodySnippet(text) {
  return String(text || '').slice(0, 160);
}

function recordProbe(context, status, ok, extra) {
  const e = extra || {};
  state.lastProbeAt = Date.now();
  state.lastProbe = {
    at: new Date(state.lastProbeAt).toISOString(),
    context,
    status: Number(status) || 0,
    ok: !!ok,
    fake: !ok && Number(status) === 200,
    attempt: Number(e.attempt) || 0,
    latencyMs: Number(e.latencyMs) || 0,
    body: probeBodySnippet(e.body),
  };
}

let probeInFlight = false;
async function probeChatWithRecovery(context) {
  if (probeInFlight) {
    log(`probe (${context}) skipped: another probe is in flight`);
    return false;
  }
  probeInFlight = true;
  const periodic = context === 'periodic' || context === 'recovery';
  const tries = periodic ? 1 : Math.max(1, BOOT_PROBE_TRIES);
  try {
    let attempt = 0;
    let lastStatus = 0;
    let lastLatencyMs = 0;
    let lastBody = '';
    for (attempt = 1; attempt <= tries; attempt++) {
      const startedAt = Date.now();
      let r = null;
      let err = null;
      try {
        r = await probeChat();
      } catch (e) {
        err = e;
      }
      lastLatencyMs = Date.now() - startedAt;
      lastStatus = r ? r.status : 0;
      lastBody = r ? String(r.body || '') : String((err && err.message) || 'probe error');
      if (lastStatus === 200 && probeBodyLooksLikeCompletion(lastBody)) {
        recordProbe(context, 200, true, { attempt, latencyMs: lastLatencyMs });
        log(`probe (${context}) #${attempt}/${tries} -> 200 real completion ${lastLatencyMs}ms`);
        return true;
      }
      if (lastStatus === 200) {
        if (/FreeUsageLimitError|rate_limit|quota|free_tier_lane_paused|free_tier_ip_blocked/i.test(lastBody)) {
          lastStatus = 429;
          log(`probe (${context}) #${attempt}/${tries} -> fake 200 (normalized to 429): ${probeBodySnippet(lastBody)}`);
          noteObserved429('probe-fake200', probeBodySnippet(lastBody));
        } else {
          log(`probe (${context}) #${attempt}/${tries} -> fake 200 without choices: ${probeBodySnippet(lastBody)}`);
        }
      } else if (lastStatus === 429) {
        log(`probe (${context}) #${attempt}/${tries} -> 429`);
        noteObserved429('probe', probeBodySnippet(lastBody));
      } else if ((lastStatus === 503 || lastStatus === 502) && DATA_PLANE_503_BODY_RE.test(lastBody)) {
        log(`probe (${context}) #${attempt}/${tries} -> ${lastStatus} (proxy/upstream error): ${probeBodySnippet(lastBody)}`);
        noteObserved429('probe-503', probeBodySnippet(lastBody));
      } else {
        log(`probe (${context}) #${attempt}/${tries} -> ${lastStatus} ${probeBodySnippet(lastBody)}`);
      }
      if (attempt < tries && BOOT_PROBE_RETRY_SEC > 0) await sleep(BOOT_PROBE_RETRY_SEC * 1000);
    }
    recordProbe(context, lastStatus, false, { attempt: Math.min(attempt, tries), latencyMs: lastLatencyMs, body: lastBody });
    log(`probe (${context}) failed after ${Math.min(attempt, tries)} attempt(s): status=${lastStatus} ${probeBodySnippet(lastBody)}`);
    return false;
  } finally {
    probeInFlight = false;
  }
}

let probeLoopActive = false;
async function startContinuousProbeUntil200(reason) {
  if (probeLoopActive || state.phase !== 'running') return;
  probeLoopActive = true;
  log(`probe loop started (${reason}): will probe continuously until 200`);
  let attempt = 0;
  try {
    while (state.phase === 'running' && !state.restarting && !state.updating) {
      if (state.rotateInFlight || bootstrapInFlight || reloadInFlight || restartInFlight) {
        await sleep(PROBE_LOOP_DELAY_SEC * 1000);
        continue;
      }
      attempt++;
      const ok = await probeChatWithRecovery('recovery');
      if (ok === true) {
        log('probe loop recovered (200 real completion); stopping loop');
        break;
      }
      if (state.wireproxy && !state.wireproxy.alive) {
        maybeAutoRotateOn429('wireproxy-dead', 'wireproxy not alive');
      } else if (
        state.lastProbe &&
        (state.lastProbe.status === 429 ||
          ((state.lastProbe.status === 503 || state.lastProbe.status === 502) &&
            DATA_PLANE_503_BODY_RE.test(state.lastProbe.body || '')))
      ) {
        maybeAutoRotateOn429('recovery-loop', state.lastProbe.body);
      }
      const delaySec = attempt <= 3
        ? PROBE_LOOP_DELAY_SEC
        : attempt <= 6
          ? Math.min(PROBE_LOOP_MAX_DELAY_SEC, 15)
          : PROBE_LOOP_MAX_DELAY_SEC;
      await sleep(delaySec * 1000);
    }
  } finally {
    probeLoopActive = false;
  }
}

const state = {
  phase: 'starting',
  startedAt: Date.now(),
  startedAtGateway: 0,
  gatewayReadyAt: 0,
  lastError: '',
  gateway: null,
  wireproxy: null,
  gatewayHealth: null,
  gatewayVersion: '',
  runId: '',
  egress: { ip: '', ip6: '', endpoint: '', slotId: '', checkedAt: '' },
  lastProbe: null,
  lastProbeAt: 0,
  observed429: 0,
  lastObserved429At: '',
  dataPlane: { total: 0, ok: 0, s429: 0, s403: 0, s503: 0, s5xx: 0, lastError: null },
  lastDataPlane: null,
  rotateInFlight: false,
  lastAutoRotateAt: 0,
  lastBootstrapAt: 0,
  updating: false,
  restarting: false,
};

const BURNED_PREFIX_TTL_MS = 30 * 60 * 1000;
const burnedPrefixes = new Map();

function ipv6Prefix64(ip6) {
  let s = String(ip6 || '').trim().toLowerCase();
  if (!s || !s.includes(':')) return '';
  const slash = s.indexOf('/');
  if (slash >= 0) s = s.slice(0, slash);
  const zone = s.indexOf('%');
  if (zone >= 0) s = s.slice(0, zone);
  if (s.startsWith('[') && s.endsWith(']')) s = s.slice(1, -1);
  if (!s || !/^[0-9a-f:]+$/.test(s)) return '';
  const dcIdx = s.indexOf('::');
  let hextets;
  if (dcIdx >= 0) {
    if (s.indexOf('::', dcIdx + 2) >= 0) return '';
    const leftStr = s.slice(0, dcIdx);
    const rightStr = s.slice(dcIdx + 2);
    const left = leftStr ? leftStr.split(':') : [];
    const right = rightStr ? rightStr.split(':') : [];
    const missing = 8 - (left.length + right.length);
    if (missing < 1) return '';
    hextets = [...left, ...Array(missing).fill('0'), ...right];
  } else {
    hextets = s.split(':');
    if (hextets.length !== 8) return '';
  }
  const norm = [];
  for (const h of hextets) {
    if (!/^[0-9a-f]{1,4}$/.test(h)) return '';
    norm.push(parseInt(h, 16).toString(16));
  }
  return `${norm.slice(0, 4).join(':')}::/64`;
}

function pruneBurnedPrefixes(now = Date.now()) {
  for (const [pfx, exp] of burnedPrefixes.entries()) {
    if (exp <= now) burnedPrefixes.delete(pfx);
  }
}

function recordBurnedPrefix(prefix64) {
  if (!prefix64) return;
  const now = Date.now();
  pruneBurnedPrefixes(now);
  burnedPrefixes.set(prefix64, now + BURNED_PREFIX_TTL_MS);
}

function isPrefixBurned(prefix64) {
  if (!prefix64) return false;
  pruneBurnedPrefixes();
  return burnedPrefixes.has(prefix64);
}

const liveTunnels = EGRESS_PORTS.map((port, index) => ({
  index,
  port,
  confPath: path.join(LOG_DIR, `wireproxy-${index}.conf`),
  proc: null,
  slot: null,
  ip: '',
  ip6: '',
  prefix64: '',
  healthy: false,
  fails: 0,
}));

function isPrefixDuplicate(prefix64, excludeTunnelIndex = -1) {
  if (!prefix64) return false;
  if (isPrefixBurned(prefix64)) return true;
  return liveTunnels.some(
    (t) => t.index !== excludeTunnelIndex && t.healthy && t.prefix64 === prefix64
  );
}

const pool = {
  ready: [],
  activeSlot: null,
  burned: 0,
  replenishing: false,
  lastRegError: '',
  nextSlotSeq: 0,
  endpointIdx: 0,
  dupPrefixStreak: 0,
  dupPauseUntil: 0,
};

function poolSummary() {
  pruneBurnedPrefixes();
  const liveCount = liveTunnels.filter((t) => t.healthy && t.proc && t.proc.alive).length;
  return {
    targetSize: WARP_POOL_SIZE,
    ready: pool.ready.length,
    activeSlot: pool.activeSlot ? pool.activeSlot.id : '',
    activeEndpoint: pool.activeSlot ? pool.activeSlot.endpoint : '',
    liveTunnels: liveCount,
    liveTotal: WARP_LIVE_TUNNELS,
    tunnels: liveTunnels.map((t) => ({
      index: t.index,
      port: t.port,
      slotId: t.slot ? t.slot.id : '',
      ip: t.ip || '',
      ip6: t.ip6 || '',
      prefix64: t.prefix64 || '',
      healthy: !!(t.healthy && t.proc && t.proc.alive),
    })),
    burned: pool.burned,
    burnedPrefixes: burnedPrefixes.size,
    dupPaused: Date.now() < pool.dupPauseUntil,
    dupPauseUntil: pool.dupPauseUntil > Date.now() ? new Date(pool.dupPauseUntil).toISOString() : '',
    replenishing: pool.replenishing,
    lastRegError: pool.lastRegError,
  };
}

let bootstrapInFlight = false;
let binaryRollbackInFlight = false;

// ---- WARP Pool Manager (wgcf + wireproxy standby pool) -------------------

function nextWarpEndpoint() {
  if (env.WARP_ENDPOINT) return String(env.WARP_ENDPOINT).trim();
  const ep = WARP_ENDPOINTS[pool.endpointIdx % WARP_ENDPOINTS.length];
  pool.endpointIdx++;
  return ep;
}

function buildWireproxyConfig(profileText, endpoint, bindPort = EGRESS_PORT) {
  const lines = String(profileText).split(/\r?\n/);
  const out = [];
  let section = '';
  let hasKeepalive = false;
  let hasAllowed = false;

  for (const raw of lines) {
    const line = raw.trim();
    const sec = line.match(/^\[(.+)\]$/);
    if (sec) {
      if (section === '[peer]' && !hasKeepalive) out.push('PersistentKeepalive = 25');
      section = `[${sec[1].trim().toLowerCase()}]`;
      hasKeepalive = false;
      hasAllowed = false;
      out.push(`[${sec[1].trim()}]`);
      continue;
    }
    if (!line || line.startsWith('#') || line.startsWith(';')) {
      out.push(raw);
      continue;
    }
    const idx = line.indexOf('=');
    if (idx < 0) {
      out.push(raw);
      continue;
    }
    const key = line.slice(0, idx).trim().toLowerCase();
    const value = line.slice(idx + 1).trim();

    if (section === '[interface]') {
      if (key === 'address') {
        const addrs = value.split(',').map((s) => s.trim()).filter(Boolean);
        const v4 = addrs.find((s) => s.includes('.') && !s.includes(':'));
        const v6 = addrs.find((s) => s.includes(':'));
        if (!v4 && !v6) throw new Error('wgcf profile has no Address');
        if (v4) out.push(`Address = ${v4}`);
        if (v6) out.push(`Address = ${v6}`);
        continue;
      }
      if (key === 'dns') {
        out.push(`DNS = ${env.WARP_DNS || '1.1.1.1'}`);
        continue;
      }
    }

    if (section === '[peer]') {
      if (key === 'endpoint') {
        out.push(`Endpoint = ${endpoint}`);
        continue;
      }
      if (key === 'allowedips') {
        out.push('AllowedIPs = 0.0.0.0/0, ::/0');
        hasAllowed = true;
        continue;
      }
      if (key === 'persistentkeepalive') {
        hasKeepalive = true;
      }
    }

    out.push(raw);
  }

  if (section === '[peer]') {
    if (!hasAllowed) out.push('AllowedIPs = 0.0.0.0/0, ::/0');
    if (!hasKeepalive) out.push('PersistentKeepalive = 25');
  }

  // Merge repeated `Address =` lines into one comma-separated line so go-ini
  // passes both IPv4 and IPv6 addresses to wireproxy's userspace netstack.
  const merged = [];
  let addrBuf = [];
  for (const l of out) {
    const m = /^Address\s*=\s*(.+)$/i.exec(l);
    if (m) {
      addrBuf.push(m[1].trim());
      continue;
    }
    if (addrBuf.length) {
      merged.push(`Address = ${addrBuf.join(', ')}`);
      addrBuf = [];
    }
    merged.push(l);
  }
  if (addrBuf.length) merged.push(`Address = ${addrBuf.join(', ')}`);

  return `${merged.join('\n').trimEnd()}\n\n[Resolve]
ResolveStrategy = ${WARP_RESOLVE_STRATEGY}

[http]
BindAddress = 127.0.0.1:${bindPort}
`;
}

function rewriteWireproxyBindPort(confText, bindPort) {
  return String(confText).replace(/^BindAddress\s*=\s*127\.0\.0\.1:\d+/m, `BindAddress = 127.0.0.1:${bindPort}`);
}

async function registerOneSlot(tag = 'pool') {
  fs.mkdirSync(WARP_POOL_DIR, { recursive: true });
  const id = `${++pool.nextSlotSeq}-${tag}`;
  const regDir = path.join(WARP_POOL_DIR, `reg-${id}`);
  const confPath = path.join(WARP_POOL_DIR, `slot-${id}.conf`);
  await fsp.rm(regDir, { recursive: true, force: true });
  await fsp.mkdir(regDir, { recursive: true });
  try {
    let code = await runCommand(WGCF_PATH, ['register', '--accept-tos'], {
      cwd: regDir,
      logFile: path.join(LOG_DIR, 'wgcf.log'),
      timeoutMs: 120000,
    });
    if (code !== 0) throw new Error(`wgcf register exited ${code}`);

    code = await runCommand(WGCF_PATH, ['generate'], {
      cwd: regDir,
      logFile: path.join(LOG_DIR, 'wgcf.log'),
      timeoutMs: 60000,
    });
    if (code !== 0) throw new Error(`wgcf generate exited ${code}`);

    const profilePath = path.join(regDir, 'wgcf-profile.conf');
    const profileText = await fsp.readFile(profilePath, 'utf8');
    const endpoint = nextWarpEndpoint();
    const config = buildWireproxyConfig(profileText, endpoint);
    await fsp.writeFile(confPath, config, { mode: 0o600 });

    code = await runCommand(WIREPROXY_PATH, ['-n', '-c', confPath], {
      cwd: LOG_DIR,
      logFile: path.join(LOG_DIR, 'wireproxy-configtest.log'),
      timeoutMs: 30000,
    });
    if (code !== 0) {
      await fsp.rm(confPath, { force: true }).catch(() => {});
      throw new Error(`wireproxy configtest exited ${code}`);
    }

    return {
      id,
      confPath,
      endpoint,
      createdAt: new Date().toISOString(),
    };
  } finally {
    await fsp.rm(regDir, { recursive: true, force: true }).catch(() => {});
  }
}

async function startPoolReplenisher() {
  if (pool.replenishing) return;
  if (Date.now() < pool.dupPauseUntil) return;
  const targetStandby = Math.max(0, WARP_POOL_SIZE - 1);
  const needsTunnel = () => liveTunnels.find((t) => !t.healthy || !t.proc || !t.proc.alive);
  if (!needsTunnel() && (targetStandby <= 0 || pool.ready.length >= targetStandby)) return;
  pool.replenishing = true;
  let backoffMs = 0;
  const baseBackoffMs = Math.min(15000, WARP_REG_INTERVAL_SEC * 1000);
  let didWork = false;
  try {
    while (
      state.phase === 'running'
      && !state.restarting
      && !state.updating
      && !shuttingDown
      && Date.now() >= pool.dupPauseUntil
    ) {
      const missingTunnel = needsTunnel();
      if (missingTunnel) {
        if (didWork || missingTunnel.index > 0) {
          await sleep(WARP_REG_INTERVAL_SEC * 1000);
        }
        if (
          state.phase !== 'running'
          || state.restarting
          || state.updating
          || shuttingDown
          || Date.now() < pool.dupPauseUntil
        ) {
          break;
        }
        try {
          await activateTunnelSlot(missingTunnel, 'warmup');
          pool.lastRegError = '';
          backoffMs = 0;
          didWork = true;
        } catch (e) {
          pool.lastRegError = e.message;
          backoffMs = backoffMs ? Math.min(300000, backoffMs * 2) : baseBackoffMs;
          log(`tunnel #${missingTunnel.index} warmup failed: ${e.message} (retry in ${Math.round(backoffMs / 1000)}s)`);
          await sleep(backoffMs);
        }
        continue;
      }
      if (pool.ready.length >= targetStandby) break;
      try {
        if (didWork) {
          await sleep(WARP_REG_INTERVAL_SEC * 1000);
        }
        if (
          state.phase !== 'running'
          || state.restarting
          || state.updating
          || shuttingDown
          || Date.now() < pool.dupPauseUntil
        ) {
          break;
        }
        const slot = await registerOneSlot('pool');
        pool.ready.push(slot);
        pool.lastRegError = '';
        backoffMs = 0;
        didWork = true;
        log(`pool slot ready id=${slot.id} endpoint=${slot.endpoint} ready=${pool.ready.length}/${targetStandby}`);
      } catch (e) {
        pool.lastRegError = e.message;
        backoffMs = backoffMs ? Math.min(300000, backoffMs * 2) : baseBackoffMs;
        log(`pool registration failed: ${e.message} (retry in ${Math.round(backoffMs / 1000)}s)`);
        await sleep(backoffMs);
      }
    }
  } finally {
    pool.replenishing = false;
  }
}

function startTunnel(tunnel) {
  try { fs.chmodSync(WIREPROXY_PATH, 0o755); } catch {}
  const wpEnv = {
    ...process.env,
    GOMEMLIMIT: env.WIREPROXY_GOMEMLIMIT || '7MiB',
    GOGC: env.WIREPROXY_GOGC || '60',
    GOMAXPROCS: env.WIREPROXY_GOMAXPROCS || '1',
    GODEBUG: env.WIREPROXY_GODEBUG || 'madvdontneed=1',
  };
  const logName = tunnel.index === 0 ? 'wireproxy.log' : `wireproxy-${tunnel.index}.log`;
  const child = new Child(`wireproxy-${tunnel.index}`, WIREPROXY_PATH, ['-c', tunnel.confPath], {
    logFile: path.join(LOG_DIR, logName),
    cwd: LOG_DIR,
    env: wpEnv,
  });
  tunnel.proc = child;
  if (tunnel.index === 0) state.wireproxy = child;
  child.start();
}

async function stopTunnel(tunnel) {
  const wp = tunnel.proc;
  tunnel.healthy = false;
  if (wp) {
    await wp.stop();
    if (tunnel.proc === wp) tunnel.proc = null;
  }
  if (tunnel.index === 0 && state.wireproxy === wp) {
    state.wireproxy = null;
  }
}

function startWireproxy() {
  startTunnel(liveTunnels[0]);
}

async function stopWireproxy() {
  await Promise.all(liveTunnels.map((t) => stopTunnel(t)));
}

async function probeIpv6(port = EGRESS_PORT) {
  for (const url of EGRESS_IPV6_URLS) {
    try {
      const r = await proxyHttpGet(port, url, 6000);
      const ip = String(r.body || '').trim().split(/\s+/)[0];
      if (r.status === 200 && ip.includes(':') && /^[0-9a-f:]+$/i.test(ip)) {
        if (port === EGRESS_PORT) state.egress.ip6 = ip;
        return ip;
      }
    } catch {}
  }
  if (port === EGRESS_PORT) state.egress.ip6 = '';
  return '';
}

async function verifyEgressForPort(port = EGRESS_PORT, timeoutMs = 30000) {
  const deadline = Date.now() + timeoutMs;
  let last = 'no attempt';
  while (Date.now() < deadline) {
    for (const url of EGRESS_CHECK_URLS) {
      try {
        const r = await proxyHttpGet(port, url, 6000);
        const ip = String(r.body || '').trim().split(/\s+/)[0];
        if (r.status === 200 && /^\d{1,3}(\.\d{1,3}){3}$/.test(ip)) {
          const ip6 = await probeIpv6(port).catch(() => '');
          if (port === EGRESS_PORT) {
            state.egress.ip = ip;
            state.egress.ip6 = ip6;
            state.egress.checkedAt = new Date().toISOString();
          }
          if (WARP_RESOLVE_STRATEGY === 'ipv6' && !ip6) {
            log(`egress port=${port} ipv4=${ip} ok but ipv6 probe failed; tunnel may not route ipv6`);
          }
          return { ok: true, ip, ip6 };
        }
        last = `${url} status=${r.status} body=${String(r.body || '').slice(0, 40)}`;
      } catch (e) {
        last = `${url} ${e.message}`;
      }
    }
    await sleep(1000);
  }
  log(`egress check failed (port=${port}): ${last}`);
  return { ok: false, ip: '', ip6: '' };
}

async function verifyEgress(timeoutMs = 30000) {
  const res = await verifyEgressForPort(EGRESS_PORT, timeoutMs);
  return res.ok;
}

async function activateTunnelSlot(tunnel, reason = 'boot') {
  const maxIpv6Tries = (WARP_RESOLVE_STRATEGY === 'ipv6' && env.WARP_REQUIRE_IPV6 !== '0') ? 2 : 1;
  let next = null;
  let egress = { ok: false, ip: '', ip6: '' };
  let prefix64 = '';
  for (let attempt = 1; attempt <= maxIpv6Tries; attempt++) {
    if (tunnel.slot) {
      const oldSlot = tunnel.slot;
      if (reason !== 'boot' && tunnel.prefix64) {
        recordBurnedPrefix(tunnel.prefix64);
      }
      await fsp.rm(oldSlot.confPath, { force: true }).catch(() => {});
      if (reason !== 'boot' || attempt > 1) pool.burned++;
      tunnel.slot = null;
      tunnel.healthy = false;
      if (tunnel.index === 0) pool.activeSlot = null;
    }
    next = pool.ready.shift();
    if (!next) {
      next = await registerOneSlot('on-demand');
      pool.lastRegError = '';
    }
    const rawConf = await fsp.readFile(next.confPath, 'utf8');
    await fsp.writeFile(tunnel.confPath, rewriteWireproxyBindPort(rawConf, tunnel.port), { mode: 0o600 });
    tunnel.slot = next;
    if (tunnel.index === 0) pool.activeSlot = next;
    await stopTunnel(tunnel);
    await sleep(200);
    startTunnel(tunnel);
    if (!(await waitTcp(tunnel.port, 30000))) {
      throw new Error(`wireproxy-${tunnel.index} did not listen`);
    }
    egress = await verifyEgressForPort(tunnel.port, 30000);
    if (!egress.ok) {
      throw new Error(`egress check failed on wireproxy-${tunnel.index}`);
    }
    prefix64 = ipv6Prefix64(egress.ip6);
    const dup = isPrefixDuplicate(prefix64, tunnel.index);
    if (dup) {
      pool.dupPrefixStreak++;
      log(`tunnel #${tunnel.index} slot=${next.id} duplicate /64 prefix=${prefix64} (streak=${pool.dupPrefixStreak})`);
      if (pool.dupPrefixStreak >= 2 && DUP_PREFIX_PAUSE_SEC > 0) {
        pool.dupPauseUntil = Date.now() + DUP_PREFIX_PAUSE_SEC * 1000;
        log(`duplicate /64 prefix detected (${prefix64}); pausing pool registrations & auto-rotations for ${DUP_PREFIX_PAUSE_SEC}s to save CPU`);
      }
    } else if (prefix64) {
      pool.dupPrefixStreak = 0;
    }
    if (Date.now() < pool.dupPauseUntil) break;
    if (!dup && (egress.ip6 || attempt >= maxIpv6Tries)) break;
    if (attempt >= maxIpv6Tries) break;
    log(`tunnel #${tunnel.index} slot=${next.id} endpoint=${next.endpoint} ipv4=${egress.ip} ${dup ? `dup prefix=${prefix64}` : 'has no ipv6'} (attempt ${attempt}/${maxIpv6Tries}); trying next slot`);
  }
  tunnel.ip = egress.ip;
  tunnel.ip6 = egress.ip6;
  tunnel.prefix64 = prefix64;
  tunnel.healthy = true;
  tunnel.fails = 0;
  if (tunnel.index === 0) {
    state.egress.endpoint = next.endpoint;
    state.egress.slotId = next.id;
    state.egress.ip = egress.ip;
    state.egress.ip6 = egress.ip6;
    state.egress.checkedAt = new Date().toISOString();
  }
  log(`activated tunnel=#${tunnel.index} port=${tunnel.port} slot=${next.id} endpoint=${next.endpoint} reason=${reason} egress=${egress.ip || 'none'} ip6=${egress.ip6 || 'none'} prefix64=${prefix64 || 'none'} ready=${pool.ready.length}`);
  if (state.phase === 'running' && Date.now() >= pool.dupPauseUntil) {
    startPoolReplenisher().catch((e) => log('pool replenisher error:', e.message));
  }
  return next;
}

async function activateNextSlot(reason = 'boot') {
  return activateTunnelSlot(liveTunnels[0], reason);
}

// ---- Asset Snapshot / Lifecycle ------------------------------------------

function dirSnapshot(dir) {
  const out = new Map();
  try {
    for (const f of fs.readdirSync(dir)) {
      if (f.endsWith('.bak') || f.includes('.part-')) continue;
      try {
        const st = fs.statSync(path.join(dir, f));
        out.set(f, `${st.mtimeMs}:${st.size}`);
      } catch {}
    }
  } catch {}
  return out;
}

function snapshotAssets() {
  const m = dirSnapshot(ASSET_DIR);
  for (const [k, v] of dirSnapshot(SCRIPT_DIR)) {
    if (!m.has(k)) m.set(k, v);
  }
  return m;
}

function diffAssets(before, after) {
  const changed = [];
  for (const [name, sig] of after) {
    if (before.get(name) !== sig) changed.push(name);
  }
  return changed;
}

async function prepareAssets(refresh = false) {
  fs.mkdirSync(LOG_DIR, { recursive: true });
  fs.mkdirSync(ASSET_DIR, { recursive: true });
  fs.mkdirSync(WARP_POOL_DIR, { recursive: true });
  const before = snapshotAssets();
  await ensureTemplateAssets(refresh);
  return { changed: diffAssets(before, snapshotAssets()) };
}

async function startAll(carriedAssetChanges = []) {
  if (bootstrapInFlight) return;
  bootstrapInFlight = true;
  let assetChanges = Array.isArray(carriedAssetChanges) ? carriedAssetChanges : [];
  let stage = 'prepare';
  state.lastBootstrapAt = Date.now();
  state.phase = 'starting';
  state.lastError = '';
  try {
    const prepared = await prepareAssets();
    assetChanges = prepared.changed.length ? prepared.changed : carriedAssetChanges;
    state.lastBinaryCheck = new Date().toISOString();
    if (assetChanges.length) {
      state.lastBinaryUpdate = { at: new Date().toISOString(), changed: assetChanges };
      log(`binaries updated: ${assetChanges.join(',')}`);
    }
    stage = 'egress';
    await activateNextSlot('boot');
    stage = 'stop';
    if (state.gateway) {
      await state.gateway.stop();
      state.gateway = null;
    }
    stage = 'start';
    await startGateway();
    stage = 'health';
    const health = await waitGatewayReady(240000);
    if (!health) throw new Error('opencode2api /healthz not ready');
    state.gatewayHealth = health;
    state.gatewayVersion = normalizeGatewayVersion(health.version) || state.gatewayVersion;
    stage = 'probe';
    let bootProbeOk = true;
    if (BOOT_PROBE_TRIES > 0) {
      bootProbeOk = await probeChatWithRecovery('boot');
      if (!bootProbeOk) log('boot probe failed; gateway stays up with probe.ok=false');
    }
    state.phase = 'running';
    log(`running template=${TEMPLATE} node=${NODE_ID} gateway=opencode2api/${state.gatewayVersion} egress=${state.egress.ip || 'none'} ip6=${state.egress.ip6 || 'none'} slot=${pool.activeSlot ? pool.activeSlot.id : 'none'} run=${state.runId}`);
    startPoolReplenisher().catch((e) => log('pool replenisher error:', e.message));
    if (!bootProbeOk) {
      if (state.lastProbe && state.lastProbe.status === 429) {
        maybeAutoRotateOn429('boot-429', state.lastProbe.body);
      }
      startContinuousProbeUntil200('boot-failed').catch((e) => log('probe loop error:', e.message));
    }
  } catch (e) {
    state.phase = 'error';
    state.lastError = e.message;
    log('start failed:', e.message);
    if (!binaryRollbackInFlight && (stage === 'start' || stage === 'health')
      && assetChanges.includes(OPCODE2API_NAME) && rollbackGatewayAsset()) {
      binaryRollbackInFlight = true;
      log('rolled back opencode2api to the previous binary; retrying');
      bootstrapInFlight = false;
      try {
        return await startAll();
      } finally {
        binaryRollbackInFlight = false;
      }
    }
    throw e;
  } finally {
    bootstrapInFlight = false;
  }
}

async function stopAll() {
  state.phase = 'stopped';
  const gw = state.gateway;
  if (gw) {
    await gw.stop();
    if (state.gateway === gw) state.gateway = null;
  }
  await stopWireproxy();
  if (!state.gateway) state.gatewayHealth = null;
}

async function restartAll(carriedAssetChanges) {
  await stopAll();
  await startAll(carriedAssetChanges);
}

let maintenanceInFlight = false;
let reloadInFlight = false;
let restartInFlight = false;
async function reloadBinaries() {
  if (reloadInFlight) return;
  if (state.rotateInFlight) {
    log('binary reload skipped: rotate in progress');
    return;
  }
  reloadInFlight = true;
  try {
    log('binary reload requested');
    binaryRollbackInFlight = false;
    o2aRollbackKeep = false;
    const prepared = await prepareAssets(true);
    await restartAll(prepared.changed);
    log(`binary reload finished: phase=${state.phase} changed=${prepared.changed.join(',') || 'none'}`);
  } catch (e) {
    state.lastError = `binary reload failed: ${e.message}`;
    log(`binary reload failed: ${e.message}`);
    throw e;
  } finally {
    reloadInFlight = false;
  }
}

async function restartGatewayOnly() {
  if (restartInFlight || state.rotateInFlight || bootstrapInFlight || reloadInFlight) return;
  restartInFlight = true;
  try {
    if (state.gateway) await state.gateway.stop();
    await startGateway();
    const health = await waitGatewayReady(240000);
    if (!health) {
      state.phase = 'error';
      state.lastError = 'opencode2api /healthz not ready after watchdog restart';
      log('watchdog restart failed: /healthz not ready; phase=error');
      return;
    }
    state.gatewayHealth = health;
    state.gatewayVersion = normalizeGatewayVersion(health.version) || state.gatewayVersion;
  } finally {
    restartInFlight = false;
  }
}

async function rotate(reason = 'manual') {
  if (state.rotateInFlight) return;
  if (reloadInFlight) {
    log('rotate skipped: binary reload in progress');
    return;
  }
  if (bootstrapInFlight) {
    log('rotate skipped: bootstrap in progress');
    return;
  }
  state.rotateInFlight = true;
  try {
    log(`rotate start reason=${reason} (swapping WARP pool slot + restarting opencode2api)`);
    await activateNextSlot(reason);
    if (state.gateway) await state.gateway.stop();
    await startGateway();
    const health = await waitGatewayReady(240000);
    if (!health) throw new Error('opencode2api /healthz not ready after rotate');
    state.gatewayHealth = health;
    state.gatewayVersion = normalizeGatewayVersion(health.version) || state.gatewayVersion;
    log(`rotate done reason=${reason} slot=${pool.activeSlot ? pool.activeSlot.id : 'none'} egress=${state.egress.ip || 'none'}`);
    if (!(await probeChatWithRecovery('rotate'))) {
      state.lastError = 'chat probe after rotate failed';
      log('rotate: chat probe after rotate failed; launching continuous probe');
      startContinuousProbeUntil200('rotate-429').catch((e) => log('probe loop error:', e.message));
    } else {
      state.lastError = '';
    }
  } catch (e) {
    state.lastError = e.message;
    log('rotate failed:', e.message);
  } finally {
    state.rotateInFlight = false;
  }
}

let watchdogTimer = null;
let watchdogInFlight = false;
let gwFails = 0;
let wpFails = 0;
let lastTelemetryKey = '';

const DATA_PLANE_429_BODY_RE = /FreeUsageLimitError|free_tier_lane_paused|free_tier_ip_blocked|warp_unavailable|warp_429_exhausted|upstream stream failed|"status"\s*:\s*429|rate[_\s-]?limit|usage\s+limit|too\s+many\s+requests/i;
const DATA_PLANE_503_BODY_RE = /free_tier_lane_paused|free_tier_ip_blocked|proxy_error|warp_unavailable|warp_429_exhausted|FreeUsageLimitError|all upstream attempts failed|upstream SSE stream failed/i;

function maybeAutoRotateOn429(source, detail = '') {
  if (ROTATE_429_COOLDOWN_SEC <= 0) return false;
  if (state.phase !== 'running') return false;
  if (pool.dupPauseUntil > Date.now()) return false;
  if (state.rotateInFlight || bootstrapInFlight || reloadInFlight || restartInFlight || state.restarting || state.updating) {
    return false;
  }
  if (state.lastAutoRotateAt > 0 && (Date.now() - state.lastAutoRotateAt) < ROTATE_429_COOLDOWN_SEC * 1000) {
    return false;
  }
  state.lastAutoRotateAt = Date.now();
  log(`[429] auto-rotate triggered by ${source}: swapping to next WARP pool slot`);
  rotate('auto-429:' + source).catch((e) => log('auto-rotate error:', e.message));
  return true;
}

function noteObserved429(source, detail = '') {
  state.observed429 = (Number(state.observed429) || 0) + 1;
  state.lastObserved429At = new Date().toISOString();
  for (const t of liveTunnels) {
    if (t.prefix64) recordBurnedPrefix(t.prefix64);
  }
  const activePfx = ipv6Prefix64(state.egress.ip6);
  if (activePfx) recordBurnedPrefix(activePfx);
  const suffix = detail ? ` (${String(detail).slice(0, 160)})` : '';
  log(`[429] source=${source}${suffix} total=${state.observed429}`);
  refreshGatewayHealthAsync();
  if (source === 'gateway-log' || source === 'data-plane' || source === 'data-plane-sse' || source === 'data-plane-503' || source === 'probe-503') {
    const probeStatus = source === 'probe-503' ? 503 : 429;
    recordProbe(source, probeStatus, false, { body: detail || String(probeStatus) });
    maybeAutoRotateOn429(source, detail);
    startContinuousProbeUntil200(source).catch((e) => log('probe loop error:', e.message));
  }
}

const GW_LOG_429_RE = /status=429|"status"\s*:\s*429|FreeUsageLimitError|warp_429_exhausted|warp_unavailable|free_tier_ip_blocked|free_tier_lane_paused|anonymous_breaker_open/i;
let gwLogTailTimer = null;
let gwLogOffset = 0;
let gwLogRemainder = '';

function pollGatewayLogOnce() {
  let fd = -1;
  try {
    const st = fs.statSync(OPCODE2API_LOG);
    if (!st.isFile()) return;
    if (st.size < gwLogOffset) {
      gwLogOffset = 0;
      gwLogRemainder = '';
    }
    if (st.size === gwLogOffset) return;
    const toRead = Math.min(16384, st.size - gwLogOffset);
    const buf = Buffer.allocUnsafe(toRead);
    fd = fs.openSync(OPCODE2API_LOG, 'r');
    const n = fs.readSync(fd, buf, 0, toRead, gwLogOffset);
    gwLogOffset += n;
    if (n <= 0) return;
    const combined = gwLogRemainder + buf.toString('utf8', 0, n);
    const parts = combined.split(/\r?\n/);
    gwLogRemainder = parts.pop() || '';
    if (gwLogRemainder.length > 16384) {
      gwLogRemainder = gwLogRemainder.slice(-16384);
    }
    for (const line of parts) {
      if (line && GW_LOG_429_RE.test(line)) {
        noteObserved429('gateway-log', line.slice(0, 160));
      }
    }
  } catch {
  } finally {
    if (fd >= 0) {
      try { fs.closeSync(fd); } catch {}
    }
  }
}

function startGatewayLogTailer() {
  if (gwLogTailTimer) return;
  try {
    const st = fs.statSync(OPCODE2API_LOG);
    if (st.isFile()) gwLogOffset = st.size;
  } catch {}
  gwLogTailTimer = setInterval(pollGatewayLogOnce, 1000);
  if (gwLogTailTimer.unref) gwLogTailTimer.unref();
}

function buildStatsSummary(gatewayHealthJson) {
  const gw = gatewayHealthJson && typeof gatewayHealthJson === 'object' ? gatewayHealthJson : null;
  const gatewayStats = gw && gw.stats && typeof gw.stats === 'object' ? gw.stats : null;
  const up = (gatewayStats && gatewayStats.upstream && typeof gatewayStats.upstream === 'object') ? gatewayStats.upstream : {};
  const cl = (gatewayStats && gatewayStats.client && typeof gatewayStats.client === 'object') ? gatewayStats.client : {};
  const ex = (gatewayStats && gatewayStats.exits && typeof gatewayStats.exits === 'object') ? gatewayStats.exits : {};
  const ln = (gatewayStats && gatewayStats.lane && typeof gatewayStats.lane === 'object') ? gatewayStats.lane : {};
  const dp = state.dataPlane || { total: 0, ok: 0, s429: 0, s403: 0, s503: 0, s5xx: 0, lastError: null };
  const probe429Active = !!(state.lastProbe && !state.lastProbe.ok && state.lastProbe.status === 429);
  let outGatewayStats = gatewayStats;
  if (probe429Active && gatewayStats) {
    outGatewayStats = {
      ...gatewayStats,
      lane: {
        ...(gatewayStats.lane && typeof gatewayStats.lane === 'object' ? gatewayStats.lane : {}),
        paused: true,
      },
    };
  }
  return {
    up429: Math.max(Number(up.up429 || 0), Number(state.observed429 || 0)),
    up403: Number(up.up403 || 0),
    up403_abuse: Number(up.up403_abuse || 0),
    up503: Number(up.up503 || 0),
    up_other: Number(up.up_other || 0),
    transport_errors: Number(up.transport_errors || 0),
    upstream_total: Number(up.total || 0),
    upstream_success: Number(up.success || 0),
    upstream_failed: Number(up.failed || 0),
    client_429: gatewayStats ? Number(cl.client_429 || 0) : Number(dp.s429 || 0),
    client_403: gatewayStats ? Number(cl.client_403 || 0) : Number(dp.s403 || 0),
    client_503: gatewayStats ? Number(cl.client_503 || 0) : Number(dp.s503 || 0),
    last_up429_at: String(up.last_up429_at || state.lastObserved429At || ''),
    last_up403_abuse_at: String(up.last_up403_abuse_at || ''),
    last_up503_at: String(up.last_up503_at || ''),
    anonymous_total: Number(ex.anonymous_total || 0),
    anonymous_blocked: Number(ex.anonymous_blocked || 0),
    warp_active: pool.activeSlot ? 1 : 0,
    warp_standby: pool.ready.length,
    warp_cooling: pool.burned,
    lane_paused: !!ln.paused || probe429Active,
    lane_paused_for_seconds: Number(ln.paused_for_seconds || 0),
    lane_strikes: Number(ln.strikes || 0),
    data_plane: {
      total: dp.total,
      ok: dp.ok,
      s429: dp.s429,
      s403: dp.s403,
      s503: dp.s503,
      s5xx: dp.s5xx,
      last: state.lastDataPlane || null,
      lastError: dp.lastError || null,
    },
    gateway: outGatewayStats,
    up429_source: 'gateway_attempt',
    upstream_observed: !!gatewayStats,
  };
}

function readTailLines(file, tail) {
  try {
    const st = fs.statSync(file);
    if (!st.isFile() || st.size <= 0) return [];
    const keep = Math.min(st.size, 64 * 1024);
    const fd = fs.openSync(file, 'r');
    const buf = Buffer.alloc(keep);
    try { fs.readSync(fd, buf, 0, keep, st.size - keep); } finally { fs.closeSync(fd); }
    const lines = buf.toString('utf8').split(/\r?\n/).filter(Boolean);
    return lines.slice(-tail).map(redact);
  } catch {
    return [];
  }
}

let heartbeatTimer = null;
let lastHeartbeatAt = 0;
async function heartbeatLine() {
  const now = Date.now();
  lastHeartbeatAt = now;
  const up = Math.round((now - state.startedAt) / 1000);
  const st = buildStatsSummary(state.gatewayHealth);
  const issues = (state.gatewayHealth && Array.isArray(state.gatewayHealth.issues))
    ? state.gatewayHealth.issues.length
    : 0;
  log(`heartbeat phase=${state.phase} up=${up}s gateway=${state.gatewayVersion || 'opencode2api'} `
    + `egress=${state.egress.ip || 'none'} slot=${pool.activeSlot ? pool.activeSlot.id : 'none'} `
    + `pool=${pool.ready.length}/${Math.max(0, WARP_POOL_SIZE - 1)} burned=${pool.burned} `
    + `upTotal=${st.upstream_total} upOk=${st.upstream_success} `
    + `up429=${st.up429} up503=${st.up503} client429=${st.client_429} `
    + `lanePaused=${st.lane_paused} issues=${issues} run=${state.runId || 'none'}`);
}

function startHeartbeat() {
  if (heartbeatTimer || HEARTBEAT_SEC <= 0) return;
  heartbeatLine().catch(() => {});
  heartbeatTimer = setInterval(() => {
    if (Date.now() - lastHeartbeatAt < HEARTBEAT_SEC * 1000) return;
    heartbeatLine().catch(() => {});
  }, Math.min(60000, HEARTBEAT_SEC * 1000));
  if (heartbeatTimer.unref) heartbeatTimer.unref();
}

function startWatchdog() {
  if (watchdogTimer) return;
  watchdogTimer = setInterval(async () => {
    if (watchdogInFlight || state.rotateInFlight || bootstrapInFlight || reloadInFlight || restartInFlight) return;
    watchdogInFlight = true;
    try {
      if (state.phase === 'error' && Date.now() - state.lastBootstrapAt > 60000) {
        log('watchdog: retrying bootstrap after error');
        startAll().catch((e) => log('retry failed:', e.message));
        return;
      }
      if (state.phase !== 'running') return;

      let anyTunnelMissing = false;
      for (const t of liveTunnels) {
        if (t.index > 0 && !t.slot) continue;
        if (!t.proc || !t.proc.alive) {
          anyTunnelMissing = true;
          t.fails = (t.fails || 0) + 1;
          log(`watchdog: wireproxy-${t.index} missing ${t.fails}/3`);
          if (t.fails >= 3) {
            t.fails = 0;
            if (fs.existsSync(t.confPath)) {
              await stopTunnel(t);
              startTunnel(t);
              if (!(await waitTcp(t.port, 15000))) {
                await activateTunnelSlot(t, 'watchdog-wireproxy');
              } else {
                t.healthy = true;
              }
            } else {
              await activateTunnelSlot(t, 'watchdog-wireproxy');
            }
          }
        } else {
          t.fails = 0;
        }
      }
      if (anyTunnelMissing) return;

      if (!state.gateway || !state.gateway.alive) {
        gwFails++;
        log(`watchdog: gateway process missing ${gwFails}/3`);
        if (gwFails >= 3) {
          gwFails = 0;
          await restartGatewayOnly();
        }
        return;
      }

      const h = await gatewayHealth();
      if (!h || h.status !== 200) {
        gwFails++;
        log(`watchdog: gateway /healthz fail ${gwFails}/3`);
        if (gwFails >= 3) {
          gwFails = 0;
          await restartGatewayOnly();
        }
      } else {
        gwFails = 0;
        state.gatewayHealth = h.json || { status: 'ready' };
        state.gatewayVersion = normalizeGatewayVersion(h.json && h.json.version) || state.gatewayVersion;
        const st = buildStatsSummary(state.gatewayHealth);
        const key = `${state.runId}:${st.up429}:${st.up403_abuse}:${st.up503}:${st.client_429}:${st.lane_paused}:${st.anonymous_blocked}`;
        if (key !== lastTelemetryKey) {
          const hadPrev = lastTelemetryKey.startsWith(`${state.runId}:`);
          lastTelemetryKey = key;
          if (hadPrev && (st.up429 > 0 || st.up403_abuse > 0 || st.up503 > 0 || st.lane_paused || st.anonymous_blocked > 0)) {
            log(`gateway telemetry: up429=${st.up429} up403Abuse=${st.up403_abuse} up503=${st.up503} `
              + `client429=${st.client_429} blocked=${st.anonymous_blocked} `
              + `pool=${pool.ready.length}/${Math.max(0, WARP_POOL_SIZE - 1)} lanePaused=${st.lane_paused}`);
          }
        }
      }

      const needsWarmup = liveTunnels.some((t) => !t.healthy || !t.proc || !t.proc.alive);
      if (!pool.replenishing && Date.now() >= pool.dupPauseUntil && (needsWarmup || pool.ready.length < Math.max(0, WARP_POOL_SIZE - 1))) {
        startPoolReplenisher().catch((e) => log('pool replenisher error:', e.message));
      }

      if (state.phase === 'running'
        && !probeLoopActive && !probeInFlight
        && !state.rotateInFlight && !bootstrapInFlight && !reloadInFlight && !restartInFlight) {
        if (state.lastProbe && !state.lastProbe.ok) {
          startContinuousProbeUntil200('watchdog-safety').catch((e) => log('probe loop error:', e.message));
        } else if (PROBE_CHAT_INTERVAL_SEC > 0
          && Date.now() - (state.lastProbeAt || state.startedAtGateway || state.startedAt) >= PROBE_CHAT_INTERVAL_SEC * 1000) {
          probeChatWithRecovery('periodic').catch((e) => log('probe (periodic) error:', e.message));
        }
      }
    } finally {
      watchdogInFlight = false;
    }
  }, 15000);
}

function json(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
  res.end(body);
}

function authOk(req) {
  if (!NODE_TOKEN) return false;
  const h = String(req.headers['authorization'] || '');
  const t = String(req.headers['x-zen-node-token'] || '');
  const got = h.toLowerCase().startsWith('bearer ') ? h.slice(7).trim() : t;
  const a = Buffer.from(got);
  const b = Buffer.from(NODE_TOKEN);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function readJson(req, limit = 65536) {
  return new Promise((resolve) => {
    let data = '';
    let n = 0;
    req.on('data', (c) => {
      n += c.length;
      if (n > limit) {
        req.destroy();
        resolve(null);
        return;
      }
      data += c;
    });
    req.on('end', () => {
      try { resolve(data ? JSON.parse(data) : {}); } catch { resolve(null); }
    });
    req.on('error', () => resolve(null));
  });
}

function manifest() {
  return {
    apiVersion: '1',
    kind: 'zen-node',
    nodeId: NODE_ID,
    templateType: TEMPLATE,
    version: VERSION,
    publicUrl: PUBLIC_URL,
    capabilities: ['start', 'stop', 'restart', 'rotate', 'reload', 'logs', 'update', 'rollback'],
    update: { protocol: '1', maxBytes: UPDATE_MAX_BYTES, restartModes: ['exec', 'exit', 'crash'] },
    healthPath: '/health',
    dataPath: '/v1',
    engine: 'opencode2api',
    gatewayVersion: state.gatewayVersion || OPCODE2API_VERSION,
    anonymous: true,
    warp: 'pool',
    pool: poolSummary(),
    probe: state.lastProbe || null,
    probeChatIntervalSec: PROBE_CHAT_INTERVAL_SEC,
    egressProbeIntervalSec: PROBE_INTERVAL_SEC,
  };
}

function readRssBytes(pid) {
  try {
    const statm = fs.readFileSync(`/proc/${pid}/statm`, 'utf8').trim().split(/\s+/);
    return Number(statm[1]) * 4096;
  } catch {
    return 0;
  }
}

function procSelfInfo() {
  const out = {};
  try {
    const s = fs.readFileSync('/proc/self/status', 'utf8');
    for (const line of s.split('\n')) {
      const m = line.match(/^(VmRSS|VmHWM|VmSize|RssAnon|RssFile|RssShmem|Threads):\s+(\d+)(?:\s+kB)?/);
      if (m) out[m[1]] = Number(m[2]) * (m[1] === 'Threads' ? 1 : 1024);
    }
  } catch {}
  try {
    const s = fs.readFileSync('/proc/self/smaps_rollup', 'utf8');
    for (const line of s.split('\n')) {
      const m = line.match(/^(Rss|Pss|Shared_Clean|Shared_Dirty|Private_Clean|Private_Dirty|Anonymous|Swap):\s+(\d+)\s+kB/);
      if (m) out[m[1]] = Number(m[2]) * 1024;
    }
  } catch {}
  try {
    for (const sp of require('v8').getHeapSpaceStatistics()) {
      if (sp.space_name === 'code_space') out.CodeSpace = sp.space_size;
    }
  } catch {}
  return out;
}

function memInfo() {
  const mu = process.memoryUsage();
  const children = {};
  if (state.gateway && state.gateway.proc && state.gateway.proc.pid) {
    children.gateway = readRssBytes(state.gateway.proc.pid);
  }
  for (const t of liveTunnels) {
    if (t.proc && t.proc.proc && t.proc.proc.pid) {
      children[`wireproxy-${t.index}`] = readRssBytes(t.proc.proc.pid);
    }
  }
  return {
    rssBytes: mu.rss,
    heapUsedBytes: mu.heapUsed,
    heapTotalBytes: mu.heapTotal,
    externalBytes: mu.external,
    node: process.version,
    proc: procSelfInfo(),
    children,
  };
}

async function status() {
  const h = await gatewayHealth().catch(() => null);
  const gateway = h && h.status === 200 ? h.json : null;
  if (gateway) state.gatewayHealth = gateway;
  return {
    state: state.phase,
    pid: state.gateway ? state.gateway.pid : 0,
    wireproxyPid: state.wireproxy ? state.wireproxy.pid : 0,
    uptimeSec: Math.round((Date.now() - state.startedAt) / 1000),
    runId: state.runId || '',
    egressIp: state.egress.ip || '',
    egressIp6: state.egress.ip6 || '',
    egress: {
      source: 'wireproxy',
      endpoint: state.egress.endpoint || '',
      slotId: state.egress.slotId || '',
      port: EGRESS_PORT,
      checkedAt: state.egress.checkedAt || '',
    },
    pool: poolSummary(),
    templateType: TEMPLATE,
    version: VERSION,
    engine: 'opencode2api',
    gatewayVersion: state.gatewayVersion || '',
    lastError: state.lastError,
    issues: (gateway && Array.isArray(gateway.issues)) ? gateway.issues : [],
    lastDataPlane: state.lastDataPlane || null,
    logs: {
      lastSweepAt: lastLogSweepAt ? new Date(lastLogSweepAt).toISOString() : '',
      sweepIntervalSec: LOG_SWEEP_INTERVAL_SEC,
      childMaxMB: LOG_CHILD_MAX_MB,
      maxAgeDays: LOG_MAX_AGE_DAYS,
    },
    mem: memInfo(),
    gateway,
    stats: buildStatsSummary(gateway),
    config: {
      file: ENV_FILE ? ENV_FILE.file : '',
      keys: ENV_FILE ? ENV_FILE.keys : [],
      configEnvExists: fs.existsSync(path.join(LOG_DIR, 'config.env')),
      gatewayConfig: OPCODE2API_CONFIG,
      wireproxyConfig: WIREPROXY_CONF,
    },
    update: state.lastBinaryUpdate || null,
    lastBinaryCheck: state.lastBinaryCheck || null,
    binaries: await opencode2apiAssetState(),
    probe: state.lastProbe || null,
  };
}

async function handleControl(req, res, u) {
  if (!authOk(req)) {
    json(res, 401, { error: 'unauthorized' });
    return;
  }
  const p = u.pathname.slice('/_zen/node/v1'.length) || '/';
  try {
    if (state.updating && req.method === 'POST' && p !== '/update') {
      return json(res, 409, { error: 'update in progress' });
    }
    if (req.method === 'GET' && p === '/manifest') return json(res, 200, manifest());
    if (req.method === 'GET' && p === '/status') return json(res, 200, await status());
    if (req.method === 'POST' && p === '/reload') {
      if (maintenanceInFlight || bootstrapInFlight || reloadInFlight || restartInFlight || state.rotateInFlight) {
        return json(res, 409, { error: 'busy' });
      }
      reloadBinaries().catch((e) => log('reload error:', e.message));
      return json(res, 202, {
        ok: true,
        note: 'checking the release for newer binaries; see /status update and binaries',
      });
    }
    if (req.method === 'GET' && p === '/logs') {
      const tail = Math.min(1000, Math.max(1, Number(u.searchParams.get('tail') || 200)));
      const source = String(u.searchParams.get('source') || 'node').toLowerCase();
      if (source === 'gateway') {
        return json(res, 200, { source, lines: readTailLines(OPCODE2API_LOG, tail) });
      }
      if (source === 'gateway-stdio') {
        return json(res, 200, { source, lines: readTailLines(OPCODE2API_STDOUT_LOG, tail) });
      }
      if (source === 'wireproxy') {
        return json(res, 200, { source, lines: readTailLines(path.join(LOG_DIR, 'wireproxy.log'), tail) });
      }
      return json(res, 200, { source: 'node', lines: ring.slice(-tail) });
    }
    if (req.method === 'POST' && p === '/start') {
      if (maintenanceInFlight || bootstrapInFlight || reloadInFlight || restartInFlight || state.rotateInFlight
        || state.phase === 'running' || state.phase === 'starting') {
        return json(res, 409, { error: 'already running' });
      }
      maintenanceInFlight = true;
      startAll()
        .catch((e) => log('start error:', e.message))
        .finally(() => { maintenanceInFlight = false; });
      return json(res, 202, { ok: true });
    }
    if (req.method === 'POST' && p === '/stop') {
      if (maintenanceInFlight || bootstrapInFlight || reloadInFlight || restartInFlight || state.rotateInFlight) {
        return json(res, 409, { error: 'busy' });
      }
      maintenanceInFlight = true;
      stopAll()
        .catch((e) => log('stop error:', e.message))
        .finally(() => { maintenanceInFlight = false; });
      return json(res, 202, { ok: true });
    }
    if (req.method === 'POST' && p === '/restart') {
      if (maintenanceInFlight || bootstrapInFlight || state.rotateInFlight || reloadInFlight || restartInFlight) {
        return json(res, 409, { error: 'busy' });
      }
      maintenanceInFlight = true;
      restartAll()
        .catch((e) => log('restart error:', e.message))
        .finally(() => { maintenanceInFlight = false; });
      return json(res, 202, { ok: true });
    }
    if (req.method === 'POST' && p === '/rotate') {
      if (maintenanceInFlight || bootstrapInFlight || state.rotateInFlight || reloadInFlight || restartInFlight) {
        return json(res, 409, { error: 'busy' });
      }
      maintenanceInFlight = true;
      rotate('manual')
        .catch((e) => log('rotate error:', e.message))
        .finally(() => { maintenanceInFlight = false; });
      return json(res, 202, { ok: true });
    }
    if (req.method === 'POST' && p === '/update') return handleUpdate(req, res);
    if (req.method === 'POST' && p === '/rollback') return handleRollback(req, res);
    if (req.method === 'POST' && p === '/apply') {
      const body = await readJson(req);
      if (!body || typeof body !== 'object') return json(res, 400, { error: 'bad json' });
      if (body.PROBE_INTERVAL_SEC != null) PROBE_INTERVAL_SEC = Math.max(30, Number(body.PROBE_INTERVAL_SEC) || 300);
      if (body.PROBE_CHAT_INTERVAL_SEC != null) PROBE_CHAT_INTERVAL_SEC = Math.max(0, Number(body.PROBE_CHAT_INTERVAL_SEC) || 0);
      if (body.BOOT_PROBE_TRIES != null) BOOT_PROBE_TRIES = Math.max(0, Number(body.BOOT_PROBE_TRIES) || 0);
      return json(res, 202, {
        ok: true,
        probeIntervalSec: PROBE_INTERVAL_SEC,
        probeChatIntervalSec: PROBE_CHAT_INTERVAL_SEC,
        bootProbeTries: BOOT_PROBE_TRIES,
      });
    }
    json(res, 404, { error: 'not found' });
  } catch (e) {
    json(res, 500, { error: e.message });
  }
}

function proxyToGateway(req, res, timeoutMs) {
  if (!state.gateway || !state.gateway.alive) {
    json(res, 503, { status: 'starting', error: 'gateway not ready' });
    return;
  }
  const startedAt = Date.now();
  const headers = { ...req.headers };
  for (const h of ['connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer', 'transfer-encoding', 'upgrade']) {
    delete headers[h];
  }
  headers.host = `127.0.0.1:${ZEN_PORT}`;
  headers.authorization = `Bearer ${LOCAL_KEY}`;
  delete headers['x-api-key'];
  const p = http.request({
    host: '127.0.0.1',
    port: ZEN_PORT,
    method: req.method,
    path: req.url,
    headers,
  }, (pr) => {
    const code = pr.statusCode || 502;
    const ms = Date.now() - startedAt;
    const outHeaders = { ...pr.headers };
    for (const h of ['connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer', 'transfer-encoding', 'upgrade']) {
      delete outHeaders[h];
    }
    const isDataPlane = req.url === '/v1' || String(req.url || '').startsWith('/v1/');
    if (isDataPlane) {
      const dp = state.dataPlane;
      dp.total++;
      if (code >= 200 && code < 300) dp.ok++;
      else {
        if (code === 429) dp.s429++;
        else if (code === 403) dp.s403++;
        else if (code === 503) dp.s503++;
        else if (code >= 500) dp.s5xx++;
      }
      const ev = { at: new Date().toISOString(), method: req.method, path: req.url, status: code, ms };
      state.lastDataPlane = ev;
      if (code >= 400) {
        dp.lastError = ev;
        log(`data-plane ${req.method} ${req.url} -> ${code} (${ms}ms)`);
      }
      const st = buildStatsSummary(state.gatewayHealth);
      const is2xx = code >= 200 && code < 300;
      const isErr = code >= 400;
      outHeaders['x-zen-template'] = TEMPLATE;
      outHeaders['x-zen-quota-exhausted'] = (!is2xx && (code === 429 || (isErr && st.lane_paused))) ? '1' : '0';
      outHeaders['x-zen-lane-paused'] = (!is2xx && isErr && st.lane_paused) ? '1' : '0';
      outHeaders['x-zen-up429'] = String(st.up429);
      outHeaders['x-zen-pool-ready'] = String(pool.ready.length);
      if (state.egress.ip) outHeaders['x-zen-egress'] = state.egress.ip;

      if (code === 429) {
        noteObserved429('data-plane', `${req.method} ${req.url}`);
      } else if (code === 403 || code === 503) {
        refreshGatewayHealthAsync();
      }
      if (code === 200 || code === 503 || code === 502) {
        let sniffed429 = false;
        let tail = '';
        pr.on('data', (chunk) => {
          if (sniffed429) return;
          const text = typeof chunk === 'string' ? chunk : chunk.toString('utf8');
          const windowStr = tail + text;
          tail = windowStr.slice(-256);
          if (code === 200 && DATA_PLANE_429_BODY_RE.test(windowStr)) {
            sniffed429 = true;
            state.dataPlane.s429++;
            state.dataPlane.lastError = { at: new Date().toISOString(), method: req.method, path: req.url, status: 429, ms: Date.now() - startedAt };
            noteObserved429('data-plane-sse', windowStr.slice(0, 160));
          } else if ((code === 503 || code === 502) && DATA_PLANE_503_BODY_RE.test(windowStr)) {
            sniffed429 = true;
            noteObserved429('data-plane-503', windowStr.slice(0, 160));
          }
        });
      }
    }
    res.writeHead(code, outHeaders);
    pr.pipe(res);
  });
  p.on('error', (err) => {
    if (!res.headersSent) json(res, 502, { error: 'bad gateway', detail: err.message });
    else res.destroy();
  });
  if (timeoutMs > 0) p.setTimeout(timeoutMs, () => p.destroy(new Error('upstream timeout')));
  res.on('close', () => {
    if (!res.writableEnded) p.destroy();
  });
  req.pipe(p);
}

function statusPage(req, res) {
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' });
  res.end(`<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>zen-node ${TEMPLATE}</title>
<style>
body{font-family:system-ui,-apple-system,Segoe UI,sans-serif;background:#0b0d10;color:#e6edf3;margin:0;padding:32px}
main{max-width:780px;margin:0 auto}h1{font-size:22px;margin:0 0 8px}
p{color:#8b949e;margin:0 0 20px}code{color:#7ee787}code.warn{color:#f0883e}code.bad{color:#ff7b72}
.row{display:flex;gap:12px;flex-wrap:wrap;padding:10px 0;border-bottom:1px solid #1e242b}
.k{color:#8b949e;min-width:150px}
</style></head><body><main>
<h1>zen-node · ${TEMPLATE}</h1>
<p>node <code>${NODE_ID}</code> · version <code>${VERSION}</code></p>
<div id="s">loading…</div>
<script>
const esc=s=>String(s==null?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const row=(k,v,cls)=>'<div class="row"><span class="k">'+esc(k)+'</span><code'+(cls?' class="'+cls+'"':'')+'>'+esc(v)+'</code></div>';
async function tick(){
  const el=document.getElementById('s');
  try{
    const h=await fetch('/health',{cache:'no-store'});
    const j=await h.json().catch(()=>({}));
    const st=j.stats||{};
    const gw=(j.gateway&&j.gateway.healthz)||{};
    const pl=j.pool||{};
    const dp=j.lastDataPlane||null;
    const issues=Array.isArray(j.issues)?j.issues:[];
    const has429=(st.up429||0)>0||(st.client_429||0)>0||(st.up403_abuse||0)>0;
    el.innerHTML=
      row('health',h.status+' '+(j.status||''),h.status===200?'':'bad')+
      row('run_id',j.run_id||'')+
      row('egress',(j.egress_ip||'none')+(j.egress_ip6?' / '+j.egress_ip6:''))+
      row('warp_pool','active='+(pl.activeSlot||'none')+' ('+(pl.activeEndpoint||'')+') ready='+(pl.ready||0)+'/'+(pl.targetSize?pl.targetSize-1:0)+' burned='+(pl.burned||0)+(pl.replenishing?' replenishing':''),(pl.lastRegError?'warn':''))+
      row('gateway',((j.gateway&&j.gateway.version)||'')+(gw.models?' (models '+gw.models.exposed+'/'+gw.models.total+')':''))+
      row('upstream','total='+(st.upstream_total||0)+' ok='+(st.upstream_success||0)+' fail='+(st.upstream_failed||0))+
      row('429 / abuse / 503','up429='+(st.up429||0)+' up403_abuse='+(st.up403_abuse||0)+' up503='+(st.up503||0)+' client_429='+(st.client_429||0),has429?'bad':'')+
      row('last_429 / lane','last_429='+(st.last_up429_at||'never')+' · lane_paused='+(st.lane_paused?'YES ('+(st.lane_paused_for_seconds||0)+'s)':'no')+' · blocked='+(st.anonymous_blocked||0),(st.lane_paused||(st.anonymous_blocked||0)>0)?'bad':'')+
      row('issues',issues.length?issues.join('; '):'none',issues.length?'warn':'')+
      row('probe',j.probe?((j.probe.ok?'ok':'fail')+' http='+j.probe.status+' '+j.probe.latencyMs+'ms @ '+j.probe.at):'n/a',(j.probe&&!j.probe.ok)?'warn':'')+
      row('last_v1',dp?(dp.method+' '+dp.path+' -> '+dp.status+' ('+dp.ms+'ms) @ '+dp.at):'none',(dp&&dp.status>=400)?'bad':'')+
      row('uptime',(j.uptime_sec||0)+'s');
  }catch(e){el.textContent='health unavailable: '+e.message;}
}
tick();setInterval(tick,5000);
</script>
</main></body></html>`);
}

async function healthHandler(req, res) {
  const h = await gatewayHealth().catch(() => null);
  const alive = !!(state.gateway && state.gateway.alive && state.wireproxy && state.wireproxy.alive);
  const ready = !!(alive && h && h.status === 200);
  const gwJson = h && h.status === 200 ? h.json : null;
  if (gwJson) state.gatewayHealth = gwJson;
  const probe429Active = !!(state.lastProbe && !state.lastProbe.ok && state.lastProbe.status === 429);
  const issues = (gwJson && Array.isArray(gwJson.issues)) ? [...gwJson.issues] : [];
  if (probe429Active) {
    issues.push('probe 429: node marked not-active until probe succeeds');
  }
  const body = {
    ok: ready,
    status: ready ? 'ready' : (state.phase === 'running' ? 'starting' : state.phase),
    ready,
    run_id: state.runId || '',
    egress_ip: state.egress.ip || null,
    egress_ip6: state.egress.ip6 || null,
    egress: {
      source: 'wireproxy',
      endpoint: state.egress.endpoint || '',
      slotId: state.egress.slotId || '',
      port: EGRESS_PORT,
    },
    pool: poolSummary(),
    mem: memInfo(),
    gateway: {
      name: 'opencode2api',
      version: state.gatewayVersion || OPCODE2API_VERSION,
      healthz: h ? h.json : null,
    },
    issues,
    lastDataPlane: state.lastDataPlane || null,
    probe: state.lastProbe || null,
    uptime_sec: Math.round((Date.now() - state.startedAt) / 1000),
    template: TEMPLATE,
    templateType: TEMPLATE,
    version: VERSION,
    stats: buildStatsSummary(gwJson),
  };
  json(res, ready ? 200 : 503, body);
}

const server = http.createServer((req, res) => {
  learnHost(req);
  let u;
  try { u = new URL(req.url, 'http://localhost'); } catch { json(res, 400, { error: 'bad url' }); return; }
  if (u.pathname === '/healthz') {
    json(res, 200, { ok: true, state: state.phase, version: VERSION });
    return;
  }
  if (u.pathname.startsWith('/_zen/node/v1/')) {
    handleControl(req, res, u);
    return;
  }
  if (u.pathname === '/') {
    statusPage(req, res);
    return;
  }
  if (u.pathname === '/health') {
    healthHandler(req, res).catch((e) => {
      if (!res.headersSent) json(res, 503, { ok: false, error: e.message });
      else res.destroy();
    });
    return;
  }
  if (u.pathname === '/v1' || u.pathname.startsWith('/v1/')) {
    proxyToGateway(req, res, 0);
    return;
  }
  json(res, 404, { error: 'not found' });
});
server.requestTimeout = 0;
server.headersTimeout = 65000;
server.keepAliveTimeout = 65000;

const EXIT_STATE_FILE = path.join(LOG_DIR, 'last-exit.json');
let shuttingDown = false;

function recordExit(signal, code) {
  try {
    fs.mkdirSync(LOG_DIR, { recursive: true });
    fs.writeFileSync(EXIT_STATE_FILE, JSON.stringify({
      signal: signal || '',
      code: code == null ? null : code,
      at: new Date().toISOString(),
      uptimeSec: Math.round((Date.now() - state.startedAt) / 1000),
      phase: state.phase,
      egress: state.egress.ip || '',
    }, null, 2));
  } catch {}
}

function reportPreviousExit() {
  try {
    const prev = JSON.parse(fs.readFileSync(EXIT_STATE_FILE, 'utf8'));
    if (!prev || !prev.at) return;
    const how = prev.signal ? `signal=${prev.signal}` : `code=${prev.code}`;
    log(`previous exit: ${how} at ${prev.at} after ${prev.uptimeSec}s (phase=${prev.phase} egress=${prev.egress || 'none'})`);
  } catch {}
}

async function shutdown(signal) {
  if (shuttingDown) {
    log(`${signal} received while already shutting down`);
    return;
  }
  shuttingDown = true;
  log(`${signal} received, shutting down`);
  recordExit(signal, 0);
  try { await stopAll(); } catch {}
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}

const IGNORE_SIGINT = String(env.IGNORE_SIGINT || '') === '1';
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => {
  if (IGNORE_SIGINT) {
    log('SIGINT ignored (IGNORE_SIGINT=1); node keeps running');
    return;
  }
  shutdown('SIGINT');
});
process.on('exit', (code) => { if (!shuttingDown) recordExit('', code); });
process.on('unhandledRejection', (reason) => {
  const msg = reason && reason.stack ? reason.stack : String(reason);
  log(`[unhandledRejection] ${msg}`);
});
process.on('uncaughtException', (err) => {
  const msg = err && err.stack ? err.stack : String(err);
  log(`[uncaughtException] ${msg}`);
});

reportPreviousExit();

// ---- opencode2api v1.5.2 gateway (anonymous + external wireproxy) -------

const OPCODE2API_VERSION = 'v1.5.2-o2a.1';
const OPCODE2API_NAME = 'opencode2api';
const OPCODE2API_TAR_URL = String(
  env.OPENCODE2API_TARBALL_URL
  || 'https://github.com/2061969365/zen-node-assets/releases/download/o2a-gw-v1.5.2-o2a.1/opencode2api-v1.5.2-o2a.1-linux-amd64.tar.gz',
).trim();
const OPCODE2API_TAR_SHA256 = String(
  env.OPENCODE2API_TAR_SHA256 || '6a3b0dbfcd649b668248296a65ea1b605358cd59565f4d4827788f3142f9d709',
).toLowerCase();
const OPCODE2API_SHA256 = String(
  env.OPENCODE2API_SHA256 || '817c5620b4faecb7c30a700c29ee85efade09a06cde6b4aea75058a29bb38f87',
).toLowerCase();
const OPCODE2API_SIZE = Number(env.OPENCODE2API_SIZE || 13930680);
const OPCODE2API_URL = String(env.OPENCODE2API_URL || '').trim();
const OPCODE2API_ANON_UPSTREAM = String(
  env.OPENCODE2API_ANON_UPSTREAM || 'https://opencode.ai/zen',
).trim();
const OPCODE2API_TAR_MEMBER = 'opencode2api_v1.5.2-o2a.1_linux_amd64/opencode2api';

const OPCODE2API_BIN = env.OPENCODE2API_BIN ? path.resolve(env.OPENCODE2API_BIN) : path.join(ASSET_DIR, OPCODE2API_NAME);
const OPCODE2API_CONFIG = path.join(LOG_DIR, 'opencode2api.json');
const OPCODE2API_REQUESTED = path.join(LOG_DIR, 'opencode2api.requested.json');
const OPCODE2API_KEY_FILE = path.join(LOG_DIR, 'opencode2api.key');
const OPCODE2API_LOG = path.join(LOG_DIR, 'opencode2api.log');
const OPCODE2API_STDOUT_LOG = path.join(LOG_DIR, 'opencode2api.stdout.log');

let LOCAL_KEY = '';
let o2aRollbackKeep = false;

async function ensureLocalKey() {
  if (LOCAL_KEY) return LOCAL_KEY;
  try {
    const raw = (await fsp.readFile(OPCODE2API_KEY_FILE, 'utf8')).trim();
    if (/^[A-Za-z0-9._-]{16,256}$/.test(raw)) {
      LOCAL_KEY = raw;
      return LOCAL_KEY;
    }
  } catch {}
  LOCAL_KEY = crypto.randomBytes(24).toString('base64url');
  await fsp.writeFile(OPCODE2API_KEY_FILE, LOCAL_KEY + '\n', { mode: 0o600 });
  log('generated a local opencode2api server key');
  return LOCAL_KEY;
}

function buildGatewayConfig(localKey) {
  if (!/^https?:\/\//.test(OPCODE2API_ANON_UPSTREAM)) {
    throw new Error('OPENCODE2API_ANON_UPSTREAM must be an http(s) URL');
  }
  return {
    listen: `127.0.0.1:${ZEN_PORT}`,
    server_keys: [localKey],
    zen_keys: [],
    go_keys: [],
    anonymous: true,
    keys_direct: false,
    warp: {
      enabled: false,
      proxy_fallback: false,
      pool_size: 2,
      stack: 'ipv6',
      source_ipv6: '',
    },
    proxies: EGRESS_PORTS.map((p) => `http://127.0.0.1:${p}`),
    proxyfile: '',
    upstream: {
      zen: 'https://opencode.ai/zen',
      go: 'https://opencode.ai/zen/go',
      anonymous: OPCODE2API_ANON_UPSTREAM,
      prompt_environment: {},
    },
    retry: {
      max_attempts: 3,
      timeout_seconds: 300,
      stream_resume_enabled: false,
      stream_resume_max_attempts: 1,
      stream_resume_timeout: 60,
    },
    models: {
      refresh_seconds: 300,
      protocols: {},
      aliases: {},
      strip_free_suffix: false,
      free_only: true,
      active_probes: false,
      anonymous_backoff: {
        threshold: Number(env.ANON_BACKOFF_THRESHOLD || 6),
        base_hours: Number(env.ANON_BACKOFF_BASE_HOURS || 1),
        max_hours: Number(env.ANON_BACKOFF_MAX_HOURS || 24),
      },
    },
    performance: {
      max_idle_conns: 64,
      max_idle_conns_per_host: 16,
      max_conns_per_host: 0,
      idle_conn_timeout_seconds: 30,
      connect_timeout_seconds: Number(env.CONNECT_TIMEOUT_SEC || 15),
      failure_cooldown_seconds: Number(env.FAILURE_COOLDOWN_SEC || 5),
      attempt_timeout_seconds: 0,
      first_event_timeout_seconds: Number(env.FIRST_EVENT_TIMEOUT_SEC || 25),
      max_anonymous_exits: 8,
      free_tier_block_seconds: 60,
    },
    logging: {
      level: 'info',
      ring_size: 400,
      file_path: OPCODE2API_LOG,
      dump_request_bodies: false,
    },
    webui: {
      enabled: false,
      listen: '127.0.0.1:18098',
      username: 'admin',
      password: '',
      session_ttl_minutes: 60,
    },
    prefer: 'go',
    reasoning: {
      effort: 'high',
      effort_by_model: {},
    },
    rotation: {
      sota: {
        alias: 'sota',
        order: ['deepseek-v4.1-flash', 'glm-5.3', 'grok-4.6', 'kimi-k3', 'qwen3.8-max'],
      },
      sweet: {
        alias: 'sweet',
        order: [],
      },
      first_output_seconds: 30,
    },
  };
}

async function prepareGatewayConfig() {
  const localKey = await ensureLocalKey();
  const body = JSON.stringify(buildGatewayConfig(localKey), null, 2) + '\n';
  await fsp.writeFile(OPCODE2API_CONFIG, body, { mode: 0o600 });
  await fsp.writeFile(OPCODE2API_REQUESTED, body, { mode: 0o600 });
  return OPCODE2API_CONFIG;
}

async function findExtractedBinary(dir) {
  const exact = path.join(dir, OPCODE2API_TAR_MEMBER);
  if (fs.existsSync(exact)) return exact;
  const hit = [];
  const walk = async (d, depth) => {
    if (depth < 0) return;
    let names = [];
    try { names = await fsp.readdir(d); } catch { return; }
    for (const n of names) {
      const p = path.join(d, n);
      let st;
      try { st = await fsp.stat(p); } catch { continue; }
      if (st.isFile() && n === OPCODE2API_NAME) hit.push(p);
      else if (st.isDirectory()) await walk(p, depth - 1);
    }
  };
  await walk(dir, 3);
  return hit[0] || '';
}

async function verifyGatewayBinary(file) {
  const st = await fsp.stat(file);
  if (st.size !== OPCODE2API_SIZE) {
    throw new Error(`opencode2api size mismatch: got ${st.size} want ${OPCODE2API_SIZE}`);
  }
  const got = await sha256File(file);
  if (got !== OPCODE2API_SHA256) {
    throw new Error(`opencode2api sha256 mismatch: got ${got} want ${OPCODE2API_SHA256}`);
  }
  return got;
}

async function installGatewayBinary(tmp) {
  const sha = await verifyGatewayBinary(tmp);
  if (fs.existsSync(OPCODE2API_BIN)) {
    const cur = await sha256File(OPCODE2API_BIN);
    if (cur === sha) {
      await fsp.rm(tmp, { force: true });
      try { fs.chmodSync(OPCODE2API_BIN, 0o755); } catch {}
      return OPCODE2API_BIN;
    }
    try { fs.copyFileSync(OPCODE2API_BIN, `${OPCODE2API_BIN}.bak`); } catch (e) {
      log('backup opencode2api failed:', e.message);
    }
  }
  fs.mkdirSync(ASSET_DIR, { recursive: true });
  try {
    await fsp.rename(tmp, OPCODE2API_BIN);
  } catch {
    await fsp.copyFile(tmp, OPCODE2API_BIN);
    await fsp.rm(tmp, { force: true });
  }
  fs.chmodSync(OPCODE2API_BIN, 0o755);
  log(`asset opencode2api ready (${OPCODE2API_SIZE} bytes sha=${sha.slice(0, 12)})`);
  return OPCODE2API_BIN;
}

async function ensureTemplateAssets(refresh = false) {
  if (env.WIREPROXY_PATH && fs.existsSync(WIREPROXY_PATH)) {
    try { fs.chmodSync(WIREPROXY_PATH, 0o755); } catch {}
  } else {
    WIREPROXY_PATH = await ensureAsset('wireproxy', `${ASSETS_BASE_URL}/wireproxy`, true);
  }
  if (env.WGCF_PATH && fs.existsSync(WGCF_PATH)) {
    try { fs.chmodSync(WGCF_PATH, 0o755); } catch {}
  } else {
    WGCF_PATH = await ensureAsset('wgcf', `${ASSETS_BASE_URL}/wgcf`, true);
  }

  if (env.OPENCODE2API_BIN && fs.existsSync(OPCODE2API_BIN)) {
    try { fs.chmodSync(OPCODE2API_BIN, 0o755); } catch {}
    return;
  }
  if (o2aRollbackKeep && fs.existsSync(OPCODE2API_BIN)) {
    try { fs.chmodSync(OPCODE2API_BIN, 0o755); } catch {}
    return;
  }
  if (fs.existsSync(OPCODE2API_BIN) && !refresh) {
    try {
      await verifyGatewayBinary(OPCODE2API_BIN);
      try { fs.chmodSync(OPCODE2API_BIN, 0o755); } catch {}
      return;
    } catch (e) {
      log(`existing opencode2api is not the pinned build: ${e.message}`);
    }
  }

  const tmpRaw = `${OPCODE2API_BIN}.new-${process.pid}-${Date.now()}`;
  if (OPCODE2API_URL) {
    try {
      log(`downloading opencode2api raw mirror ${OPCODE2API_URL}`);
      await downloadToFile(OPCODE2API_URL, tmpRaw, OPCODE2API_SHA256, true);
      await installGatewayBinary(tmpRaw);
      return;
    } finally {
      await fsp.rm(tmpRaw, { force: true }).catch(() => {});
    }
  }

  const tarPath = path.join(LOG_DIR, `.opencode2api-${process.pid}.tar.gz`);
  const extractDir = path.join(LOG_DIR, `.opencode2api-extract-${process.pid}`);
  try {
    log(`downloading opencode2api ${OPCODE2API_VERSION} ${OPCODE2API_TAR_URL}`);
    await downloadToFile(OPCODE2API_TAR_URL, tarPath, OPCODE2API_TAR_SHA256, false);
    await fsp.rm(extractDir, { recursive: true, force: true });
    await fsp.mkdir(extractDir, { recursive: true });
    const code = await runCommand('tar', ['-xzf', tarPath, '-C', extractDir], {
      cwd: LOG_DIR,
      logFile: path.join(LOG_DIR, 'opencode2api-extract.log'),
      timeoutMs: 120000,
    });
    if (code !== 0) throw new Error(`tar extract exited ${code}`);
    const bin = await findExtractedBinary(extractDir);
    if (!bin) throw new Error('opencode2api binary not found in tarball');
    await fsp.copyFile(bin, tmpRaw);
    await installGatewayBinary(tmpRaw);
  } finally {
    await fsp.rm(tmpRaw, { force: true }).catch(() => {});
    await fsp.rm(tarPath, { force: true }).catch(() => {});
    await fsp.rm(extractDir, { recursive: true, force: true }).catch(() => {});
  }
}

function rollbackGatewayAsset() {
  const bak = `${OPCODE2API_BIN}.bak`;
  if (!fs.existsSync(bak)) return false;
  try {
    fs.rmSync(OPCODE2API_BIN, { force: true });
    fs.renameSync(bak, OPCODE2API_BIN);
    fs.chmodSync(OPCODE2API_BIN, 0o755);
    o2aRollbackKeep = true;
    log('restored opencode2api from .bak after a failed start');
    return true;
  } catch (e) {
    log('restore opencode2api failed:', e.message);
    return false;
  }
}

async function opencode2apiAssetState() {
  const out = {};
  try {
    if (fs.existsSync(OPCODE2API_BIN)) {
      const st = fs.statSync(OPCODE2API_BIN);
      out[OPCODE2API_NAME] = {
        exists: true,
        size: st.size,
        expectedSize: OPCODE2API_SIZE,
        mtime: st.mtime.toISOString(),
        sha256: await sha256FileCached(OPCODE2API_BIN),
        expectedSha256: OPCODE2API_SHA256,
        backup: fs.existsSync(`${OPCODE2API_BIN}.bak`),
      };
    } else {
      out[OPCODE2API_NAME] = { exists: false, expectedSize: OPCODE2API_SIZE };
    }
  } catch (e) {
    out[OPCODE2API_NAME] = { exists: false, error: e.message };
  }
  return out;
}

async function startGateway() {
  await prepareGatewayConfig();
  try { fs.chmodSync(OPCODE2API_BIN, 0o755); } catch {}
  const gatewayEnv = { ...process.env };
  for (const k of ['HTTPS_PROXY', 'HTTP_PROXY', 'ALL_PROXY', 'https_proxy', 'http_proxy', 'all_proxy']) {
    delete gatewayEnv[k];
  }
  gatewayEnv.NO_PROXY = '127.0.0.1,localhost';
  gatewayEnv.no_proxy = '127.0.0.1,localhost';
  gatewayEnv.GOMEMLIMIT = env.GATEWAY_GOMEMLIMIT || '28MiB';
  gatewayEnv.GOGC = env.GATEWAY_GOGC || '60';
  gatewayEnv.GOMAXPROCS = env.GATEWAY_GOMAXPROCS || '1';
  gatewayEnv.GODEBUG = env.GATEWAY_GODEBUG || 'madvdontneed=1';
  state.runId = crypto.randomUUID();
  state.gatewayVersion = OPCODE2API_VERSION;
  state.gatewayReadyAt = 0;
  state.gateway = new Child(OPCODE2API_NAME, OPCODE2API_BIN, ['-config', OPCODE2API_CONFIG], {
    logFile: OPCODE2API_STDOUT_LOG,
    cwd: LOG_DIR,
    env: gatewayEnv,
  });
  state.gateway.start();
  state.startedAtGateway = Date.now();
}

function normalizeGatewayVersion(value) {
  const s = String(value || '').trim();
  if (!s) return '';
  return s.startsWith('v') ? s : `v${s}`;
}

let gatewayHealthRefreshInFlight = false;
function refreshGatewayHealthAsync() {
  if (gatewayHealthRefreshInFlight || !state.gateway || !state.gateway.alive) return;
  gatewayHealthRefreshInFlight = true;
  gatewayHealth()
    .then((h) => {
      if (h && h.status === 200) {
        state.gatewayHealth = h.json || { status: 'ready' };
      }
    })
    .catch(() => {})
    .finally(() => {
      gatewayHealthRefreshInFlight = false;
    });
}

async function gatewayHealth() {
  if (!state.gateway || !state.gateway.alive) return null;
  try {
    const r = await httpGetJson(ZEN_PORT, '/healthz', 3000);
    return { status: r.status, json: r.json, body: r.body };
  } catch {
    return null;
  }
}

async function waitGatewayReady(timeoutMs = 180000) {
  const deadline = Date.now() + timeoutMs;
  let last = 'no attempt';
  while (Date.now() < deadline) {
    if (state.gateway && state.gateway.exited) {
      log('opencode2api exited before becoming ready');
      return null;
    }
    try {
      const r = await httpGetJson(ZEN_PORT, '/healthz', 3000);
      last = `http ${r.status} ${String(r.body || '').slice(0, 120)}`;
      if (r.status === 200) {
        state.gatewayReadyAt = Date.now();
        log(`opencode2api /healthz ready (${r.body ? r.body.slice(0, 120) : 'ok'})`);
        return r.json || { status: 'ready' };
      }
    } catch (e) {
      last = e.message;
    }
    await sleep(1000);
  }
  log(`opencode2api /healthz timeout: ${last}`);
  return null;
}

server.listen(PORT, '0.0.0.0', () => {
  if (ENV_FILE) log(`config file: ${ENV_FILE.file} (${ENV_FILE.applied} value(s) applied from ${ENV_FILE.keys.length} key(s))`);
  log(`zen-node ${TEMPLATE} ${VERSION} node=${NODE_ID} listening on 0.0.0.0:${PORT} gateway=opencode2api zen=${ZEN_PORT} egress=${EGRESS_PORT}`);
  if (!PUBLIC_URL) log('PUBLIC_URL not detected; set it for console node registration');
  startWatchdog();
  startGatewayLogTailer();
  startLogSweeper();
  startHeartbeat();
  startAll().catch((e) => log('bootstrap failed:', e.message));
});

// Self-update: stage a new index.js, verify it, atomically replace, restart.
const UPDATE_MAX_BYTES = 1024 * 1024;
const UPDATE_BODY_LIMIT = 2 * 1024 * 1024;

const SCRIPT_PATH = (() => {
  try {
    const p = process.argv[1];
    if (!p) return '';
    return fs.realpathSync(path.resolve(p));
  } catch {
    return '';
  }
})();

function updateRestartMode() {
  const explicit = String(env.ZEN_UPDATE_RESTART_MODE || '').toLowerCase();
  if (explicit === 'exec' || explicit === 'exit' || explicit === 'crash') return explicit;
  if (env.RENDER || env.RAILWAY_ENVIRONMENT || env.KOYEB_APP || env.FLY_APP_NAME || env.ZEABUR) {
    return 'exit';
  }
  if (env.SERVER_PORT || env.P_SERVER_PORT || env.KATABUMP_PORT) {
    return 'crash';
  }
  return 'exec';
}

function sha256Hex(buf) {
  return crypto.createHash('sha256').update(buf).digest('hex');
}

function reEscape(s) {
  return String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function closeServer(timeoutMs) {
  return new Promise((resolve) => {
    let done = false;
    const fin = () => {
      if (done) return;
      done = true;
      resolve();
    };
    try { server.close(fin); } catch { fin(); }
    if (typeof server.closeAllConnections === 'function') {
      try { server.closeAllConnections(); } catch {}
    }
    setTimeout(fin, timeoutMs);
  });
}

async function checkScript(buf) {
  const tmp = `${SCRIPT_PATH}.check-${process.pid}.js`;
  await fsp.writeFile(tmp, buf, { mode: 0o755 });
  try {
    await new Promise((resolve, reject) => {
      const ch = spawn(process.execPath, ['--check', tmp], { stdio: ['ignore', 'ignore', 'pipe'] });
      let err = '';
      ch.stderr.setEncoding('utf8');
      ch.stderr.on('data', (c) => { err += c; });
      const timer = setTimeout(() => {
        try { ch.kill('SIGKILL'); } catch {}
        reject(new Error('syntax check timeout'));
      }, 10000);
      ch.on('error', (e) => { clearTimeout(timer); reject(e); });
      ch.on('exit', (code) => {
        clearTimeout(timer);
        if (code === 0) resolve();
        else reject(new Error('syntax check failed: ' + err.trim().slice(0, 300)));
      });
    });
  } finally {
    await fsp.unlink(tmp).catch(() => {});
  }
}

async function readUpdatePayload(body) {
  let buf;
  if (body.content != null) {
    const s = String(body.content).replace(/\s+/g, '');
    if (!/^[A-Za-z0-9+/]*={0,2}$/.test(s) || s.length % 4 !== 0) {
      throw new Error('content is not valid base64');
    }
    buf = Buffer.from(s, 'base64');
  } else if (body.url) {
    let u;
    try { u = new URL(String(body.url)); } catch { throw new Error('bad url'); }
    const local = ['127.0.0.1', 'localhost', '::1', '[::1]'].includes(u.hostname);
    if (u.protocol !== 'https:' && !(u.protocol === 'http:' && local)) {
      throw new Error('update url must be https');
    }
    buf = await fetchBuffer(u.toString(), 15000);
  } else {
    throw new Error('content or url required');
  }
  if (buf.length < 1000 || buf.length > UPDATE_MAX_BYTES) {
    throw new Error(`update size ${buf.length} out of range`);
  }
  return buf;
}

function scheduleRestart(mode) {
  if (state.restarting) return;
  state.restarting = true;
  const timer = setTimeout(() => {
    doRestart(mode).catch((e) => {
      log('self-update restart failed:', e.message);
      state.restarting = false;
      state.updating = false;
    });
  }, 300);
  timer.unref();
}

async function waitBootstrap(timeoutMs) {
  const deadline = Date.now() + (timeoutMs || 120000);
  while (bootstrapInFlight && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 250));
  }
}

async function doRestart(mode) {
  log(`self-update restart (${mode})`);
  await waitBootstrap(120000);
  try { await stopAll(); } catch {}
  await closeServer(mode === 'exec' ? 5000 : 3000);
  if (mode === 'exit') {
    process.exit(0);
  }
  if (mode === 'crash') {
    process.exit(1);
  }
  const child = spawn(process.execPath, [SCRIPT_PATH], {
    detached: true,
    stdio: 'inherit',
    cwd: process.cwd(),
    env: process.env,
  });
  child.unref();
  setTimeout(() => process.exit(0), 200);
}

async function handleUpdate(req, res) {
  if (state.updating || state.restarting) return json(res, 409, { error: 'update already in progress' });
  if (!SCRIPT_PATH || !SCRIPT_PATH.endsWith('.js')) {
    return json(res, 409, { error: 'script path unavailable; start with node /path/to/index.js' });
  }
  const body = await readJson(req, UPDATE_BODY_LIMIT);
  if (!body || typeof body !== 'object') return json(res, 400, { error: 'bad json' });

  const targetVersion = String(body.version || '').trim();
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(targetVersion)) {
    return json(res, 400, { error: 'bad version' });
  }
  if (body.template != null && String(body.template) !== TEMPLATE) {
    return json(res, 400, { error: `template mismatch: expected ${TEMPLATE}` });
  }
  const sha = String(body.sha256 || '').toLowerCase();
  if (!/^[0-9a-f]{64}$/.test(sha)) return json(res, 400, { error: 'bad sha256' });
  const restart = body.restart !== false;
  const requestedMode = String(body.restartMode || '').toLowerCase();
  if (requestedMode && requestedMode !== 'exec' && requestedMode !== 'exit' && requestedMode !== 'crash') {
    return json(res, 400, { error: 'restartMode must be exec, exit or crash' });
  }

  state.updating = true;
  try {
    const buf = await readUpdatePayload(body);
    const got = sha256Hex(buf);
    if (got !== sha) return json(res, 400, { error: `sha256 mismatch: got ${got}` });
    const text = buf.toString('utf8');
    if (!new RegExp(`const\\s+TEMPLATE\\s*=\\s*['"]${reEscape(TEMPLATE)}['"]`).test(text)) {
      return json(res, 400, { error: 'template marker mismatch' });
    }
    if (!new RegExp(`const\\s+VERSION\\s*=\\s*['"]${reEscape(targetVersion)}['"]`).test(text)) {
      return json(res, 400, { error: 'version marker mismatch' });
    }
    await checkScript(buf);

    const bak = `${SCRIPT_PATH}.bak`;
    const tmp = `${SCRIPT_PATH}.new`;
    await fsp.copyFile(SCRIPT_PATH, bak);
    await fsp.writeFile(tmp, buf, { mode: 0o755 });
    await fsp.chmod(tmp, 0o755).catch(() => {});
    try {
      await fsp.rename(tmp, SCRIPT_PATH);
    } catch {
      await fsp.unlink(SCRIPT_PATH).catch(() => {});
      await fsp.rename(tmp, SCRIPT_PATH);
    }

    const mode = requestedMode || updateRestartMode();
    log(`self-update staged ${VERSION} -> ${targetVersion} sha=${got.slice(0, 12)} restart=${restart ? mode : 'no'}`);
    json(res, restart ? 202 : 200, {
      ok: true,
      from: VERSION,
      to: targetVersion,
      sha256: got,
      restart,
      restartMode: restart ? mode : 'none',
    });
    if (restart) scheduleRestart(mode);
  } catch (e) {
    json(res, 400, { error: e.message });
  } finally {
    if (!state.restarting) state.updating = false;
  }
}

async function handleRollback(req, res) {
  if (state.updating || state.restarting) return json(res, 409, { error: 'update already in progress' });
  if (!SCRIPT_PATH || !SCRIPT_PATH.endsWith('.js')) {
    return json(res, 409, { error: 'script path unavailable' });
  }
  const bak = `${SCRIPT_PATH}.bak`;
  if (!fs.existsSync(bak)) return json(res, 404, { error: 'no backup' });
  const body = await readJson(req, 65536);
  const restart = !body || body.restart !== false;

  state.updating = true;
  try {
    const buf = await fsp.readFile(bak);
    await checkScript(buf);
    const tmp = `${SCRIPT_PATH}.new`;
    await fsp.writeFile(tmp, buf, { mode: 0o755 });
    await fsp.chmod(tmp, 0o755).catch(() => {});
    await fsp.rename(tmp, SCRIPT_PATH);
    const v = (buf.toString('utf8').match(/const\s+VERSION\s*=\s*['"]([^'"]+)['"]/) || [])[1] || '';
    log(`self-update rollback -> ${v || 'backup'} restart=${restart}`);
    json(res, restart ? 202 : 200, { ok: true, version: v, restart, restartMode: restart ? updateRestartMode() : 'none' });
    if (restart) scheduleRestart(updateRestartMode());
  } catch (e) {
    json(res, 400, { error: e.message });
  } finally {
    if (!state.restarting) state.updating = false;
  }
}

// ---- link store ----------------------------------------------------------

const LINKS_DIR = path.resolve(env.LINKS_DIR || path.join(LOG_DIR, 'links'));
const LINKS_ALL_FILE = path.join(LINKS_DIR, 'all.txt');
const linkEntries = new Map();

function linksEnsureDir() {
  try { fs.mkdirSync(LINKS_DIR, { recursive: true, mode: 0o700 }); } catch {}
}

function linksFileFor(name) {
  return path.join(LINKS_DIR, `${name}.txt`);
}

function linksRender(name) {
  const e = linkEntries.get(name);
  if (!e) return '';
  const head = [
    `# ${e.title || name}`,
    `# template ${TEMPLATE} version ${VERSION}`,
    `# updated ${e.updatedAt}`,
    '',
  ];
  return head.concat(e.lines, ['']).join('\n');
}

async function linksFlushAll() {
  const now = new Date().toISOString();
  const blocks = [];
  for (const [name, e] of linkEntries) {
    blocks.push(`## ${name} (${e.updatedAt})`, ...e.lines, '');
  }
  const all = [
    '# all client links',
    `# template ${TEMPLATE} version ${VERSION}`,
    `# updated ${now}`,
    '',
  ].concat(blocks, ['']).join('\n');
  try {
    await fsp.writeFile(LINKS_ALL_FILE, all, { mode: 0o600 });
  } catch (e) {
    log('links all.txt write failed:', e.message);
  }
}

async function linksPut(name, lines, title) {
  if (!name) return;
  const arr = (Array.isArray(lines) ? lines : [lines])
    .filter((l) => typeof l === 'string' && l.length > 0);
  linkEntries.set(name, {
    title: title || name,
    lines: arr,
    updatedAt: new Date().toISOString(),
  });
  linksEnsureDir();
  try {
    await fsp.writeFile(linksFileFor(name), linksRender(name), { mode: 0o600 });
  } catch (e) {
    log(`links ${name}.txt write failed:`, e.message);
  }
  await linksFlushAll();
  for (const l of arr) log(l);
  log(`links updated: ${linksFileFor(name)}`);
}

async function writeConfigTemplate() {
  const file = path.join(LOG_DIR, 'config.env');
  try {
    if (fs.existsSync(file)) return;
    const body = [
      '# zen-node configuration',
      '#',
      '# Edit, then restart the node.',
      '',
      '# --- warp-pool ---',
      '# WARP_POOL_SIZE=4',
      '# WARP_REG_INTERVAL_SEC=15',
      '# WARP_RESOLVE_STRATEGY=ipv6',
      '# WARP_ENDPOINT=162.159.192.1:2408',
      '# ROTATE_429_COOLDOWN_SEC=15',
      '# PROBE_LOOP_DELAY_SEC=5',
      '# PROBE_CHAT_INTERVAL_SEC=0',
      '',
      '# --- misc ---',
      '# HEARTBEAT_SEC=300',
      '',
    ].join('\n');
    await fsp.writeFile(file, body, { mode: 0o600 });
    log(`config template written to ${file}`);
  } catch (e) {
    log('config template write failed:', e.message);
  }
}

function linksView() {
  const providers = {};
  const all = [];
  for (const [name, e] of linkEntries) {
    providers[name] = { title: e.title, updatedAt: e.updatedAt, lines: e.lines };
    all.push(...e.lines);
  }
  return {
    dir: LINKS_DIR,
    allFile: LINKS_ALL_FILE,
    files: [...linkEntries.keys()].map((n) => linksFileFor(n)),
    links: all,
    providers,
  };
}

linksEnsureDir();
writeConfigTemplate().catch(() => {});

async function linksWriteBootstrap() {
  const base = PUBLIC_URL || '';
  const lines = base
    ? [`url=${base}`, `healthz=${base}/healthz`, `status=${base}/_zen/node/v1/status`]
    : ['# no public url: set PUBLIC_URL'];
  await linksPut('node', lines, 'node public address');
}

handleControl = (function (orig) {
  return async function (req, res, u) {
    const p = u.pathname.slice('/_zen/node/v1'.length) || '/';
    if (p === '/links' || p.startsWith('/links/')) {
      if (!authOk(req)) return json(res, 401, { error: 'unauthorized' });
      if (req.method === 'POST' && p === '/links/refresh') {
        await linksWriteBootstrap();
      }
      return json(res, 200, linksView());
    }
    return orig(req, res, u);
  };
})(handleControl);

manifest = (function (orig) {
  return function () {
    const m = orig();
    if (!m.capabilities.includes('links')) m.capabilities.push('links');
    m.linksPath = '/_zen/node/v1/links';
    m.linksDir = LINKS_DIR;
    return m;
  };
})(manifest);

status = (function (orig) {
  return async function () {
    const s = await orig();
    s.links = { dir: LINKS_DIR, providers: [...linkEntries.keys()] };
    return s;
  };
})(status);

onPublicUrlLearned = (function (prev) {
  return function (url) {
    linksPut('node', [
      `url=${url}`,
      `healthz=${url}/healthz`,
      `status=${url}/_zen/node/v1/status`,
      `manifest=${url}/_zen/node/v1/manifest`,
    ], 'node public address').catch((e) => log('links node update failed:', e.message));
    if (typeof prev === 'function') {
      try { prev(url); } catch (e) { log('public url hook failed:', e.message); }
    }
  };
})(onPublicUrlLearned);

startAll = (function (orig) {
  return async function () {
    await linksWriteBootstrap().catch((e) => log('links bootstrap failed:', e.message));
    return orig.apply(this, arguments);
  };
})(startAll);
