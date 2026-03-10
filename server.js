// ═══════════════════════════════════════════════════════════════
// AI DEBUG AGENT v4.0 — Ultra Production Backend
// NEW: AI Chat, Project Analysis, Smart Queue, History,
//      Duplicate Detection, Dependency Graph, JSON Export,
//      Confidence Scores, Priority Queue, Code Stats
// ═══════════════════════════════════════════════════════════════
"use strict";
require("dotenv").config();

const express   = require("express");
const http      = require("http");
const WebSocket = require("ws");
const multer    = require("multer");
const path      = require("path");
const fs        = require("fs");
const fsp       = require("fs").promises;
const crypto    = require("crypto");
const { v4: uuidv4 } = require("uuid");
const Groq      = require("groq-sdk");
const AdmZip    = require("adm-zip");
const tar       = require("tar-stream");
const zlib      = require("zlib");
const archiver  = require("archiver");
const cron      = require("node-cron");

// ── DIRS ──────────────────────────────────────────────────────
const DIRS = {
  uploads: path.join(__dirname, "uploads"),
  public:  path.join(__dirname, "public"),
  data:    path.join(__dirname, "data"),
  reports: path.join(__dirname, "reports"),
  history: path.join(__dirname, "history"),
  watched: path.join(__dirname, "watched"),
};
Object.values(DIRS).forEach(d => fs.existsSync(d) || fs.mkdirSync(d, { recursive: true }));

// ── CONFIG ────────────────────────────────────────────────────
const PORT              = parseInt(process.env.PORT)              || 3000;
const HOST              = process.env.HOST                        || "localhost";
const GROQ_MAX_TOKENS   = parseInt(process.env.GROQ_MAX_TOKENS)  || 8000;
const BATCH_CONCURRENCY = parseInt(process.env.BATCH_CONCURRENCY)|| 2;
const MAX_FILE_MB       = parseInt(process.env.MAX_FILE_SIZE_MB) || 100;
const AUTO_CLEAN_HOURS  = parseInt(process.env.AUTO_CLEAN_HOURS) || 24;
const REVERIFY          = process.env.AUTO_REVERIFY !== "false";
const WEBHOOK_SECRET    = process.env.WEBHOOK_SECRET || "";
const HISTORY_LIMIT     = parseInt(process.env.HISTORY_LIMIT)    || 100;

// ── MODEL CHAIN (auto-fallback) ───────────────────────────────
const MODEL_CHAIN = [
  process.env.GROQ_MODEL || "llama-3.3-70b-versatile",
  "mixtral-8x7b-32768",
  "llama-3.1-8b-instant",
  "gemma2-9b-it",
];
let activeModelIdx = 0;
const getModel = () => MODEL_CHAIN[activeModelIdx % MODEL_CHAIN.length];

// ── GROQ ──────────────────────────────────────────────────────
const groq = new Groq({ apiKey: process.env.GROQ_API_KEY || "" });

// ── LANG MAPS ─────────────────────────────────────────────────
const CODE_EXT = new Set([
  "js","jsx","ts","tsx","mjs","cjs",
  "py","pyw","pyi","ipynb",
  "java","kt","kts","scala","groovy",
  "cpp","cc","cxx","c","h","hpp","hxx",
  "cs","vb","fs","fsx",
  "go","rs","zig","nim",
  "rb","rake","php","swift","pl","pm",
  "html","htm","xml","svg","xhtml",
  "css","scss","sass","less","styl",
  "json","jsonc","json5","yml","yaml","toml","ini","conf","cfg","env","properties",
  "sh","bash","zsh","fish","ps1","psm1","bat","cmd",
  "sql","graphql","gql","prisma",
  "vue","svelte","astro",
  "dart","lua","r","perl","ex","exs","erl","elm",
  "tf","hcl","proto","clj","cljs","coffee","jl",
  "dockerfile","makefile","cmake","gradle",
  "txt","text","log","md","mdx","rst",
]);
const LANG_MAP = {
  js:"JavaScript",jsx:"React JSX",ts:"TypeScript",tsx:"React TSX",mjs:"ESM",cjs:"CJS",
  py:"Python",pyw:"Python",pyi:"Python Stub",ipynb:"Jupyter",
  java:"Java",kt:"Kotlin",kts:"Kotlin Script",scala:"Scala",groovy:"Groovy",
  cpp:"C++",cc:"C++",cxx:"C++",c:"C",h:"C Header",hpp:"C++ Header",
  cs:"C#",vb:"VB.NET",fs:"F#",go:"Go",rs:"Rust",zig:"Zig",nim:"Nim",
  rb:"Ruby",php:"PHP",swift:"Swift",pl:"Perl",
  html:"HTML",css:"CSS",scss:"SCSS",json:"JSON",yml:"YAML",yaml:"YAML",
  sh:"Shell",bash:"Bash",ps1:"PowerShell",bat:"Batch",
  sql:"SQL",graphql:"GraphQL",prisma:"Prisma",
  vue:"Vue",svelte:"Svelte",astro:"Astro",
  dart:"Dart",lua:"Lua",r:"R",ex:"Elixir",tf:"Terraform",proto:"Protobuf",
  txt:"Text",md:"Markdown",
};

const getExt     = f => (f.split(".").pop() || "").toLowerCase();
const getLang    = f => LANG_MAP[getExt(f)] || "Code";
const md5        = s => crypto.createHash("md5").update(s).digest("hex");
const sleep      = ms => new Promise(r => setTimeout(r, ms));
const isCodeFile = (f, content) => {
  const base = path.basename(f).toLowerCase();
  if (["dockerfile","makefile","gemfile","procfile","rakefile","jenkinsfile","vagrantfile",
       ".env",".gitignore",".htaccess"].includes(base)) return true;
  if (CODE_EXT.has(getExt(f))) return true;
  if (content) {
    const s = content.slice(0, 500);
    if (/import |def |function |class |const |let |var |#include|public |SELECT |CREATE TABLE/.test(s)) return true;
  }
  return false;
};

// ═══════════════════════════════════════════════════════════════
// RATE LIMITER — Token Bucket
// ═══════════════════════════════════════════════════════════════
class RateLimiter {
  constructor({ rpm = 25, tpm = 5500 } = {}) {
    this.maxRpm = rpm; this.maxTpm = tpm;
    this.reqLeft = rpm; this.tokLeft = tpm;
    this.lastRefill = Date.now();
    this.queue = [];
    setInterval(() => { this.reqLeft = this.maxRpm; this.tokLeft = this.maxTpm; this._flush(); }, 60_000);
  }
  _flush() {
    while (this.queue.length && this.reqLeft > 0) {
      const { resolve, tok } = this.queue[0];
      if (this.tokLeft < tok) break;
      this.queue.shift(); this.reqLeft--; this.tokLeft -= tok; resolve();
    }
  }
  acquire(tok = 500) { return new Promise(r => { this.queue.push({ resolve: r, tok }); this._flush(); }); }
  get status() { return { reqLeft: this.reqLeft, tokLeft: this.tokLeft, queued: this.queue.length, maxRpm: this.maxRpm, maxTpm: this.maxTpm }; }
}
const rl = new RateLimiter({ rpm: 25, tpm: 5500 });

// ═══════════════════════════════════════════════════════════════
// METRICS
// ═══════════════════════════════════════════════════════════════
const Metrics = {
  startTime: Date.now(), totalCalls: 0, totalBugs: 0, totalFixed: 0,
  rlHits: 0, fallbacks: 0, cacheHits: 0, chatCalls: 0, projectAnalyses: 0,
  avgMs: 0, times: [],
  langStats: {}, sevStats: { critical:0, high:0, medium:0, low:0 },
  hourly: new Array(24).fill(0),
  record(file, ms) {
    this.totalCalls++; this.totalBugs += file.bugs?.length||0;
    if (file.bugs?.length) this.totalFixed++;
    this.times.push(ms); if (this.times.length>100) this.times.shift();
    this.avgMs = Math.round(this.times.reduce((a,b)=>a+b,0)/this.times.length);
    this.hourly[new Date().getHours()]++;
    const lang = file.lang||"Unknown";
    if (!this.langStats[lang]) this.langStats[lang]={files:0,bugs:0,lines:0};
    this.langStats[lang].files++; this.langStats[lang].bugs+=file.bugs?.length||0; this.langStats[lang].lines+=file.lines||0;
    (file.bugs||[]).forEach(b => { if (this.sevStats[b.severity]!==undefined) this.sevStats[b.severity]++; });
  },
  snapshot() {
    const up = Math.floor((Date.now()-this.startTime)/1000);
    return {
      uptime: up,
      uptimeHuman: `${Math.floor(up/3600)}h ${Math.floor((up%3600)/60)}m ${up%60}s`,
      totalCalls: this.totalCalls, totalBugs: this.totalBugs, totalFixed: this.totalFixed,
      rlHits: this.rlHits, fallbacks: this.fallbacks, cacheHits: this.cacheHits,
      chatCalls: this.chatCalls, projectAnalyses: this.projectAnalyses,
      avgMs: this.avgMs, langStats: this.langStats, sevStats: this.sevStats,
      hourly: this.hourly, rateLimit: rl.status,
      model: getModel(), modelChain: MODEL_CHAIN,
      memory: Math.round(process.memoryUsage().heapUsed/1024/1024)+"MB",
      node: process.version, version: "4.0.0",
    };
  }
};

// ═══════════════════════════════════════════════════════════════
// HASH CACHE
// ═══════════════════════════════════════════════════════════════
const cache = new Map();
const CACHE_TTL = 3_600_000;
function getCached(content) {
  const h = md5(content);
  const hit = cache.get(h);
  if (hit && Date.now()-hit.at < CACHE_TTL) return { h, r: hit };
  return { h, r: null };
}
function setCache(h, r) {
  cache.set(h, { ...r, at: Date.now() });
  if (cache.size>500) cache.delete(cache.keys().next().value);
}

// ═══════════════════════════════════════════════════════════════
// SESSION HISTORY — persist to disk
// ═══════════════════════════════════════════════════════════════
let historyLog = [];
const HIST_FILE = path.join(DIRS.history, "history.json");
async function loadHistory() {
  try { historyLog = JSON.parse(await fsp.readFile(HIST_FILE, "utf8")); }
  catch { historyLog = []; }
}
async function appendHistory(entry) {
  historyLog.unshift({ ...entry, ts: Date.now() });
  if (historyLog.length > HISTORY_LIMIT) historyLog = historyLog.slice(0, HISTORY_LIMIT);
  await fsp.writeFile(HIST_FILE, JSON.stringify(historyLog, null, 2)).catch(() => {});
}
loadHistory();

// ═══════════════════════════════════════════════════════════════
// SERVER SETUP
// ═══════════════════════════════════════════════════════════════
const app    = express();
const server = http.createServer(app);
const wss    = new WebSocket.Server({ server, path: "/ws" });

app.use(express.json({ limit: "10mb" }));
app.use(express.urlencoded({ extended: true }));
app.use(express.static(DIRS.public));
app.use("/reports", express.static(DIRS.reports));
app.use((_, res, next) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header("Access-Control-Allow-Headers", "Content-Type, x-session-id");
  res.header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
  next();
});

const storage = multer.diskStorage({
  destination: (_, __, cb) => cb(null, DIRS.uploads),
  filename:    (_, f, cb)  => cb(null, `${uuidv4()}_${f.originalname}`),
});
const upload = multer({ storage, limits: { fileSize: MAX_FILE_MB*1024*1024, files: 50 } });

// ═══════════════════════════════════════════════════════════════
// STATE
// ═══════════════════════════════════════════════════════════════
const sessions      = new Map();
const wsClients     = new Map();
const debugQueues   = new Map();
const cronJobs      = new Map();
const watchers      = new Map();
const chatHistory   = new Map(); // sessionId → [{role,content}]

// ═══════════════════════════════════════════════════════════════
// WEBSOCKET
// ═══════════════════════════════════════════════════════════════
wss.on("connection", ws => {
  const sid = uuidv4();
  wsClients.set(ws, sid);
  sessions.set(sid, {
    id: sid, files: new Map(), createdAt: Date.now(),
    stats: { processed:0, bugs:0, fixed:0, cacheHits:0 },
    chatCtx: [],
  });
  chatHistory.set(sid, []);

  ws.on("message", async raw => {
    try { await dispatch(ws, sid, JSON.parse(raw.toString())); }
    catch (e) { sendWs(ws, "error", { message: e.message }); }
  });
  ws.on("close", () => {
    wsClients.delete(ws);
    setTimeout(() => { if (![...wsClients.values()].includes(sid)) sessions.delete(sid); }, 300_000);
  });
  ws.on("error", console.error);

  const apiOk = !!process.env.GROQ_API_KEY && process.env.GROQ_API_KEY !== "gsk_your_key_here";
  sendWs(ws, "connected", {
    sessionId: sid, model: getModel(), modelChain: MODEL_CHAIN,
    provider: "Groq (Free 🎉)", maxConcurrency: BATCH_CONCURRENCY,
    maxFileMb: MAX_FILE_MB, apiReady: apiOk, reverify: REVERIFY,
    version: "4.0.0",
    features: ["ai-chat","project-analysis","smart-queue","history","duplicate-detect",
               "dependency-graph","json-export","confidence-scores","rate-limiter",
               "auto-fallback","retry","hash-cache","file-watcher","reverify","html-reports","metrics"],
  });
  console.log(`[WS] ${sid.slice(0,8)} connected`);
});

function sendWs(ws, type, p = {}) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ type, ...p, ts: Date.now() }));
}
function bcast(sid, type, p = {}) {
  for (const [ws, s] of wsClients) if (s === sid) sendWs(ws, type, p);
}
function bcastAll(type, p = {}) { for (const ws of wsClients.keys()) sendWs(ws, type, p); }

// ═══════════════════════════════════════════════════════════════
// ACTION DISPATCHER
// ═══════════════════════════════════════════════════════════════
async function dispatch(ws, sid, msg) {
  const sess = sessions.get(sid);
  if (!sess) return;
  switch (msg.action) {
    case "ping":           sendWs(ws, "pong", { metrics: Metrics.snapshot() }); break;
    case "debug_file":     debugSingle(sid, sess.files.get(msg.fileId)); break;
    case "debug_all":      startBatch(sid, msg.fileIds); break;
    case "debug_priority": startSmartBatch(sid); break;
    case "pause_batch":    pauseBatch(sid); break;
    case "resume_batch":   resumeBatch(sid); break;
    case "cancel_file":    cancelFile(sid, msg.fileId); break;
    case "remove_file":    removeFile(sid, msg.fileId); break;
    case "clear_all":      clearSess(sid); break;
    case "retry_file":     retryFile(sid, msg.fileId); break;
    case "switch_model":   switchModel(sid, msg.model, ws); break;
    case "set_schedule":   setSchedule(sid, msg.schedule, ws); break;
    case "watch_path":     watchPath(sid, msg.watchPath, ws); break;
    case "unwatch":        stopWatch(msg.watchId, ws); break;
    case "get_files":      sendWs(ws, "files_list", { files: [...sess.files.values()].map(sf) }); break;
    case "get_metrics":    sendWs(ws, "metrics", { data: Metrics.snapshot() }); break;
    case "get_history":    sendWs(ws, "history", { entries: historyLog }); break;
    case "clear_cache":    cache.clear(); bcast(sid, "log", { level:"success", message:"🗑 Cache cleared" }); break;
    case "clear_history":  historyLog=[]; fsp.writeFile(HIST_FILE,"[]").catch(()=>{}); sendWs(ws,"history",{entries:[]}); break;

    // ── NEW ACTIONS ──────────────────────────────────────────
    case "chat":           await aiChat(sid, msg.message, ws); break;
    case "clear_chat":     chatHistory.set(sid, []); sendWs(ws, "chat_cleared", {}); break;
    case "project_analyze": await projectAnalyze(sid, ws); break;
    case "find_duplicates": await findDuplicates(sid, ws); break;
    case "dep_graph":      await depGraph(sid, ws); break;
    case "code_stats":     await codeStats(sid, ws); break;
    case "export_json":    await exportJson(sid, ws); break;
    case "get_report":     const url = await genHtmlReport(sid); sendWs(ws, "report_url", { url }); break;
    default: sendWs(ws, "error", { message: `Unknown action: ${msg.action}` });
  }
}

// ═══════════════════════════════════════════════════════════════
// FILE UTILS
// ═══════════════════════════════════════════════════════════════
function mkFile(name, content, extra = {}) {
  return {
    id: uuidv4(), name, lang: getLang(name),
    content, fixedContent: null,
    size: content.length, lines: content.split("\n").length,
    status: "queued", bugs: [], analysis: null,
    securityScore: null, qualityScore: null, complexityScore: null,
    confidence: null, modelUsed: null, reverifyStatus: null,
    debugMs: null, fromCache: false, fromWatcher: false,
    watchPath: null, hash: null, priority: 0,
    addedAt: Date.now(), startedAt: null, completedAt: null,
    errorMessage: null, streamProgress: 0, cancelled: false,
    ...extra,
  };
}

function sf(f) { // serialize file
  return {
    id:f.id, name:f.name, lang:f.lang, size:f.size, lines:f.lines,
    status:f.status, bugs:f.bugs||[], analysis:f.analysis||null,
    hasFixed:!!f.fixedContent, securityScore:f.securityScore,
    qualityScore:f.qualityScore, complexityScore:f.complexityScore,
    confidence:f.confidence, modelUsed:f.modelUsed,
    reverifyStatus:f.reverifyStatus, debugMs:f.debugMs,
    fromCache:f.fromCache||false, fromWatcher:f.fromWatcher||false,
    priority:f.priority||0, hash:f.hash,
    addedAt:f.addedAt, startedAt:f.startedAt, completedAt:f.completedAt,
    errorMessage:f.errorMessage||null, streamProgress:f.streamProgress||0,
  };
}

function setStatus(sid, fid, status, extra = {}) {
  const f = sessions.get(sid)?.files.get(fid);
  if (!f) return;
  Object.assign(f, { status, ...extra });
  bcast(sid, "file_updated", { fileId: fid, file: sf(f), status });
}

// ═══════════════════════════════════════════════════════════════
// ARCHIVE EXTRACTION
// ═══════════════════════════════════════════════════════════════
async function extractArchive(filePath, origName) {
  const ext   = getExt(origName);
  const lname = origName.toLowerCase();
  const out   = [];
  if (ext === "zip") {
    const zip = new AdmZip(filePath);
    for (const e of zip.getEntries()) {
      if (e.isDirectory) continue;
      try { const c = e.getData().toString("utf8"); if (c.trim()&&isCodeFile(e.entryName,c)) out.push({name:path.basename(e.entryName),content:c}); } catch {}
    }
  } else if (lname.endsWith(".tar.gz")||lname.endsWith(".tgz")) {
    out.push(...await extractTar(filePath, true));
  } else if (ext==="tar") {
    out.push(...await extractTar(filePath, false));
  } else if (ext==="gz") {
    const base = origName.slice(0,-3);
    if (isCodeFile(base)) {
      const c = await new Promise((res,rej) => {
        const chunks=[]; fs.createReadStream(filePath).pipe(zlib.createGunzip())
          .on("data",d=>chunks.push(d)).on("end",()=>res(Buffer.concat(chunks).toString("utf8"))).on("error",rej);
      });
      out.push({ name: base, content: c });
    }
  } else {
    try {
      const c = await fsp.readFile(filePath,"utf8");
      if (c.trim()) out.push({ name: origName, content: c });
    } catch {}
  }
  return out;
}

function extractTar(fp, gz) {
  return new Promise((res,rej) => {
    const files=[]; const ex=tar.extract();
    ex.on("entry",(h,stream,next) => {
      const chunks=[];
      if (h.type==="file") {
        stream.on("data",c=>chunks.push(c));
        stream.on("end",() => {
          try { const c=Buffer.concat(chunks).toString("utf8"); if(c.trim()&&isCodeFile(h.name,c)) files.push({name:path.basename(h.name),content:c}); } catch {}
          next();
        });
      } else { stream.resume(); stream.on("end",next); }
      stream.on("error",next);
    });
    ex.on("finish",()=>res(files)); ex.on("error",rej);
    const src=fs.createReadStream(fp);
    gz ? src.pipe(zlib.createGunzip()).pipe(ex) : src.pipe(ex);
  });
}

// ═══════════════════════════════════════════════════════════════
// HTTP ROUTES
// ═══════════════════════════════════════════════════════════════
app.get("/api/health", (_, res) => res.json({ status:"ok", ...Metrics.snapshot() }));
app.get("/api/metrics", (_, res) => res.json(Metrics.snapshot()));
app.get("/api/rate-limit", (_, res) => res.json(rl.status));
app.get("/api/models", (_, res) => res.json({
  current: getModel(), chain: MODEL_CHAIN,
  available: [
    { id:"llama-3.3-70b-versatile",       label:"Llama 3.3 70B ⭐ Best debugging", ctx:128000 },
    { id:"deepseek-r1-distill-llama-70b", label:"DeepSeek R1 70B 🧠 Best reasoning", ctx:128000 },
    { id:"llama-3.1-8b-instant",          label:"Llama 3.1 8B ⚡ Fastest", ctx:128000 },
    { id:"mixtral-8x7b-32768",            label:"Mixtral 8x7B 📄 Long context", ctx:32768 },
    { id:"gemma2-9b-it",                  label:"Gemma 2 9B 🪶 Lightweight", ctx:8192 },
  ],
}));
app.get("/api/history", (_, res) => res.json({ entries: historyLog }));

app.post("/api/upload", upload.array("files",50), async (req, res) => {
  const sid = req.headers["x-session-id"];
  if (!sid||!sessions.has(sid)) return res.status(400).json({ error:"Invalid session." });
  const sess = sessions.get(sid);
  if (!req.files?.length) return res.status(400).json({ error:"No files uploaded." });
  const added=[], errors=[];
  for (const up of req.files) {
    try {
      bcast(sid,"log",{level:"info",message:`📦 Extracting: ${up.originalname}`});
      const extracted = await extractArchive(up.path, up.originalname);
      if (!extracted.length) { errors.push(`Cannot read: ${up.originalname}`); await fsp.unlink(up.path).catch(()=>{}); continue; }
      for (const e of extracted) {
        // Auto-compute priority: longer files = more bugs = higher priority
        const priority = Math.min(10, Math.floor(e.content.split("\n").length / 50));
        const entry = mkFile(e.name, e.content, { priority });
        sess.files.set(entry.id, entry);
        added.push(sf(entry));
        bcast(sid,"file_added",{file:sf(entry)});
        bcast(sid,"log",{level:"success",message:`✅ ${e.name} (${entry.lines} lines, ${entry.lang}, priority:${priority})`});
      }
      if (getExt(up.originalname)!==getExt(extracted[0]?.name||"")) await fsp.unlink(up.path).catch(()=>{});
    } catch(err) {
      errors.push(`${up.originalname}: ${err.message}`);
      bcast(sid,"log",{level:"error",message:`❌ ${up.originalname}: ${err.message}`});
      await fsp.unlink(up.path).catch(()=>{});
    }
  }
  res.json({ success:true, added:added.length, errors, files:added });
});

app.get("/api/download/:sid/:fid", (req, res) => {
  const f = sessions.get(req.params.sid)?.files.get(req.params.fid);
  if (!f?.fixedContent) return res.status(404).json({ error:"No fix available" });
  res.setHeader("Content-Disposition", `attachment; filename="fixed_${f.name}"`);
  res.setHeader("Content-Type","text/plain;charset=utf-8");
  res.send(f.fixedContent);
});

app.get("/api/download-all/:sid", async (req, res) => {
  const sess = sessions.get(req.params.sid);
  if (!sess) return res.status(404).json({ error:"Session not found" });
  const fixed = [...sess.files.values()].filter(f=>f.fixedContent);
  if (!fixed.length) return res.status(400).json({ error:"No fixed files" });
  res.setHeader("Content-Type","application/zip");
  res.setHeader("Content-Disposition",`attachment; filename="debugged_${Date.now()}.zip"`);
  const arc = archiver("zip",{zlib:{level:9}});
  arc.pipe(res);
  for (const f of fixed) arc.append(f.fixedContent, {name:`fixed/${f.name}`});
  arc.append(genMdReport(fixed), {name:"DEBUG_REPORT.md"});
  arc.append(JSON.stringify(genJsonReport(fixed, sess),null,2), {name:"DEBUG_REPORT.json"});
  await arc.finalize();
});

app.get("/api/diff/:sid/:fid", (req, res) => {
  const f = sessions.get(req.params.sid)?.files.get(req.params.fid);
  if (!f) return res.status(404).json({ error:"File not found" });
  res.json({ original:f.content, fixed:f.fixedContent||f.content, lang:f.lang,
    bugs:f.bugs, analysis:f.analysis, securityScore:f.securityScore,
    qualityScore:f.qualityScore, complexityScore:f.complexityScore,
    confidence:f.confidence, modelUsed:f.modelUsed, reverifyStatus:f.reverifyStatus,
    fromCache:f.fromCache, priority:f.priority });
});

app.get("/api/export-json/:sid", (req, res) => {
  const sess = sessions.get(req.params.sid);
  if (!sess) return res.status(404).json({ error:"Session not found" });
  const report = genJsonReport([...sess.files.values()].filter(f=>f.fixedContent), sess);
  res.setHeader("Content-Disposition",`attachment; filename="debug_report_${Date.now()}.json"`);
  res.json(report);
});

app.get("/api/report/:sid", async (req, res) => {
  const url = await genHtmlReport(req.params.sid);
  if (!url) return res.status(404).json({ error:"No data" });
  res.redirect(url);
});

app.get("/api/stats/:sid", (req, res) => {
  const sess = sessions.get(req.params.sid);
  if (!sess) return res.status(404).json({ error:"Not found" });
  const files = [...sess.files.values()];
  res.json({
    total:files.length,
    queued:files.filter(f=>f.status==="queued").length,
    processing:files.filter(f=>f.status==="processing").length,
    fixed:files.filter(f=>f.status==="fixed").length,
    clean:files.filter(f=>f.status==="clean").length,
    error:files.filter(f=>f.status==="error").length,
    totalBugs:files.reduce((s,f)=>s+(f.bugs?.length||0),0),
    totalLines:files.reduce((s,f)=>s+f.lines,0),
    cacheHits:sess.stats.cacheHits,
  });
});

// Webhook
app.post("/webhook/:sid", express.json({ type:"*/*" }), async (req, res) => {
  const sess = sessions.get(req.params.sid);
  if (!sess) return res.status(404).json({ error:"Session not found" });
  if (WEBHOOK_SECRET) {
    const sig = req.headers["x-hub-signature-256"]||"";
    const exp = "sha256="+crypto.createHmac("sha256",WEBHOOK_SECRET).update(JSON.stringify(req.body)).digest("hex");
    if (sig!==exp) return res.status(401).json({ error:"Bad signature" });
  }
  const event = req.headers["x-github-event"]||"push";
  const repo  = req.body?.repository?.name||"unknown";
  const branch= req.body?.ref?.replace("refs/heads/","")||"unknown";
  const changed = (req.body?.commits||[]).flatMap(c=>[...(c.added||[]),...(c.modified||[])]).filter(isCodeFile);
  bcast(req.params.sid,"webhook_received",{event,repo,branch,changedFiles:changed.length,files:changed});
  bcast(req.params.sid,"log",{level:"info",message:`🪝 ${event}: ${repo}@${branch} — ${changed.length} changed`});
  res.json({ received:true, changedFiles:changed });
});

// ═══════════════════════════════════════════════════════════════
// GROQ CALL — Rate Limit + Retry + Auto Fallback
// ═══════════════════════════════════════════════════════════════
async function groqCall(messages, estTok, sid, fid, { stream=true, model=null }={}) {
  for (let attempt=0; attempt<5; attempt++) {
    await rl.acquire(estTok);
    const m = model || getModel();
    try {
      if (!stream) {
        const res = await groq.chat.completions.create({ model:m, max_tokens:GROQ_MAX_TOKENS, temperature:0.1, stream:false, messages });
        return { text: res.choices[0]?.message?.content||"", model:m };
      }
      let text="", tok=0;
      const s = await groq.chat.completions.create({ model:m, max_tokens:GROQ_MAX_TOKENS, temperature:0.05, stream:true, messages });
      for await (const chunk of s) {
        const delta = chunk.choices?.[0]?.delta?.content||"";
        text += delta; tok++;
        if (tok%25===0 && sid && fid) {
          const prog = Math.min(90, 5+Math.round((text.length/(GROQ_MAX_TOKENS*3))*85));
          bcast(sid,"stream_token",{fileId:fid,progress:prog,chars:text.length,model:m});
          setStatus(sid,fid,"processing",{streamProgress:prog});
        }
      }
      return { text, model:m };
    } catch(err) {
      const status = err?.status||err?.error?.status;
      if (status===429) {
        Metrics.rlHits++; activeModelIdx++; Metrics.fallbacks++;
        bcast(sid,"log",{level:"warn",message:`⚠️ Rate limit on ${m} → switching to ${getModel()} (attempt ${attempt+1})`});
        bcast(sid,"model_switched",{from:m,to:getModel(),reason:"rate_limit"});
        await sleep(Math.min(2000*(attempt+1),12000)); continue;
      }
      if (status>=500) { await sleep(1000*Math.pow(2,attempt)); continue; }
      if (status===401) throw new Error("Invalid GROQ_API_KEY");
      throw err;
    }
  }
  throw new Error("Max retries exceeded");
}

// ═══════════════════════════════════════════════════════════════
// ★ AI CHAT — Ask anything about your code
// ═══════════════════════════════════════════════════════════════
async function aiChat(sid, userMsg, ws) {
  if (!userMsg?.trim()) return;
  const sess = sessions.get(sid);
  if (!sess) return;

  Metrics.chatCalls++;
  const hist = chatHistory.get(sid)||[];

  // Build context: include fixed files as code context
  const files = [...sess.files.values()];
  const fileContext = files.slice(0,5).map(f =>
    `File: ${f.name} (${f.lang}, ${f.lines} lines, ${f.bugs?.length||0} bugs)\n` +
    (f.fixedContent||f.content).slice(0,800) + "\n..."
  ).join("\n\n");

  hist.push({ role:"user", content: userMsg });
  chatHistory.set(sid, hist);

  sendWs(ws, "chat_thinking", { message: userMsg });

  try {
    const messages = [
      {
        role:"system",
        content:`You are an expert code assistant helping a developer debug their project.
You have access to their uploaded files. Answer concisely and technically.
Be direct, use code examples when helpful. Format code blocks with language tags.

CURRENT PROJECT CONTEXT:
${fileContext || "No files uploaded yet."}

Total files: ${files.length} | Total bugs found: ${files.reduce((s,f)=>s+(f.bugs?.length||0),0)}`
      },
      ...hist.slice(-12), // last 12 turns for context
    ];

    const { text, model } = await groqCall(messages, 1000, sid, null, { stream:false });
    hist.push({ role:"assistant", content: text });
    chatHistory.set(sid, hist.slice(-24)); // keep last 24

    sendWs(ws, "chat_response", { message: text, model, userMsg });
    bcast(sid, "log", { level:"info", message:`💬 Chat: ${userMsg.slice(0,60)}...` });
  } catch(err) {
    sendWs(ws, "chat_error", { message: err.message });
    bcast(sid, "log", { level:"error", message:`❌ Chat error: ${err.message}` });
  }
}

// ═══════════════════════════════════════════════════════════════
// ★ PROJECT ANALYSIS — Cross-file bugs, architecture review
// ═══════════════════════════════════════════════════════════════
async function projectAnalyze(sid, ws) {
  const sess = sessions.get(sid);
  if (!sess) return;
  const files = [...sess.files.values()];
  if (!files.length) { sendWs(ws,"error",{message:"No files to analyze"}); return; }

  Metrics.projectAnalyses++;
  bcast(sid,"log",{level:"info",message:`🔬 Project analysis: ${files.length} files...`});
  bcast(sid,"project_analyzing",{});

  const fileSummaries = files.map(f =>
    `${f.name} (${f.lang}, ${f.lines} lines, ${f.bugs?.length||0} existing bugs):\n${(f.fixedContent||f.content).slice(0,500)}...`
  ).join("\n\n---\n\n");

  const messages = [
    { role:"system", content:"You are a senior software architect. Respond ONLY with valid JSON." },
    { role:"user", content:`Analyze this entire project holistically. Find cross-file issues.

PROJECT FILES:
${fileSummaries}

Return ONLY this JSON:
{
  "projectType": "<what type of project this is>",
  "architecture": "<architectural pattern detected>",
  "crossFileIssues": [
    { "severity":"critical|high|medium|low", "description":"<issue>", "files":["file1","file2"], "recommendation":"<fix>" }
  ],
  "unusedExports": ["<function/class that seems unused>"],
  "circularDeps": ["<suspected circular dependency>"],
  "securityHotspots": ["<files with highest security risk>"],
  "recommendations": ["<top improvement>"],
  "overallHealthScore": <0-100>,
  "summary": "<3-4 sentence project overview>"
}` }
  ];

  try {
    const { text, model } = await groqCall(messages, 2000, sid, null, { stream:false });
    const first = text.indexOf("{"), last = text.lastIndexOf("}");
    const result = JSON.parse(text.slice(first, last+1));

    sendWs(ws, "project_analysis", { result, model });
    bcast(sid, "log", { level:"success", message:`🏗️ Project: ${result.projectType||"Unknown"} | Health: ${result.overallHealthScore}/100 | ${result.crossFileIssues?.length||0} cross-file issues` });
    if (result.summary) bcast(sid,"log",{level:"info",message:`📋 ${result.summary}`});

    await appendHistory({ type:"project_analysis", files:files.length, health:result.overallHealthScore, issues:result.crossFileIssues?.length||0, model });
  } catch(err) {
    sendWs(ws, "error", { message:`Project analysis failed: ${err.message}` });
    bcast(sid,"log",{level:"error",message:`❌ Project analysis: ${err.message}`});
  }
}

// ═══════════════════════════════════════════════════════════════
// ★ DUPLICATE CODE DETECTOR
// ═══════════════════════════════════════════════════════════════
async function findDuplicates(sid, ws) {
  const sess = sessions.get(sid);
  if (!sess) return;
  const files = [...sess.files.values()];
  if (files.length < 2) { sendWs(ws,"error",{message:"Need at least 2 files to find duplicates"}); return; }

  bcast(sid,"log",{level:"info",message:"🔍 Scanning for duplicate/similar code..."});

  // Simple n-gram hash approach: extract 6-line windows and compare
  const windows = new Map(); // hash → [{file, lineStart}]
  const dupes = [];
  const WINDOW = 6;

  for (const f of files) {
    const lines = f.content.split("\n").map(l=>l.trim()).filter(l=>l && !l.startsWith("//") && !l.startsWith("#") && !l.startsWith("*"));
    for (let i = 0; i <= lines.length - WINDOW; i++) {
      const block = lines.slice(i, i+WINDOW).join("\n");
      if (block.length < 60) continue; // too short
      const h = md5(block);
      if (!windows.has(h)) windows.set(h, []);
      const existing = windows.get(h);
      // Check if already from same file
      if (!existing.find(e => e.file === f.name)) {
        existing.push({ file: f.name, lineStart: i+1, preview: block.slice(0,100) });
      }
    }
  }

  for (const [, locs] of windows) {
    if (locs.length >= 2) {
      dupes.push({ files: locs.map(l=>l.file), lineStarts: locs.map(l=>l.lineStart), preview: locs[0].preview });
    }
  }

  // Deduplicate
  const seen = new Set();
  const unique = dupes.filter(d => {
    const k = d.files.sort().join("|")+d.preview.slice(0,40);
    if (seen.has(k)) return false;
    seen.add(k); return true;
  }).slice(0,20);

  sendWs(ws, "duplicates", { found: unique.length, items: unique });
  bcast(sid,"log",{level: unique.length?"warn":"success", message:`${unique.length?"🔁":"✅"} Duplicates: ${unique.length} code blocks found across ${files.length} files`});
}

// ═══════════════════════════════════════════════════════════════
// ★ DEPENDENCY GRAPH
// ═══════════════════════════════════════════════════════════════
async function depGraph(sid, ws) {
  const sess = sessions.get(sid);
  if (!sess) return;
  const files = [...sess.files.values()];
  bcast(sid,"log",{level:"info",message:"🕸 Building dependency graph..."});

  const nodes = [];
  const edges = [];
  const fileNames = new Set(files.map(f=>f.name));

  for (const f of files) {
    nodes.push({ id:f.id, name:f.name, lang:f.lang, lines:f.lines, bugs:f.bugs?.length||0, size:f.size });

    // Extract imports/requires
    const importPatterns = [
      /import\s+.*?from\s+['"](.+?)['"]/g,
      /require\s*\(\s*['"](.+?)['"]\s*\)/g,
      /from\s+['"](.+?)['"]\s+import/g,
      /import\s+['"](.+?)['"]/g,
      /#include\s+["<](.+?)[">]/g,
      /use\s+(.+?);/g,
    ];

    for (const pat of importPatterns) {
      let m;
      while ((m = pat.exec(f.content)) !== null) {
        const dep = m[1];
        // Check if it's one of our files
        const target = files.find(tf => tf.name.includes(dep) || dep.includes(tf.name.replace(/\..+$/,"")));
        if (target && target.id !== f.id) {
          edges.push({ from:f.id, to:target.id, fromName:f.name, toName:target.name });
        } else if (!dep.startsWith(".") && dep.length < 50) {
          // External dependency
          edges.push({ from:f.id, to:`ext:${dep}`, fromName:f.name, toName:dep, external:true });
        }
      }
    }
  }

  // Find external deps
  const extDeps = [...new Set(edges.filter(e=>e.external).map(e=>e.toName))];
  for (const d of extDeps) {
    nodes.push({ id:`ext:${d}`, name:d, lang:"External", external:true, lines:0, bugs:0, size:0 });
  }

  sendWs(ws, "dep_graph", { nodes, edges, externalDeps:extDeps });
  bcast(sid,"log",{level:"success",message:`🕸 Graph: ${nodes.length} nodes, ${edges.length} edges, ${extDeps.length} external deps`});
}

// ═══════════════════════════════════════════════════════════════
// ★ CODE STATS
// ═══════════════════════════════════════════════════════════════
async function codeStats(sid, ws) {
  const sess = sessions.get(sid);
  if (!sess) return;
  const files = [...sess.files.values()];

  const stats = {
    totalFiles: files.length,
    totalLines: files.reduce((s,f)=>s+f.lines,0),
    totalSize: files.reduce((s,f)=>s+f.size,0),
    totalBugs: files.reduce((s,f)=>s+(f.bugs?.length||0),0),
    byLang: {},
    avgBugDensity: 0,
    mostBuggyFile: null,
    largestFile: null,
    mostComplex: null,
    emptyLines: 0,
    commentLines: 0,
    codeLines: 0,
  };

  let maxBugs = -1, maxLines = -1, maxComplex = -1;

  for (const f of files) {
    if (!stats.byLang[f.lang]) stats.byLang[f.lang]={ files:0, lines:0, bugs:0, avgBugPer100Lines:0 };
    const l = stats.byLang[f.lang];
    l.files++; l.lines+=f.lines; l.bugs+=f.bugs?.length||0;
    l.avgBugPer100Lines = l.lines>0 ? +((l.bugs/l.lines)*100).toFixed(2) : 0;

    // Count line types
    const lines = f.content.split("\n");
    for (const line of lines) {
      const t = line.trim();
      if (!t) stats.emptyLines++;
      else if (t.startsWith("//") || t.startsWith("#") || t.startsWith("*") || t.startsWith("/*")) stats.commentLines++;
      else stats.codeLines++;
    }

    if ((f.bugs?.length||0) > maxBugs) { maxBugs=f.bugs?.length||0; stats.mostBuggyFile={name:f.name,bugs:maxBugs,lang:f.lang}; }
    if (f.lines > maxLines) { maxLines=f.lines; stats.largestFile={name:f.name,lines:f.lines,lang:f.lang}; }
    if ((f.complexityScore||0) > maxComplex) { maxComplex=f.complexityScore||0; stats.mostComplex={name:f.name,score:maxComplex,lang:f.lang}; }
  }

  stats.avgBugDensity = stats.totalLines>0 ? +((stats.totalBugs/stats.totalLines)*100).toFixed(2) : 0;
  stats.commentRatio = stats.totalLines>0 ? +(stats.commentLines/stats.totalLines*100).toFixed(1) : 0;

  sendWs(ws, "code_stats", { stats });
  bcast(sid,"log",{level:"success",message:`📊 Stats: ${stats.totalLines.toLocaleString()} lines | ${stats.totalFiles} files | ${stats.avgBugDensity} bugs/100 lines`});
}

// ═══════════════════════════════════════════════════════════════
// ★ JSON EXPORT
// ═══════════════════════════════════════════════════════════════
function genJsonReport(files, sess) {
  return {
    meta: { generatedAt: new Date().toISOString(), version:"4.0.0", model:getModel(), provider:"Groq (Free)", sessionId:sess.id },
    summary: {
      totalFiles: files.length,
      totalBugs: files.reduce((s,f)=>s+(f.bugs?.length||0),0),
      totalLines: files.reduce((s,f)=>s+f.lines,0),
      avgSecurityScore: files.filter(f=>f.securityScore!=null).reduce((s,f,_,a)=>s+f.securityScore/a.length,0),
      avgQualityScore: files.filter(f=>f.qualityScore!=null).reduce((s,f,_,a)=>s+f.qualityScore/a.length,0),
      severityBreakdown: {
        critical: files.reduce((s,f)=>s+(f.bugs?.filter(b=>b.severity==="critical").length||0),0),
        high:     files.reduce((s,f)=>s+(f.bugs?.filter(b=>b.severity==="high").length||0),0),
        medium:   files.reduce((s,f)=>s+(f.bugs?.filter(b=>b.severity==="medium").length||0),0),
        low:      files.reduce((s,f)=>s+(f.bugs?.filter(b=>b.severity==="low").length||0),0),
      }
    },
    files: files.map(f => ({
      name:f.name, lang:f.lang, lines:f.lines, status:f.status,
      scores: { security:f.securityScore, quality:f.qualityScore, complexity:f.complexityScore },
      model:f.modelUsed, fromCache:f.fromCache, debugMs:f.debugMs,
      analysis:f.analysis, reverifyStatus:f.reverifyStatus,
      bugs:f.bugs||[],
    }))
  };
}

async function exportJson(sid, ws) {
  const sess = sessions.get(sid);
  const files = [...(sess?.files.values()||[])];
  const report = genJsonReport(files.filter(f=>f.fixedContent||f.status==="clean"), sess||{id:sid});
  sendWs(ws, "json_export", { report, url:`/api/export-json/${sid}` });
  bcast(sid,"log",{level:"success",message:"📤 JSON report ready for export"});
}

// ═══════════════════════════════════════════════════════════════
// SMART QUEUE — Priority-based processing
// ═══════════════════════════════════════════════════════════════
async function startSmartBatch(sid) {
  const sess = sessions.get(sid);
  if (!sess) return;
  // Sort by priority DESC, then by lines DESC (bigger files = more bugs)
  const toProcess = [...sess.files.values()]
    .filter(f=>["queued","error"].includes(f.status))
    .sort((a,b) => (b.priority||0)-(a.priority||0) || b.lines-a.lines);

  if (!toProcess.length) { bcast(sid,"log",{level:"warn",message:"⚠️ No files in queue"}); return; }

  bcast(sid,"log",{level:"success",message:`🎯 Smart Queue: ${toProcess.length} files (priority-sorted)`});
  toProcess.forEach((f,i) => bcast(sid,"log",{level:"info",message:`  ${i+1}. ${f.name} (priority:${f.priority||0}, ${f.lines} lines)`}));

  await startBatch(sid, toProcess.map(f=>f.id));
}

// ═══════════════════════════════════════════════════════════════
// BATCH ENGINE
// ═══════════════════════════════════════════════════════════════
async function startBatch(sid, fileIds) {
  const sess = sessions.get(sid);
  if (!sess) return;
  const toProcess = fileIds
    ? fileIds.map(id=>sess.files.get(id)).filter(Boolean)
    : [...sess.files.values()].filter(f=>["queued","error"].includes(f.status));
  if (!toProcess.length) { bcast(sid,"log",{level:"warn",message:"⚠️ No files to process"}); return; }

  const qs = { paused:false, cancelled:false, current:0, total:toProcess.length };
  debugQueues.set(sid, qs);
  bcast(sid,"batch_started",{total:toProcess.length});
  bcast(sid,"log",{level:"success",message:`🚀 Batch: ${toProcess.length} files | ${getModel()} | concurrency:${BATCH_CONCURRENCY}`});

  const queue = [...toProcess];
  const runNext = async () => {
    if (!queue.length||qs.cancelled) return;
    while (qs.paused) await sleep(500);
    const f = queue.shift(); if (!f) return;
    qs.current++;
    bcast(sid,"batch_progress",{current:qs.current,total:qs.total,fileId:f.id});
    await debugSingle(sid, f);
    await runNext();
  };
  await Promise.all(Array(Math.min(BATCH_CONCURRENCY,toProcess.length)).fill(null).map(()=>runNext()));

  if (!qs.cancelled) {
    const total = [...sess.files.values()].reduce((s,f)=>s+(f.bugs?.length||0),0);
    bcast(sid,"batch_complete",{total:toProcess.length, totalBugs:total});
    bcast(sid,"log",{level:"success",message:`🏁 Done! ${toProcess.length} files | ${total} bugs fixed | avg ${Metrics.avgMs}ms/file`});
    const url = await genHtmlReport(sid);
    if (url) bcast(sid,"report_ready",{url});
    await appendHistory({ type:"batch", files:toProcess.length, bugs:total, model:getModel(), avgMs:Metrics.avgMs });
  }
  debugQueues.delete(sid);
}

// ═══════════════════════════════════════════════════════════════
// DEBUG SINGLE FILE
// ═══════════════════════════════════════════════════════════════
async function debugSingle(sid, f) {
  if (!f||f.cancelled) return;
  const apiKey = process.env.GROQ_API_KEY;
  if (!apiKey||apiKey==="gsk_your_key_here") {
    setStatus(sid,f.id,"error",{errorMessage:"GROQ_API_KEY not configured!"});
    bcast(sid,"log",{level:"error",message:"❌ Set GROQ_API_KEY in .env | Free key: https://console.groq.com/keys"});
    return;
  }

  // Cache check
  const { h, r: cached } = getCached(f.content);
  f.hash = h;
  if (cached) {
    const sess = sessions.get(sid);
    if (sess) sess.stats.cacheHits++;
    Metrics.cacheHits++;
    Object.assign(f, { bugs:cached.bugs, fixedContent:cached.fixedCode, analysis:cached.analysis,
      securityScore:cached.securityScore, qualityScore:cached.qualityScore,
      complexityScore:cached.complexityScore, confidence:cached.confidence,
      fromCache:true, completedAt:Date.now() });
    const status = f.bugs.length===0 ? "clean":"fixed";
    setStatus(sid,f.id,status,{ bugs:f.bugs, analysis:f.analysis, fixedContent:f.fixedContent,
      securityScore:f.securityScore, qualityScore:f.qualityScore, complexityScore:f.complexityScore,
      confidence:f.confidence, completedAt:f.completedAt, streamProgress:100, fromCache:true });
    bcast(sid,"log",{level:"success",message:`⚡ Cache: ${f.name} (${f.bugs.length} bugs) — instant!`});
    return;
  }

  f.startedAt = Date.now();
  setStatus(sid,f.id,"processing",{streamProgress:5});
  bcast(sid,"log",{level:"info",message:`🔍 Analyzing: ${f.name} (${f.lines} lines, ${f.lang}, priority:${f.priority||0})`});

  try {
    const estTok = Math.min(Math.ceil(f.content.length/3), GROQ_MAX_TOKENS);
    const messages = [
      { role:"system", content:"You are an elite code debugger. Output ONLY raw valid JSON. No markdown. No backticks. No text outside JSON." },
      { role:"user", content:buildPrompt(f) },
    ];
    const { text, model } = await groqCall(messages, estTok, sid, f.id);
    const result = parseResponse(text, f.content);

    f.completedAt  = Date.now();
    f.debugMs      = f.completedAt - f.startedAt;
    f.bugs         = result.bugs||[];
    f.fixedContent = result.fixedCode||f.content;
    f.analysis     = result.summary||"";
    f.securityScore= result.securityScore;
    f.qualityScore = result.qualityScore;
    f.complexityScore=result.complexityScore;
    f.confidence   = result.avgConfidence;
    f.modelUsed    = model;
    f.fromCache    = false;

    setCache(h, { bugs:f.bugs, fixedCode:f.fixedContent, analysis:f.analysis,
      securityScore:f.securityScore, qualityScore:f.qualityScore,
      complexityScore:f.complexityScore, confidence:f.confidence });

    const status = f.bugs.length===0 ? "clean":"fixed";
    setStatus(sid,f.id,status,{
      bugs:f.bugs, analysis:f.analysis, fixedContent:f.fixedContent,
      completedAt:f.completedAt, streamProgress:100,
      securityScore:f.securityScore, qualityScore:f.qualityScore,
      complexityScore:f.complexityScore, confidence:f.confidence,
      modelUsed:model, debugMs:f.debugMs,
    });

    const sess = sessions.get(sid);
    if (sess) { sess.stats.processed++; sess.stats.bugs+=f.bugs.length; if(status==="fixed") sess.stats.fixed++; }
    Metrics.record(f, f.debugMs);

    bcast(sid,"log",{level:status==="clean"?"success":"warn",
      message:`${status==="clean"?"✅":"🔧"} ${f.name}: ${f.bugs.length} bugs | ${(f.debugMs/1000).toFixed(1)}s | 🦙${model.split("-")[0]}`});
    if (f.analysis) bcast(sid,"log",{level:"info",message:`📋 ${f.analysis}`});
    if (f.securityScore!=null) {
      const e = f.securityScore>=80?"🟢":f.securityScore>=50?"🟡":"🔴";
      bcast(sid,"log",{level:"info",message:`${e} Security:${f.securityScore} Quality:${f.qualityScore} Complexity:${f.complexityScore} Confidence:${f.confidence}%`});
    }

    await appendHistory({ type:"file", name:f.name, lang:f.lang, bugs:f.bugs.length,
      security:f.securityScore, quality:f.qualityScore, ms:f.debugMs, model });

    if (REVERIFY && f.bugs.length>0) setTimeout(()=>reverify(sid,f), 1500);

  } catch(err) {
    const msg = err?.error?.message||err.message||String(err);
    setStatus(sid,f.id,"error",{errorMessage:msg,streamProgress:0});
    bcast(sid,"log",{level:"error",message:`❌ ${f.name}: ${msg}`});
  }
}

// ═══════════════════════════════════════════════════════════════
// PROMPT BUILDER
// ═══════════════════════════════════════════════════════════════
function buildPrompt(f) {
  const numbered = f.content.split("\n").map((l,i)=>`${String(i+1).padStart(5)} | ${l}`).join("\n");
  return `You are the world's best ${f.lang} debugger (25+ years experience). Analyze every single line.

FIND ALL BUGS:
- Null/undefined dereferences, uninitialized variables
- Logic errors, off-by-one, wrong conditions
- Memory/resource leaks, unclosed handles
- Race conditions, deadlocks, async mistakes
- SQLi, XSS, path traversal, CSRF, injection attacks
- Unhandled errors, swallowed exceptions
- Type errors, implicit conversions
- Infinite loops, bad recursion, stack overflow risk
- Dead code, unreachable branches
- API misuse, deprecated functions
- Integer overflow, buffer issues
- Performance bottlenecks, N+1 queries
- Hardcoded secrets, credentials in code
- Insecure randomness, weak crypto

RULES:
1. fixedCode = COMPLETE file, every line, all fixes. Never truncate. Never "// rest of code here"
2. Fix EVERY bug. No exceptions.
3. confidence = how sure you are 0-100 for each bug
4. Return ONLY raw JSON. Zero markdown. Zero backticks.

{
  "bugs": [
    {
      "line": <int_or_null>,
      "severity": "critical|high|medium|low",
      "type": "<BugType>",
      "description": "<technical description>",
      "code_snippet": "<bad code>",
      "fix": "<what was changed>",
      "confidence": <0-100>
    }
  ],
  "fixedCode": "<COMPLETE corrected ${f.lang} code>",
  "summary": "<2-3 sentence technical summary>",
  "security_score": <0-100>,
  "quality_score": <0-100>,
  "complexity_score": <0-100>,
  "avg_confidence": <average confidence of all bugs 0-100>
}

SOURCE (${f.lang}, ${f.lines} lines):
${numbered}`;
}

// ═══════════════════════════════════════════════════════════════
// RESPONSE PARSER
// ═══════════════════════════════════════════════════════════════
function parseResponse(raw, orig) {
  let text = raw.trim().replace(/^```(?:json)?\s*/im,"").replace(/\s*```\s*$/im,"");
  const first=text.indexOf("{"), last=text.lastIndexOf("}");
  if (first===-1||last===-1) return {bugs:[],fixedCode:orig,summary:"Parse error"};
  try {
    const p = JSON.parse(text.slice(first,last+1));
    return {
      bugs:           Array.isArray(p.bugs)?p.bugs:[],
      fixedCode:      p.fixedCode||orig,
      summary:        p.summary||"",
      securityScore:  p.security_score??null,
      qualityScore:   p.quality_score??null,
      complexityScore:p.complexity_score??null,
      avgConfidence:  p.avg_confidence??null,
    };
  } catch { return {bugs:[],fixedCode:orig,summary:"Partial parse"}; }
}

// ═══════════════════════════════════════════════════════════════
// RE-VERIFICATION
// ═══════════════════════════════════════════════════════════════
async function reverify(sid, f) {
  try {
    const { text } = await groqCall([
      { role:"system", content:"Code reviewer. Return ONLY JSON." },
      { role:"user", content:`Scan this FIXED ${f.lang} code for remaining critical/high bugs.
Return ONLY: {"remainingBugs":[{"line":<n>,"severity":"critical|high","description":"<desc>"}],"verified":<bool>}
CODE:\n${(f.fixedContent||"").slice(0,3000)}` },
    ], 800, sid, null, { stream:false });
    const first=text.indexOf("{"), last=text.lastIndexOf("}");
    const r = JSON.parse(text.slice(first,last+1));
    const status = r.verified&&!r.remainingBugs?.length ? "verified_clean":"verified_issues";
    setStatus(sid, f.id, f.status, { reverifyStatus:status });
    bcast(sid,"log",{level:status==="verified_clean"?"success":"warn",
      message:`${status==="verified_clean"?"✅ Verified clean":"⚠️ Re-verify issues"}: ${f.name} (${r.remainingBugs?.length||0} remaining)`});
    bcast(sid,"file_reverified",{fileId:f.id, status, remaining:r.remainingBugs?.length||0, details:r.remainingBugs||[]});
  } catch(e) {
    bcast(sid,"log",{level:"warn",message:`⚠️ Reverify skipped: ${e.message}`});
  }
}

// ═══════════════════════════════════════════════════════════════
// BATCH CONTROLS
// ═══════════════════════════════════════════════════════════════
function pauseBatch(sid) { const q=debugQueues.get(sid); if(q) q.paused=true; bcast(sid,"batch_paused",{}); bcast(sid,"log",{level:"warn",message:"⏸ Paused"}); }
function resumeBatch(sid) { const q=debugQueues.get(sid); if(q){q.paused=false;bcast(sid,"batch_resumed",{});}else{const s=sessions.get(sid);if(s)startBatch(sid);} bcast(sid,"log",{level:"success",message:"▶ Resumed"}); }
function cancelFile(sid,fid) { const f=sessions.get(sid)?.files.get(fid); if(f) f.cancelled=true; }
function removeFile(sid,fid) { sessions.get(sid)?.files.delete(fid); bcast(sid,"file_removed",{fileId:fid}); }
function clearSess(sid) { const s=sessions.get(sid);if(!s)return; s.files.clear(); s.stats={processed:0,bugs:0,fixed:0,cacheHits:0}; bcast(sid,"session_cleared",{}); bcast(sid,"log",{level:"warn",message:"🗑 Cleared"}); }
function retryFile(sid,fid) { const f=sessions.get(sid)?.files.get(fid); if(!f)return; f.cancelled=false;f.errorMessage=null; setStatus(sid,fid,"queued",{cancelled:false,errorMessage:null}); debugSingle(sid,f); }
function switchModel(sid,modelId,ws) { const i=MODEL_CHAIN.indexOf(modelId); activeModelIdx=i>=0?i:0; if(i<0)MODEL_CHAIN.unshift(modelId); sendWs(ws,"model_switched",{model:getModel()}); bcast(sid,"log",{level:"success",message:`🔄 Model: ${getModel()}`}); }

// ═══════════════════════════════════════════════════════════════
// FILE WATCHER
// ═══════════════════════════════════════════════════════════════
function watchPath(sid, watchPath, ws) {
  try {
    const absPath = path.resolve(watchPath||DIRS.watched);
    if (!fs.existsSync(absPath)) fs.mkdirSync(absPath,{recursive:true});
    const wid = uuidv4();
    const debounce = {};
    const w = fs.watch(absPath,{recursive:true},async(_,filename)=>{
      if (!filename) return;
      const fp = path.join(absPath,filename);
      if (!isCodeFile(filename)) return;
      clearTimeout(debounce[filename]);
      debounce[filename] = setTimeout(async()=>{
        try {
          const content = await fsp.readFile(fp,"utf8").catch(()=>null);
          if (!content?.trim()) return;
          const sess = sessions.get(sid); if(!sess) return;
          let existing = [...sess.files.values()].find(f=>f.watchPath===fp);
          if (existing) {
            Object.assign(existing,{content,fixedContent:null,status:"queued",bugs:[],analysis:null,streamProgress:0,cancelled:false});
            setStatus(sid,existing.id,"queued",{content,fixedContent:null,bugs:[],analysis:null});
            bcast(sid,"log",{level:"info",message:`👁 Changed: ${filename}`});
          } else {
            const entry = mkFile(filename,content,{fromWatcher:true,watchPath:fp});
            sess.files.set(entry.id,entry);
            bcast(sid,"file_added",{file:sf(entry)});
            bcast(sid,"log",{level:"success",message:`👁 New: ${filename}`});
          }
          const target=[...sess.files.values()].find(f=>f.watchPath===fp);
          if(target) debugSingle(sid,target);
        } catch(e){ bcast(sid,"log",{level:"warn",message:`👁 Watch err: ${e.message}`}); }
      },500);
    });
    watchers.set(wid,{w,sid,path:absPath});
    sendWs(ws,"watch_started",{watchId:wid,path:absPath});
    bcast(sid,"log",{level:"success",message:`👁 Watching: ${absPath}`});
  } catch(e){ sendWs(ws,"error",{message:`Watch failed: ${e.message}`}); }
}
function stopWatch(wid,ws) { const w=watchers.get(wid); if(!w){sendWs(ws,"error",{message:"Not found"});return;} w.w.close(); watchers.delete(wid); sendWs(ws,"watch_stopped",{watchId:wid}); }

// ═══════════════════════════════════════════════════════════════
// SCHEDULING
// ═══════════════════════════════════════════════════════════════
function setSchedule(sid, sched, ws) {
  if (cronJobs.has(sid)) { cronJobs.get(sid).stop(); cronJobs.delete(sid); }
  if (!sched.enabled) { sendWs(ws,"schedule_updated",{enabled:false}); return; }
  let expr;
  if (sched.unit==="minutes") expr=`*/${Math.max(1,sched.interval)} * * * *`;
  else if (sched.unit==="hours") expr=`0 */${Math.max(1,sched.interval)} * * *`;
  else { const [h,m]=(sched.time||"02:00").split(":"); expr=`${m||0} ${h||2} * * *`; }
  try {
    const job = cron.schedule(expr,()=>{ bcast(sid,"log",{level:"info",message:`⏰ Scheduled run (${new Date().toLocaleTimeString()})`}); startBatch(sid); });
    cronJobs.set(sid,job);
    sendWs(ws,"schedule_updated",{enabled:true,cron:expr});
    bcast(sid,"log",{level:"success",message:`📅 Schedule: every ${sched.interval} ${sched.unit} [${expr}]`});
  } catch(e){ sendWs(ws,"error",{message:`Schedule error: ${e.message}`}); }
}

// ═══════════════════════════════════════════════════════════════
// HTML REPORT
// ═══════════════════════════════════════════════════════════════
function esc(s){return String(s||"").replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;");}
function lIcon(n){const m={js:"🟨",jsx:"⚛️",ts:"🔷",tsx:"⚛️",py:"🐍",java:"☕",cpp:"⚙️",c:"⚙️",cs:"🔷",go:"🐹",rs:"🦀",rb:"💎",php:"🐘",html:"🌐",css:"🎨",json:"📋",sh:"🖥️",sql:"🗄️",vue:"💚",dart:"💙",tf:"🏗️"};return m[getExt(n)]||"📄";}

async function genHtmlReport(sid) {
  const sess = sessions.get(sid);
  if (!sess) return null;
  const files = [...sess.files.values()].filter(f=>["fixed","clean"].includes(f.status));
  if (!files.length) return null;
  const totalBugs=files.reduce((s,f)=>s+(f.bugs?.length||0),0);
  const sc={critical:0,high:0,medium:0,low:0};
  files.forEach(f=>f.bugs?.forEach(b=>{if(sc[b.severity]!==undefined)sc[b.severity]++;}));
  const avgSec=files.filter(f=>f.securityScore!=null).reduce((s,f,_,a)=>s+f.securityScore/a.length,0)||0;
  const avgQual=files.filter(f=>f.qualityScore!=null).reduce((s,f,_,a)=>s+f.qualityScore/a.length,0)||0;

  const fileCards = files.map(f=>{
    const dur=f.debugMs?`${(f.debugMs/1000).toFixed(1)}s`:"—";
    const bugRows=(f.bugs||[]).map(b=>`<tr class="s-${b.severity}"><td><span class="badge ${b.severity}">${b.severity}</span></td><td>${b.line||"—"}</td><td>${esc(b.type||"")}</td><td>${esc(b.description)}</td><td class="conf">${b.confidence!=null?b.confidence+"%":"—"}</td><td><code>${esc(b.fix||"")}</code></td></tr>`).join("");
    const bars=[{l:"Security",v:f.securityScore,c:f.securityScore>=70?"#10b981":f.securityScore>=40?"#f59e0b":"#ef4444"},{l:"Quality",v:f.qualityScore,c:f.qualityScore>=70?"#3b82f6":"#f59e0b"},{l:"Complexity",v:f.complexityScore,c:f.complexityScore<=40?"#10b981":f.complexityScore<=70?"#f59e0b":"#ef4444"}].filter(x=>x.v!=null).map(x=>`<div class="sbar"><span class="slbl">${x.l}</span><div class="strk"><div class="sfil" style="width:${x.v}%;background:${x.c}"></div></div><span class="sval">${x.v}/100</span></div>`).join("");
    return `<div class="fc"><div class="fh"><div class="ft"><span>${lIcon(f.name)}</span><strong>${esc(f.name)}</strong><span class="lb">${esc(f.lang)}</span>${f.fromCache?'<span class="cb">⚡ Cached</span>':""} ${f.reverifyStatus==="verified_clean"?'<span class="vb">✅ Verified</span>':""}</div><div class="fmeta"><span>${f.lines} lines · ${dur}</span>${f.modelUsed?`<span class="ml">🦙 ${f.modelUsed.split("-").slice(0,3).join("-")}</span>`:""} ${f.confidence!=null?`<span class="cnf">Confidence: ${f.confidence}%</span>`:""}<span class="bc">${f.bugs?.length||0} issue${f.bugs?.length!==1?"s":""}</span></div></div>${bars?`<div class="bars">${bars}</div>`:""} ${f.analysis?`<p class="an">📋 ${esc(f.analysis)}</p>`:""} ${bugRows?`<table class="bt"><thead><tr><th>Severity</th><th>Line</th><th>Type</th><th>Description</th><th>Confidence</th><th>Fix</th></tr></thead><tbody>${bugRows}</tbody></table>`:'<p class="ok">✅ No bugs found</p>'}</div>`;
  }).join("");

  const html=`<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>AI Debug Report v4.0</title>
<style>*{box-sizing:border-box;margin:0;padding:0}body{background:#0a0c10;color:#e2e8f0;font-family:'Segoe UI',sans-serif;font-size:14px}
.hdr{background:linear-gradient(135deg,#1e1b4b,#0f172a);border-bottom:1px solid #312e81;padding:28px 36px}.hdr h1{font-size:26px;font-weight:800;color:#fff}.hdr .sub{color:#818cf8;font-size:13px;margin-top:4px}
.sg{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:12px;padding:20px 36px;background:#0d1117;border-bottom:1px solid #1e293b}
.sc{background:#111827;border:1px solid #1e293b;border-radius:10px;padding:14px;text-align:center}.sv{font-size:26px;font-weight:800;font-family:monospace}.sl{font-size:10px;color:#64748b;text-transform:uppercase;letter-spacing:.08em;margin-top:3px}
.main{padding:20px 36px;max-width:1400px;margin:0 auto}
.fc{background:#111827;border:1px solid #1e293b;border-radius:12px;margin-bottom:18px;overflow:hidden}
.fh{display:flex;align-items:center;justify-content:space-between;padding:12px 16px;background:#0d1117;border-bottom:1px solid #1e293b;flex-wrap:wrap;gap:6px}
.ft{display:flex;align-items:center;gap:7px;flex-wrap:wrap}.fmeta{display:flex;gap:12px;align-items:center;flex-wrap:wrap;font-size:12px;color:#64748b}
.lb{font-size:9px;padding:2px 7px;border-radius:4px;background:#1e3a5f;color:#60a5fa;border:1px solid #1e40af}
.cb{font-size:9px;padding:2px 7px;border-radius:4px;background:#1e3b2e;color:#34d399;border:1px solid #065f46}
.vb{font-size:9px;padding:2px 7px;border-radius:4px;background:#1e3b2e;color:#10b981;border:1px solid #065f46}
.ml{color:#a78bfa;font-size:11px}.cnf{color:#f59e0b;font-size:11px}
.bc{font-size:10px;font-weight:700;padding:2px 9px;border-radius:20px;background:#1e293b;color:#94a3b8}
.bars{padding:8px 16px;border-bottom:1px solid #1e293b;background:#0d1117}
.sbar{display:flex;align-items:center;gap:7px;margin:3px 0}.slbl{width:70px;font-size:10px;color:#888}.strk{flex:1;height:4px;background:#1e293b;border-radius:4px}.sfil{height:100%;border-radius:4px;transition:width .6s}.sval{font-size:10px;color:#64748b;width:40px;text-align:right}
.an{padding:8px 16px;color:#94a3b8;font-size:12px;border-bottom:1px solid #1e293b;background:#0d1117}
.bt{width:100%;border-collapse:collapse}.bt th{background:#0d1117;padding:7px 12px;text-align:left;font-size:10px;text-transform:uppercase;letter-spacing:.06em;color:#64748b;border-bottom:1px solid #1e293b}
.bt td{padding:9px 12px;border-bottom:1px solid #0d1117;font-size:11px;vertical-align:top}
.conf{color:#f59e0b;font-weight:700}
.s-critical td{background:rgba(239,68,68,.04)}.s-high td{background:rgba(245,158,11,.04)}
.badge{display:inline-block;padding:2px 7px;border-radius:20px;font-size:8px;font-weight:800;text-transform:uppercase}
.badge.critical{background:rgba(239,68,68,.15);color:#f87171}.badge.high{background:rgba(245,158,11,.15);color:#fbbf24}.badge.medium{background:rgba(234,179,8,.15);color:#facc15}.badge.low{background:rgba(6,182,212,.15);color:#22d3ee}
.ok{color:#10b981;padding:10px 16px;font-size:12px}code{font-family:monospace;font-size:10px;background:#0d1117;padding:2px 5px;border-radius:3px;color:#a5b4fc}
.ftr{padding:20px 36px;border-top:1px solid #1e293b;color:#374151;font-size:11px;text-align:center}</style></head><body>
<div class="hdr"><h1>🤖 AI Debug Report v4.0</h1><div class="sub">${new Date().toLocaleString()} · Groq (Free) · ${getModel()}</div></div>
<div class="sg">
<div class="sc"><div class="sv" style="color:#60a5fa">${files.length}</div><div class="sl">Files</div></div>
<div class="sc"><div class="sv" style="color:#f87171">${totalBugs}</div><div class="sl">Bugs Fixed</div></div>
<div class="sc"><div class="sv" style="color:#34d399">${files.filter(f=>f.status==="fixed").length}</div><div class="sl">Files Fixed</div></div>
<div class="sc"><div class="sv" style="color:#f87171">${sc.critical}</div><div class="sl">Critical</div></div>
<div class="sc"><div class="sv" style="color:#fbbf24">${sc.high}</div><div class="sl">High</div></div>
<div class="sc"><div class="sv" style="color:#facc15">${sc.medium}</div><div class="sl">Medium</div></div>
<div class="sc"><div class="sv" style="color:#22d3ee">${sc.low}</div><div class="sl">Low</div></div>
<div class="sc"><div class="sv" style="color:#a78bfa">${Math.round(avgSec)||"—"}</div><div class="sl">Avg Security</div></div>
<div class="sc"><div class="sv" style="color:#38bdf8">${Math.round(avgQual)||"—"}</div><div class="sl">Avg Quality</div></div>
</div>
<div class="main">${fileCards}</div>
<div class="ftr">AI Debug Agent v4.0 · Groq Free API · ${new Date().toISOString()}</div>
</body></html>`;

  const fname = `report_${sid.slice(0,8)}_${Date.now()}.html`;
  await fsp.writeFile(path.join(DIRS.reports,fname), html,"utf8");
  return `/reports/${fname}`;
}

function genMdReport(files) {
  const total=files.reduce((s,f)=>s+(f.bugs?.length||0),0);
  let r=`# 🤖 AI Debug Report v4.0\n\n**Date:** ${new Date().toLocaleString()} | **Model:** ${getModel()} | **Files:** ${files.length} | **Bugs:** ${total}\n\n---\n\n`;
  for (const f of files) {
    r+=`## ${f.name}\n- **Lang:** ${f.lang} | **Lines:** ${f.lines} | **Time:** ${f.debugMs?(f.debugMs/1000).toFixed(1)+"s":"—"} | **Bugs:** ${f.bugs?.length||0}\n`;
    if (f.securityScore!=null) r+=`- **Security:** ${f.securityScore}/100 | **Quality:** ${f.qualityScore}/100 | **Complexity:** ${f.complexityScore}/100\n`;
    if (f.confidence!=null) r+=`- **Avg Confidence:** ${f.confidence}%\n`;
    if (f.analysis) r+=`\n> ${f.analysis}\n`;
    if (f.bugs?.length) { r+=`\n**Bugs:**\n`; for(const b of f.bugs) r+=`- \`[${b.severity?.toUpperCase()}]\` L${b.line||"?"} (${b.confidence!=null?b.confidence+"% confidence":""}) — ${b.description}\n`; }
    r+="\n---\n\n";
  }
  return r;
}

// ═══════════════════════════════════════════════════════════════
// CLEANUP & CRONS
// ═══════════════════════════════════════════════════════════════
cron.schedule("0 * * * *", async () => {
  const cutoff = Date.now()-AUTO_CLEAN_HOURS*3_600_000;
  for (const dir of [DIRS.uploads,DIRS.reports]) {
    const files = await fsp.readdir(dir).catch(()=>[]);
    for (const f of files) { const fp=path.join(dir,f); const st=await fsp.stat(fp).catch(()=>null); if(st&&st.mtimeMs<cutoff) await fsp.unlink(fp).catch(()=>{}); }
  }
  for (const [k,v] of cache) if (Date.now()-v.at>CACHE_TTL) cache.delete(k);
});

setInterval(()=>bcastAll("metrics_update",{data:Metrics.snapshot()}), 30_000);

// ═══════════════════════════════════════════════════════════════
// START
// ═══════════════════════════════════════════════════════════════
server.listen(PORT, HOST, () => {
  const ok = !!process.env.GROQ_API_KEY && process.env.GROQ_API_KEY !== "gsk_your_key_here";
  console.log("\n"+"═".repeat(64));
  console.log("  🤖  AI DEBUG AGENT v4.0 — Ultra Production");
  console.log("  ⚡  Groq API (100% FREE) | Multi-model Auto-Fallback");
  console.log("═".repeat(64));
  console.log(`  🌐  http://${HOST}:${PORT}`);
  console.log(`  🦙  Model    : ${getModel()}`);
  console.log(`  🔄  Fallback : ${MODEL_CHAIN.slice(1).join(" → ")}`);
  console.log(`  🚦  Rate Mgr : ${rl.maxRpm} req/min | ${rl.maxTpm} tok/min`);
  console.log(`  💬  AI Chat  : ✅ ON`);
  console.log(`  🔬  Project  : ✅ ON`);
  console.log(`  🔁  Dupes    : ✅ ON`);
  console.log(`  🕸  Dep Graph: ✅ ON`);
  console.log(`  📊  JSON Exp : ✅ ON`);
  console.log(`  🎯  Smart Q  : ✅ ON`);
  console.log(`  🔑  API Key  : ${ok?"✅ Groq key found":"❌ MISSING → https://console.groq.com/keys"}`);
  console.log("═".repeat(64)+"\n");
});

process.on("uncaughtException",  e => console.error("[UNCAUGHT]", e));
process.on("unhandledRejection", e => console.error("[UNHANDLED]", e));