const http = require("http");
const https = require("https");
const { spawn } = require("child_process");

const LISTEN_PORT = Number(process.env.LISTEN_PORT || 8080);
const SOURCE_URL = process.env.SOURCE_URL || "http://192.168.0.37:8901";
const FFMPEG = process.env.FFMPEG || "ffmpeg";
const FFPROBE = process.env.FFPROBE || "ffprobe";
const HANDLED_EXTENSIONS = (process.env.HANDLED_EXTENSIONS || "mkv,mp4,avi,mov,webm,ts")
    .split(",").map(s => s.trim().toLowerCase()).filter(Boolean);
const MAX_CONCURRENT_SESSIONS = Number(process.env.MAX_CONCURRENT_SESSIONS || 0);

function log(...a) { console.log(new Date().toISOString(), ...a); }

function buildSourceUrl(clientUrl) {
    const source = new URL(SOURCE_URL);
    const incoming = new URL(clientUrl, `http://${source.host}`);
    source.pathname = incoming.pathname;
    source.search = incoming.search;
    return source.toString();
}

function getExtension(url) {
    const clean = url.split("?")[0];
    const idx = clean.lastIndexOf(".");
    return idx === -1 ? "" : clean.slice(idx + 1).toLowerCase();
}

function parseRange(h) {
    if (!h) return null;
    const m = /^bytes=(\d+)-(\d*)$/i.exec(h.trim());
    if (!m) return null;
    return { start: Number(m[1]), end: m[2] ? Number(m[2]) : null };
}

// -------------------- Meta source (durée + taille réelle) --------------------
function ffprobeDuration(url) {
    return new Promise((resolve, reject) => {
        const p = spawn(FFPROBE, ["-v", "error", "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1", url]);
        let out = "";
        p.stdout.on("data", d => out += d);
        p.on("close", code => {
            const v = parseFloat(out.trim());
            if (code === 0 && isFinite(v)) resolve(v); else reject(new Error("ffprobe échec"));
        });
        p.on("error", reject);
    });
}

function headSize(url) {
    return new Promise(resolve => {
        const proto = url.startsWith("https") ? https : http;
        proto.request(url, { method: "HEAD" }, r => resolve(parseInt(r.headers["content-length"], 10) || 0))
            .on("error", () => resolve(0)).end();
    });
}

const metaCache = new Map();
async function getMeta(url) {
    if (metaCache.has(url)) return metaCache.get(url);
    const [duration, size] = await Promise.all([ffprobeDuration(url), headSize(url)]);
    const meta = { duration, size };
    metaCache.set(url, meta);
    log("META", url, `duration=${duration}s size=${size}`);
    return meta;
}

// -------------------- Sessions ffmpeg --------------------
const activeSessions = new Map();

function killSession(key) {
    return new Promise(resolve => {
        const s = activeSessions.get(key);
        if (!s) return resolve();
        s.once("close", resolve);
        try { s.kill("SIGKILL"); } catch { resolve(); }
        activeSessions.delete(key);
    });
}

function startCorrection(sourceUrl, timestamp, clientKey, res, id) {
    killSession(clientKey);
    const t0 = Date.now();

    // Correction sans réencodage : timestamps régénérés, paquets corrompus ignorés
    const args = [
        "-hide_banner", "-loglevel", "warning",
        "-probesize", "5000000", "-analyzeduration", "5000000",
        "-ss", timestamp.toFixed(3),
        "-err_detect", "ignore_err",
        "-fflags", "+discardcorrupt+genpts",
        "-avoid_negative_ts", "make_zero",
        "-i", sourceUrl,
        "-map", "0:v:0", "-map", "0:a?",
        "-c", "copy",
        "-max_interleave_delta", "0",
        "-output_ts_offset", timestamp.toFixed(3),
        "-f", "mpegts", "-mpegts_flags", "+resend_headers", "-muxdelay", "0",
        "pipe:1"
    ];
    log(id, "FFMPEG", args.join(" "));

    const ff = spawn(FFMPEG, args);
    activeSessions.set(clientKey, ff);

    let first = false;
    ff.stdout.on("data", chunk => {
        if (!first) { first = true; log(id, "FIRST BYTES", `t=${Date.now() - t0}ms`); }
        res.write(chunk);
    });
    ff.stderr.on("data", d => { const t = d.toString().trim(); if (t) log(id, "FFMPEG ERR", t); });
    ff.on("close", (code, signal) => {
        log(id, "FFMPEG CLOSE", `code=${code}`, `signal=${signal}`, `duree=${Date.now() - t0}ms`);
        activeSessions.delete(clientKey);
        if (!res.destroyed) res.end();
    });
    ff.on("error", e => { log(id, "FFMPEG SPAWN ERR", e.message); if (!res.destroyed) res.destroy(e); });
    res.on("close", () => killSession(clientKey));
}

// -------------------- HTTP --------------------
const server = http.createServer((req, res) => {
    handle(req, res).catch(e => {
        log("UNCAUGHT", e.message);
        if (!res.headersSent) res.writeHead(500);
        if (!res.destroyed) res.end();
    });
});

async function handle(req, res) {
    const id = "REQ-" + Math.random().toString(16).slice(2, 8).toUpperCase();
    log(id, req.method, req.url, "from", req.socket.remoteAddress);

    let sourceUrl;
    try { sourceUrl = buildSourceUrl(req.url); } catch { res.writeHead(400); res.end(); return; }

    if (!HANDLED_EXTENSIONS.includes(getExtension(req.url))) { res.writeHead(415); res.end(); return; }
    if (MAX_CONCURRENT_SESSIONS > 0 && activeSessions.size >= MAX_CONCURRENT_SESSIONS) { res.writeHead(503); res.end(); return; }

    let meta;
    try { meta = await getMeta(sourceUrl); }
    catch (e) { log(id, "META ERROR", e.message); res.writeHead(502); res.end(); return; }

    const range = parseRange(req.headers.range);
    const clientKey = req.socket.remoteAddress + ":" + req.socket.remotePort;

    if (req.method === "HEAD") {
        res.writeHead(200, { "Content-Type": "video/mp2t", ...(meta.size ? { "Accept-Ranges": "bytes", "Content-Length": meta.size } : {}) });
        res.end();
        return;
    }

    // Sans taille connue : lecture linéaire depuis le début, sans navigation
    if (!meta.size) {
        res.writeHead(200, { "Content-Type": "video/mp2t", "Cache-Control": "no-cache" });
        startCorrection(sourceUrl, 0, clientKey, res, id);
        return;
    }

    const start = range ? Math.min(range.start, meta.size - 1) : 0;
    const timestamp = start > 0 ? (start / meta.size) * meta.duration : 0;
    log(id, "SEEK ->", `${timestamp.toFixed(1)}s (byte ${start}/${meta.size})`);

    res.writeHead(range ? 206 : 200, {
        "Content-Type": "video/mp2t",
        "Accept-Ranges": "bytes",
        ...(range ? { "Content-Range": `bytes ${start}-${meta.size - 1}/${meta.size}` } : {}),
        "Cache-Control": "no-cache"
    });
    startCorrection(sourceUrl, timestamp, clientKey, res, id);
}

server.listen(LISTEN_PORT, "0.0.0.0", () => {
    log("LISTEN", LISTEN_PORT);
    log("CONFIG", JSON.stringify({ SOURCE_URL, HANDLED_EXTENSIONS, MAX_CONCURRENT_SESSIONS }));
});
