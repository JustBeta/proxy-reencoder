const http = require("http");
const { spawn } = require("child_process");

const LISTEN_PORT = Number(process.env.LISTEN_PORT || 8080);
const SOURCE_URL = process.env.SOURCE_URL || "http://192.168.0.37:8901";
const FFMPEG = process.env.FFMPEG || "ffmpeg";
const FFPROBE = process.env.FFPROBE || "ffprobe";

const SD_WIDTH = Number(process.env.SD_WIDTH || 720);
const SD_HEIGHT = Number(process.env.SD_HEIGHT || 576);
const SD_VIDEO_KBPS = Number(process.env.SD_VIDEO_KBPS || 1500);
const SD_AUDIO_KBPS = Number(process.env.SD_AUDIO_KBPS || 128);

// -------------------- Mode copie (correction/stabilisation sans réencodage) --------------------
// COPY_MODE=true : le flux n'est plus réencodé (-c copy), seulement corrigé (timestamps, paquets corrompus).
const COPY_MODE = (process.env.COPY_MODE || "false").toLowerCase() === "true";

// Corrections de flux (options d'entrée)
const FIX_IN = ["-err_detect", "ignore_err", "-fflags", "+discardcorrupt+genpts",
                "-avoid_negative_ts", "make_zero"];

// Codecs : copie sans réencodage, ou réencodage SD
function codecArgs() {
    if (COPY_MODE) return ["-c", "copy", "-max_interleave_delta", "0"];
    return [
        "-vf", `scale=${SD_WIDTH}:${SD_HEIGHT}:force_original_aspect_ratio=decrease:force_divisible_by=2`,
        "-c:v", "libx264", "-preset", "superfast", "-b:v", `${SD_VIDEO_KBPS}k`,
        "-g", "50", "-keyint_min", "25", "-sc_threshold", "0", "-bf", "0", "-refs", "1",
        "-c:a", "aac", "-b:a", `${SD_AUDIO_KBPS}k`
    ];
}

// Options du conteneur de sortie
function muxArgs(isTs) {
    return isTs
        ? ["-f", "mpegts", ...(COPY_MODE ? ["-mpegts_flags", "+resend_headers", "-muxdelay", "0"] : [])]
        : ["-f", "matroska"];
}

// -------------------- Configuration routage par extension --------------------
// Extensions traitées par le proxy (sinon 415 Unsupported Media Type)
const HANDLED_EXTENSIONS = (process.env.HANDLED_EXTENSIONS || "mkv,mp4,avi,mov,webm,ts")
    .split(",").map(s => s.trim().toLowerCase()).filter(Boolean);

// Extensions dont la sortie réencodée doit être en TS (au lieu de matroska)
const CONVERT_TO_TS = (process.env.CONVERT_TO_TS || "mp4,avi,mov,webm")
    .split(",").map(s => s.trim().toLowerCase()).filter(Boolean);

// Extensions traitées comme "flux live" : pas de détection de résolution, réencodage direct
const LIVE_EXTENSIONS = (process.env.LIVE_EXTENSIONS || "ts")
    .split(",").map(s => s.trim().toLowerCase()).filter(Boolean);

// MKV garde son pipeline dédié (header dynamique + Cues/SeekHead proxifiées) tant que true.
// Passer à false pour forcer les .mkv à suivre CONVERT_TO_TS comme les autres formats.
const MKV_NATIVE_PIPELINE = (process.env.MKV_NATIVE_PIPELINE || "true").toLowerCase() === "true";

// Nombre de sessions ffmpeg simultanées max (0 = illimité)
const MAX_CONCURRENT_SESSIONS = Number(process.env.MAX_CONCURRENT_SESSIONS || 0);

const CLUSTER_ID = Buffer.from([0x1f, 0x43, 0xb6, 0x75]);
const CUES_ID    = Buffer.from([0x1c, 0x53, 0xbb, 0x6b]);
const DURATION_ID = Buffer.from([0x44, 0x89]);

function log(...a) { console.log(new Date().toISOString(), ...a); }

function buildSourceUrl(clientUrl) {
    const source = new URL(SOURCE_URL);
    const incoming = new URL(clientUrl, `http://${source.host}`);
    source.pathname = incoming.pathname;
    source.search = incoming.search;
    return source.toString();
}

function findBytes(buf, seq, from = 0) { return buf.indexOf(seq, from); }

function getExtension(url) {
    const clean = url.split("?")[0];
    const idx = clean.lastIndexOf(".");
    return idx === -1 ? "" : clean.slice(idx + 1).toLowerCase();
}

// -------------------- ffprobe / capture (pipeline MKV natif) --------------------
function ffprobeDuration(url) {
    return new Promise((resolve, reject) => {
        const p = spawn(FFPROBE, ["-v", "error", "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1", url]);
        let out = "";
        p.stdout.on("data", d => out += d);
        p.on("close", code => {
            const v = parseFloat(out.trim());
            if (code === 0 && isFinite(v)) resolve(v);
            else reject(new Error("ffprobe échec"));
        });
        p.on("error", reject);
    });
}

// Capture 2s en SD -> on ne garde que ce qui précède le premier Cluster.
function captureHeader(url) {
    return new Promise((resolve, reject) => {
        const args = ["-y", "-i", url, "-t", "2",
            "-vf", `scale=${SD_WIDTH}:${SD_HEIGHT}:force_original_aspect_ratio=decrease:force_divisible_by=2`,
            "-c:v", "libx264", "-preset", "veryfast", "-b:v", `${SD_VIDEO_KBPS}k`,
            "-c:a", "aac", "-b:a", `${SD_AUDIO_KBPS}k`,
            "-f", "matroska", "pipe:1"];
        const ff = spawn(FFMPEG, args);
        const chunks = [];
        ff.stdout.on("data", d => chunks.push(d));
        ff.on("close", code => {
            const buf = Buffer.concat(chunks);
            const idx = findBytes(buf, CLUSTER_ID);
            if (idx === -1) return reject(new Error("Cluster introuvable dans la capture"));
            resolve(buf.subarray(0, idx));
        });
        ff.on("error", reject);
    });
}

function patchDuration(header, durationSec, timecodeScaleNs = 1000000) {
    const idx = findBytes(header, DURATION_ID);
    if (idx === -1) return header;
    const size = header[idx + 2] & 0x7F;
    const out = Buffer.from(header);
    const ticks = (durationSec * 1e9) / timecodeScaleNs;
    if (size === 8) out.writeDoubleBE(ticks, idx + 3);
    else if (size === 4) out.writeFloatBE(ticks, idx + 3);
    return out;
}

function locateSegmentSizeField(buf) {
    const SEGMENT_ID = Buffer.from([0x18, 0x53, 0x80, 0x67]);
    const idx = findBytes(buf, SEGMENT_ID);
    if (idx === -1) throw new Error("Segment introuvable");
    const sizeFieldStart = idx + 4;
    const sizeByte = buf[sizeFieldStart];
    let sizeLen = 1, mask = 0x80;
    while (sizeLen <= 8 && !(sizeByte & mask)) { sizeLen++; mask >>= 1; }
    return { sizeFieldStart, sizeLen, dataStart: sizeFieldStart + sizeLen };
}

function encodeVint(value, length) {
    const buf = Buffer.alloc(length);
    let remaining = BigInt(value);
    for (let i = length - 1; i >= 1; i--) {
        buf[i] = Number(remaining & 0xFFn);
        remaining >>= 8n;
    }
    const marker = 1 << (8 - length);
    buf[0] = marker | Number(remaining & BigInt(marker - 1));
    return buf;
}

function patchSegmentSize(buf, sizeFieldStart, sizeLen, contentLength) {
    const out = Buffer.from(buf);
    encodeVint(contentLength, sizeLen).copy(out, sizeFieldStart);
    return out;
}

// -------------------- Cues / SeekHead (pipeline MKV natif) --------------------
function ebmlElem(id, payload) {
    return Buffer.concat([id, Buffer.from([0x80 | payload.length]), payload]);
}
function fixedUInt(n, len = 8) {
    const b = Buffer.alloc(len);
    let v = n;
    for (let i = len - 1; i >= 0 && v > 0; i--) { b[i] = v & 0xFF; v = Math.floor(v / 256); }
    return b;
}
function readVint(buf, pos) {
    const first = buf[pos];
    let len = 1, mask = 0x80;
    while (len <= 8 && !(first & mask)) { len++; mask >>= 1; }
    let value = first & (mask - 1);
    for (let i = 1; i < len; i++) value = value * 256 + buf[pos + i];
    return { value, length: len };
}
function readElemHeader(buf, pos) {
    const idFirst = buf[pos];
    let idLen = 1, mask = 0x80;
    while (idLen <= 4 && !(idFirst & mask)) { idLen++; mask >>= 1; }
    const size = readVint(buf, pos + idLen);
    return { dataStart: pos + idLen + size.length, dataSize: size.value };
}

function locateOriginalCues(sourceUrl, windowSize = 65536) {
    return new Promise((resolve, reject) => {
        const proto = sourceUrl.startsWith("https") ? require("https") : require("http");
        proto.request(sourceUrl, { method: "HEAD" }, headRes => {
            const totalSize = parseInt(headRes.headers["content-length"], 10);
            if (!totalSize) return reject(new Error("Content-Length absent"));
            const rangeStart = Math.max(0, totalSize - windowSize);
            proto.get(sourceUrl, { headers: { Range: `bytes=${rangeStart}-${totalSize - 1}` } }, res => {
                const chunks = [];
                res.on("data", c => chunks.push(c));
                res.on("end", () => {
                    const buf = Buffer.concat(chunks);
                    const idx = findBytes(buf, CUES_ID);
                    if (idx === -1) return reject(new Error("Cues introuvables"));
                    const { dataStart, dataSize } = readElemHeader(buf, idx);
                    resolve({ offset: rangeStart + idx, length: (dataStart - idx) + dataSize });
                });
            }).on("error", reject);
        }).end();
    });
}

function buildSeekHead(cuesSegRelativePos) {
    const seekId = ebmlElem(Buffer.from([0x53, 0xAB]), CUES_ID);
    const seekPos = ebmlElem(Buffer.from([0x53, 0xAC]), fixedUInt(cuesSegRelativePos));
    const seekEntry = ebmlElem(Buffer.from([0x4D, 0xBB]), Buffer.concat([seekId, seekPos]));
    return ebmlElem(Buffer.from([0x11, 0x4D, 0x9B, 0x74]), seekEntry);
}

function findSegmentDataStart(header) {
    const SEGMENT_ID = Buffer.from([0x18, 0x53, 0x80, 0x67]);
    const idx = findBytes(header, SEGMENT_ID);
    if (idx === -1) throw new Error("Segment introuvable");
    const sizeByte = header[idx + 4];
    let sizeLen = 1, mask = 0x80;
    while (sizeLen <= 8 && !(sizeByte & mask)) { sizeLen++; mask >>= 1; }
    return idx + 4 + sizeLen;
}

// -------------------- Construction meta MKV natif --------------------
const cache = new Map();

async function getOrBuildMeta(sourceUrl) {
    if (cache.has(sourceUrl)) return cache.get(sourceUrl);

    const [duration, rawHeader, cuesInfo] = await Promise.all([
        ffprobeDuration(sourceUrl),
        captureHeader(sourceUrl),
        locateOriginalCues(sourceUrl)
    ]);

    const rawPrefix = patchDuration(rawHeader, duration);
    const segInfo = locateSegmentSizeField(rawPrefix);
    const segmentDataOffset = findSegmentDataStart(rawPrefix);

    const clusterRegionSize = Math.round(((SD_VIDEO_KBPS + SD_AUDIO_KBPS) * 1000 / 8) * duration);
    const seekHeadLen = buildSeekHead(0).length;

    const prefixEnd = rawPrefix.length + seekHeadLen;
    const cuesStart = prefixEnd + clusterRegionSize;
    const cuesSegRelativePos = cuesStart - segmentDataOffset;

    const seekHead = buildSeekHead(cuesSegRelativePos);
    let prefix = Buffer.concat([
        rawPrefix.subarray(0, segmentDataOffset),
        seekHead,
        rawPrefix.subarray(segmentDataOffset)
    ]);

    const virtualSize = cuesStart + cuesInfo.length;

    const segmentContentLength = virtualSize - segmentDataOffset;
    prefix = patchSegmentSize(prefix, segInfo.sizeFieldStart, segInfo.sizeLen, segmentContentLength);

    const meta = {
        prefix, prefixEnd, cuesStart, virtualSize, duration, clusterRegionSize,
        originalCuesOffset: cuesInfo.offset, originalCuesLength: cuesInfo.length
    };
    cache.set(sourceUrl, meta);
    log("META", sourceUrl, `prefixEnd=${prefixEnd} cuesStart=${cuesStart} virtualSize=${virtualSize}`);
    return meta;
}

function rangeToTimestamp(position, meta) {
    if (position <= meta.prefixEnd) return 0;
    const clusterOffset = position - meta.prefixEnd;
    const ratio = Math.min(1, Math.max(0, clusterOffset / meta.clusterRegionSize));
    return ratio * meta.duration;
}

// -------------------- Sessions ffmpeg actives --------------------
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

function sessionLimitReached() {
    return MAX_CONCURRENT_SESSIONS > 0 && activeSessions.size >= MAX_CONCURRENT_SESSIONS;
}

// -------------------- ffmpeg live (zone Cluster, pipeline MKV natif) --------------------
async function startFFmpegLive(sourceUrl, timestamp, clientKey, res) {
    if (activeSessions.has(clientKey)) {
        log("FFMPEG RELANCE", `client=${clientKey}`, `nouveau timestamp=${timestamp.toFixed(3)}s`);
    }
    await killSession(clientKey);

    const args = [
        "-hide_banner", "-loglevel", "warning",
        "-probesize", "200000",
        "-analyzeduration", "200000",
        "-ss", timestamp.toFixed(3),
        "-i", sourceUrl,
        "-map", "0:v:0", "-map", "0:a?",
        "-vf", `scale=${SD_WIDTH}:${SD_HEIGHT}:force_original_aspect_ratio=decrease:force_divisible_by=2`,
        "-c:v", "libx264", "-preset", "superfast", "-b:v", `${SD_VIDEO_KBPS}k`,
        "-c:a", "aac", "-b:a", `${SD_AUDIO_KBPS}k`,
        "-output_ts_offset", timestamp.toFixed(3),
        "-f", "matroska", "pipe:1"
    ];

    log("FFMPEG", args.join(" "));
    const ff = spawn(FFMPEG, args);
    activeSessions.set(clientKey, ff);

    let buffered = Buffer.alloc(0), clusterFound = false;
    ff.stdout.on("data", chunk => {
        if (clusterFound) { res.write(chunk); return; }
        buffered = Buffer.concat([buffered, chunk]);
        const idx = findBytes(buffered, CLUSTER_ID);
        if (idx !== -1) {
            clusterFound = true;
            res.write(buffered.subarray(idx));
            buffered = null;
        } else if (buffered.length > 5 * 1024 * 1024) {
            ff.kill("SIGKILL");
            res.destroy(new Error("Cluster introuvable"));
        }
    });
    ff.stderr.on("data", d => { const t = d.toString().trim(); if (t) log("FFMPEG ERR", t); });
    ff.on("close", () => { activeSessions.delete(clientKey); if (!res.destroyed) res.end(); });
    ff.on("error", e => { log("FFMPEG SPAWN ERR", e.message); if (!res.destroyed) res.destroy(e); });

    res.on("close", () => killSession(clientKey));
    return ff;
}

// -------------------- Détection résolution source --------------------
const formatCache = new Map();

function getOrProbeFormat(sourceUrl) {
    if (formatCache.has(sourceUrl)) return formatCache.get(sourceUrl);
    const p = new Promise((resolve, reject) => {
        const proc = spawn(FFPROBE, [
            "-v", "error",
            "-probesize", "5000000",
            "-analyzeduration", "5000000",
            "-select_streams", "v:0",
            "-show_entries", "stream=width,height",
            "-of", "csv=p=0",
            sourceUrl
        ]);
        let out = "";
        proc.stdout.on("data", d => out += d);
        proc.on("close", code => {
            const [w, h] = out.trim().split(",").map(Number);
            if (code === 0 && w && h) resolve({ width: w, height: h });
            else reject(new Error("résolution illisible"));
        });
        proc.on("error", reject);
    });
    formatCache.set(sourceUrl, p);
    return p;
}

// -------------------- Proxy transparent (source déjà SD) --------------------
function proxyTransparent(req, res, sourceUrl) {
    const proto = sourceUrl.startsWith("https") ? require("https") : require("http");
    const headers = {};
    if (req.headers.range) headers.Range = req.headers.range;
    proto.get(sourceUrl, { headers }, up => {
        res.writeHead(up.statusCode, up.headers);
        up.pipe(res);
    }).on("error", e => { log("PROXY ERROR", e.message); if (!res.destroyed) res.destroy(e); });
}

// -------------------- Réencodage générique (non-MKV natif, live, etc.) --------------------
// outputFmt : "ts" ou "mkv" -> choisit le conteneur de sortie ffmpeg.
function handleGenericReencode(req, res, sourceUrl, id, outputFmt) {
    log(id, "GENERIC REENCODE START", sourceUrl, `outputFmt=${outputFmt}`, `copy=${COPY_MODE}`);

    const clientKey = req.socket.remoteAddress + ":" + req.socket.remotePort;
    if (sessionLimitReached()) { res.writeHead(503); res.end(); return; }
    if (activeSessions.has(clientKey)) {
        log(id, "FFMPEG RELANCE (generic)", `client=${clientKey}`);
    }
    killSession(clientKey);

    const isTs = outputFmt === "ts";
    const contentType = isTs ? "video/mp2t" : "video/x-matroska";
    res.writeHead(200, { "Content-Type": contentType, "Cache-Control": "no-cache" });

    const args = [
        "-hide_banner", "-loglevel", "warning",
        ...FIX_IN,
        "-i", sourceUrl,
        "-map", "0:v:0", "-map", "0:a?",
        ...codecArgs(),
        ...muxArgs(isTs), "pipe:1"
    ];
    log(id, "FFMPEG GENERIC ARGS", args.join(" "));

    const ff = spawn(FFMPEG, args);
    activeSessions.set(clientKey, ff);
    ff.stdout.pipe(res);
    ff.stderr.on("data", d => { const t = d.toString().trim(); if (t) log(id, "FFMPEG GENERIC ERR", t); });
    ff.on("close", () => { activeSessions.delete(clientKey); if (!res.destroyed) res.end(); });
    ff.on("error", e => { log(id, "FFMPEG GENERIC SPAWN ERR", e.message); if (!res.destroyed) res.destroy(e); });
    res.on("close", () => killSession(clientKey));
}

// -------------------- Réencodage générique AVEC navigation (TS/fMP4, sans Cues) --------------------
// Utilisé quand on veut la navigation sur un format non-MKV (ex: sortie TS avec -ss dynamique).
async function getOrBuildSeekableMeta(sourceUrl) {
    if (cache.has(sourceUrl)) return cache.get(sourceUrl);
    const duration = await ffprobeDuration(sourceUrl);
    let virtualSize = Math.round(((SD_VIDEO_KBPS + SD_AUDIO_KBPS) * 1000 / 8) * duration);

    // En mode copie, la taille virtuelle = taille du fichier source (plus fiable qu'une estimation par débit)
    if (COPY_MODE) {
        const size = await new Promise(resolve => {
            const proto = sourceUrl.startsWith("https") ? require("https") : require("http");
            proto.request(sourceUrl, { method: "HEAD" }, r => resolve(parseInt(r.headers["content-length"], 10) || 0))
                 .on("error", () => resolve(0))
                 .end();
        });
        if (size) virtualSize = size;
    }

    const meta = { duration, virtualSize };
    cache.set(sourceUrl, meta);
    log("SEEKABLE META", sourceUrl, `duration=${duration} virtualSize=${virtualSize}`);
    return meta;
}

function startSeekableFFmpeg(sourceUrl, timestamp, outputFmt, clientKey, res, id) {
    if (activeSessions.has(clientKey)) {
        log(id, "FFMPEG RELANCE (seekable)", `client=${clientKey}`, `nouveau timestamp=${timestamp.toFixed(3)}s`);
    }
    killSession(clientKey);
    const t0 = Date.now();
    const isTs = outputFmt === "ts";

    const args = [
        "-hide_banner", "-loglevel", "warning",
        "-probesize", "5000000", "-analyzeduration", "5000000",
        "-ss", timestamp.toFixed(3),
        ...FIX_IN,
        "-i", sourceUrl,
        "-map", "0:v:0", "-map", "0:a?",
        ...codecArgs(),
        ...(COPY_MODE ? [] : ["-output_ts_offset", timestamp.toFixed(3)]),
        ...muxArgs(isTs), "pipe:1"
    ];
    log(id, "SEEKABLE FFMPEG START", `fmt=${outputFmt}`, `ts=${timestamp.toFixed(1)}s`, `copy=${COPY_MODE}`);
    log(id, "SEEKABLE FFMPEG ARGS", args.join(" "));

    const ff = spawn(FFMPEG, args);
    activeSessions.set(clientKey, ff);

    let firstByte = false;
    ff.stdout.on("data", chunk => {
        if (!firstByte) {
            firstByte = true;
            log(id, "SEEKABLE FIRST BYTES", `t=${Date.now() - t0}ms`);
        }
        res.write(chunk);
    });
    ff.stderr.on("data", d => { const t = d.toString().trim(); if (t) log(id, "SEEKABLE FFMPEG ERR", t); });
    ff.on("close", (code, signal) => {
        log(id, "SEEKABLE FFMPEG CLOSE", `code=${code}`, `signal=${signal}`, `duree=${Date.now() - t0}ms`);
        activeSessions.delete(clientKey);
        if (!res.destroyed) res.end();
    });
    ff.on("error", e => { log(id, "SEEKABLE FFMPEG SPAWN ERR", e.message); if (!res.destroyed) res.destroy(e); });
    res.on("close", () => killSession(clientKey));
    return ff;
}

// -------------------- HTTP --------------------
function parseRange(h) {
    if (!h) return null;
    const m = /^bytes=(\d+)-(\d*)$/i.exec(h.trim());
    if (!m) return null;
    return { start: Number(m[1]), end: m[2] ? Number(m[2]) : null };
}

const server = http.createServer((req, res) => {
    handleConnection(req, res).catch(e => {
        const id = res._reqId || "REQ-UNKNOWN";
        log(id, "UNCAUGHT ERROR", e.message, e.stack);
        if (!res.headersSent) res.writeHead(500);
        if (!res.destroyed) res.end();
    });
});

async function handleConnection(req, res) {
    const id = "REQ-" + Math.random().toString(16).slice(2, 8).toUpperCase();
    res._reqId = id;
    log(id, req.method, req.url, "from", req.socket.remoteAddress);

    let sourceUrl;
    try { sourceUrl = buildSourceUrl(req.url); }
    catch (e) { res.writeHead(400); res.end(); return; }
    log(id, "SOURCE URL", sourceUrl);

    const urlObj = new URL(req.url, "http://x");
    const ext = getExtension(req.url);

    // -------- Extension non gérée --------
    if (!HANDLED_EXTENSIONS.includes(ext)) {
        log(id, "EXTENSION NON GEREE", ext);
        res.writeHead(415);
        res.end();
        return;
    }

    // -------- Override manuel de test : ?fmt=ts ou ?fmt=mkv --------
    const forcedFmt = urlObj.searchParams.get("fmt");

    const isLive = LIVE_EXTENSIONS.includes(ext);
    const isMkvWithoutNativePipeline = ext === "mkv" && !MKV_NATIVE_PIPELINE;
    const wantsTsOutput = forcedFmt
        ? forcedFmt === "ts"
        : (CONVERT_TO_TS.includes(ext) || isLive || isMkvWithoutNativePipeline || (COPY_MODE && ext === "mkv"));

    // -------- Détection résolution (sautée pour les flux live et en mode copie) --------
    let format = null;
    if (!isLive && !COPY_MODE) {
        try {
            format = await getOrProbeFormat(sourceUrl);
            log(id, "PROBE RESOLUTION", JSON.stringify(format));
        } catch (e) {
            log(id, "PROBE ERROR (fallback HD)", e.message);
        }
    }

    if (!COPY_MODE && format && format.height && format.height <= SD_HEIGHT) {
        return proxyTransparent(req, res, sourceUrl);
    }

    // -------- Pipeline MKV natif (header dynamique + Cues/SeekHead) --------
    if (ext === "mkv" && MKV_NATIVE_PIPELINE && !COPY_MODE && !forcedFmt) {
        let meta;
        try { meta = await getOrBuildMeta(sourceUrl); }
        catch (e) { log(id, "META ERROR", e.message); res.writeHead(502); res.end(); return; }

        const range = parseRange(req.headers.range);
        const start = range ? range.start : 0;
        const end = range ? range.end : null;
        const clientKey = req.socket.remoteAddress + ":" + req.socket.remotePort;

        // 1) Zone prefix (header réel dynamique)
        if (start < meta.prefixEnd) {
            if (end !== null && end < meta.prefixEnd) {
                const slice = meta.prefix.subarray(start, end + 1);
                res.writeHead(206, {
                    "Content-Type": "video/x-matroska", "Accept-Ranges": "bytes",
                    "Content-Range": `bytes ${start}-${end}/${meta.virtualSize}`,
                    "Content-Length": slice.length
                });
                res.end(slice);
                return;
            }
            res.writeHead(206, {
                "Content-Type": "video/x-matroska", "Accept-Ranges": "bytes",
                "Content-Range": `bytes ${start}-${meta.virtualSize - 1}/${meta.virtualSize}`,
                "Cache-Control": "no-cache", "Transfer-Encoding": "chunked"
            });
            res.write(meta.prefix.subarray(start));
            startFFmpegLive(sourceUrl, rangeToTimestamp(start, meta), clientKey, res);
            return;
        }

        // 2) Zone Cues -> proxy transparent vers l'original
        if (start >= meta.cuesStart) {
            const relOffset = start - meta.cuesStart;
            const absStart = meta.originalCuesOffset + relOffset;
            const absEnd = meta.originalCuesOffset + meta.originalCuesLength - 1;
            const e = end !== null ? Math.min(meta.originalCuesOffset + (end - meta.cuesStart), absEnd) : absEnd;

            log(id, "CUES -> original", `bytes=${absStart}-${e}`);
            res.writeHead(206, {
                "Content-Type": "video/x-matroska", "Accept-Ranges": "bytes",
                "Content-Range": `bytes ${start}-${start + (e - absStart)}/${meta.virtualSize}`,
                "Content-Length": e - absStart + 1
            });
            const proto = sourceUrl.startsWith("https") ? require("https") : require("http");
            proto.get(sourceUrl, { headers: { Range: `bytes=${absStart}-${e}` } }, up => up.pipe(res))
                 .on("error", err => { log(id, "CUES proxy error", err.message); res.destroy(err); });
            return;
        }

        // 3) Zone Cluster (transcodage réel)
        const timestamp = rangeToTimestamp(start, meta);
        log(id, "SEEK ->", timestamp.toFixed(1), "s (byte", start, ")");
        res.writeHead(206, {
            "Content-Type": "video/x-matroska", "Accept-Ranges": "bytes",
            "Content-Range": `bytes ${start}-${meta.virtualSize - 1}/${meta.virtualSize}`,
            "Cache-Control": "no-cache", "Transfer-Encoding": "chunked"
        });
        startFFmpegLive(sourceUrl, timestamp, clientKey, res);
        return;
    }

    // -------- Flux live (ex: .ts) : traitement direct sans navigation --------
    if (isLive) {
        return handleGenericReencode(req, res, sourceUrl, id, wantsTsOutput ? "ts" : "mkv");
    }

    // -------- Autres formats (mp4, avi, mov, webm, ou mkv si pipeline natif désactivé / mode copie) --------
    // Navigation simple par -ss, sans Cues/SeekHead, format de sortie selon CONVERT_TO_TS.
    let seekMeta;
    try { seekMeta = await getOrBuildSeekableMeta(sourceUrl); }
    catch (e) { log(id, "SEEKABLE META ERROR", e.message); res.writeHead(502); res.end(); return; }

    const range = parseRange(req.headers.range);
    const start = range ? range.start : 0;
    const timestamp = start > 0 ? Math.min(1, start / seekMeta.virtualSize) * seekMeta.duration : 0;
    const clientKey = req.socket.remoteAddress + ":" + req.socket.remotePort;
    const outFmt = wantsTsOutput ? "ts" : "mkv";
    const contentType = outFmt === "ts" ? "video/mp2t" : "video/x-matroska";

    if (sessionLimitReached()) { res.writeHead(503); res.end(); return; }

    res.writeHead(range ? 206 : 200, {
        "Content-Type": contentType,
        "Accept-Ranges": "bytes",
        ...(range ? { "Content-Range": `bytes ${start}-${seekMeta.virtualSize - 1}/${seekMeta.virtualSize}` } : {}),
        "Cache-Control": "no-cache"
    });

    log(id, "SEEK ->", `${timestamp.toFixed(1)}s (byte ${start})`, `outFmt=${outFmt}`);
    startSeekableFFmpeg(sourceUrl, timestamp, outFmt, clientKey, res, id);
}

server.listen(LISTEN_PORT, "0.0.0.0", () => {
    log("LISTEN", LISTEN_PORT);
    log("CONFIG", JSON.stringify({
        HANDLED_EXTENSIONS, CONVERT_TO_TS, LIVE_EXTENSIONS,
        MKV_NATIVE_PIPELINE, MAX_CONCURRENT_SESSIONS, COPY_MODE,
        SD_WIDTH, SD_HEIGHT, SD_VIDEO_KBPS, SD_AUDIO_KBPS
    }));
});
