const express = require("express");
const { spawn } = require("child_process");
const http = require("http");
const https = require("https");

// --- Horodatage automatique sur chaque ligne de log (console.log/warn/error) ---
function timestamp() {
    const d = new Date();
    const pad = (n, len = 2) => String(n).padStart(len, "0");
    return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
}
["log", "warn", "error"].forEach((level) => {
    const original = console[level].bind(console);
    console[level] = (...args) => original(`[${timestamp()}]`, ...args);
});

const app = express();
const PORT = process.env.PORT || 3000;
const UPSTREAM_URL = process.env.UPSTREAM_URL;
const MAX_STREAMS = parseInt(process.env.MAX_STREAMS || "2");

if (!UPSTREAM_URL) {
    console.error("[FATAL] La variable d'environnement UPSTREAM_URL n'est pas définie.");
    process.exit(1);
}

// --- Détermine si une URL correspond à un flux vidéo à réencoder ---
// Par défaut : chemins commençant par /m3u-stream/ (mp4, mkv, ts...) ou /live/ (ts).
// Ancré en DÉBUT d'URL avec ^ pour ne pas confondre /live/... (vrai flux)
// avec /resource/live/.../logo (une simple image).
// Surchargeable sans rebuild via la variable d'environnement VIDEO_PATH_REGEX.
const VIDEO_PATH_PATTERN = process.env.VIDEO_PATH_REGEX ||  "^\\/(live|movie|series|timeshift|m3u-stream|hls)\\/";
const videoPathRegex = new RegExp(VIDEO_PATH_PATTERN, "i");

function isVideoStream(url) {
    return videoPathRegex.test(url);
}

let activeStreams = 0;
let requestCounter = 0;

// --- Paramètres ffmpeg configurables sans rebuild ---
const FFMPEG_CONFIG = {
    loglevel:   process.env.FFMPEG_LOGLEVEL   || "warning",
    scale:      process.env.FFMPEG_SCALE      || "-2:480",
    preset:     process.env.FFMPEG_PRESET     || "ultrafast",
    tune:       process.env.FFMPEG_TUNE       || "zerolatency",
    gop:        process.env.FFMPEG_GOP        || "30",
    videoBitrate:    process.env.FFMPEG_VIDEO_BITRATE    || "600k",
    videoMaxrate:    process.env.FFMPEG_VIDEO_MAXRATE    || "700k",
    videoBufsize:    process.env.FFMPEG_VIDEO_BUFSIZE    || "700k",
    audioCodec: process.env.FFMPEG_AUDIO_CODEC || "aac",
    audioBitrate:    process.env.FFMPEG_AUDIO_BITRATE    || "96k",
    audioRate:  process.env.FFMPEG_AUDIO_RATE  || "44100",
    extraInputArgs:  process.env.FFMPEG_EXTRA_INPUT_ARGS  || "-fflags nobuffer -flags low_delay",
    extraOutputArgs: process.env.FFMPEG_EXTRA_OUTPUT_ARGS || ""
};

function buildFfmpegArgs(sourceUrl) {
    const args = [
        "-loglevel", FFMPEG_CONFIG.loglevel,
        "-nostdin"
    ];

    // Arguments d'entrée additionnels (ex: -fflags nobuffer -flags low_delay)
    if (FFMPEG_CONFIG.extraInputArgs.trim() !== "") {
        args.push(...FFMPEG_CONFIG.extraInputArgs.trim().split(/\s+/));
    }

    args.push(
        "-i", sourceUrl,
        "-vf", `scale=${FFMPEG_CONFIG.scale}`,
        "-c:v", "libx264",
        "-preset", FFMPEG_CONFIG.preset,
        "-tune", FFMPEG_CONFIG.tune,
        "-g", FFMPEG_CONFIG.gop,
        "-b:v", FFMPEG_CONFIG.videoBitrate,
        "-maxrate", FFMPEG_CONFIG.videoMaxrate,
        "-bufsize", FFMPEG_CONFIG.videoBufsize,
        "-c:a", FFMPEG_CONFIG.audioCodec,
        "-b:a", FFMPEG_CONFIG.audioBitrate,
        "-ar", FFMPEG_CONFIG.audioRate
    );

    // Arguments de sortie additionnels avant le format final
    if (FFMPEG_CONFIG.extraOutputArgs.trim() !== "") {
        args.push(...FFMPEG_CONFIG.extraOutputArgs.trim().split(/\s+/));
    }

    args.push("-f", "mpegts", "pipe:1");

    return args;
}

function buildSourceUrl(req) {
    const base = UPSTREAM_URL.replace(/\/+$/, "");       // enlève les / en fin
    const path = req.originalUrl.replace(/^\/+/, "/");    // garantit un seul / au début
    return `${base}${path}`;
}

// =====================================================================
// Relais simple (pass-through) pour tout ce qui n'est pas un flux vidéo
// à réencoder : images, logos, get.php, token, etc.
// Aucune limite de activeStreams ici, aucun ffmpeg.
// =====================================================================
function proxyPassthrough(req, res, sourceUrl, reqId) {
    const startTime = Date.now();
    const client = sourceUrl.startsWith("https") ? https : http;

    console.log(`[#${reqId}] [PASSTHROUGH] Relais direct (sans ffmpeg) vers ${sourceUrl}`);

    let bytesRelayed = 0;
    let warnedLikelyVideo = false;

    const upstreamReq = client.get(sourceUrl, (upstreamRes) => {
        const contentType = upstreamRes.headers["content-type"] || "";
        console.log(`[#${reqId}] [PASSTHROUGH] Statut upstream=${upstreamRes.statusCode} Content-Type=${contentType}`);

        // --- Alerte si ça ressemble à un flux vidéo/audio passé sans réencodage ---
        if (/video|mpegurl|mp2t|octet-stream/i.test(contentType)) {
            console.warn(`[#${reqId}] [PASSTHROUGH][ALERTE] Content-Type="${contentType}" ressemble à un flux MEDIA envoyé SANS réencodage ! URL=${sourceUrl}`);
        }

        res.writeHead(upstreamRes.statusCode, upstreamRes.headers);
        upstreamRes.pipe(res);

        upstreamRes.on("data", (chunk) => {
            bytesRelayed += chunk.length;
            // --- Si le volume dépasse 2 Mo, ce n'est très probablement plus une simple image ---
            if (!warnedLikelyVideo && bytesRelayed > 2 * 1024 * 1024) {
                warnedLikelyVideo = true;
                console.warn(`[#${reqId}] [PASSTHROUGH][ALERTE] Plus de 2 Mo relayés sans réencodage, probablement un flux vidéo mal détecté ! URL=${sourceUrl}`);
            }
        });

        upstreamRes.on("end", () => {
            const duration = Date.now() - startTime;
            console.log(`[#${reqId}] [PASSTHROUGH] Terminé, durée=${duration}ms octets_relayés=${bytesRelayed}`);
        });
    });

    upstreamReq.on("error", (err) => {
        console.error(`[#${reqId}] [PASSTHROUGH ERROR] ${err.message}`);
        if (!res.headersSent) {
            res.status(502).send("Erreur relais upstream");
        } else {
            res.end();
        }
    });

    req.on("close", () => {
        const duration = Date.now() - startTime;
        console.log(`[#${reqId}] [PASSTHROUGH] Connexion fermée par le client, durée=${duration}ms octets_relayés=${bytesRelayed}`);
        upstreamReq.destroy();
    });
}

// =====================================================================
// Réencodage ffmpeg pour les vrais flux vidéo uniquement
// =====================================================================
function proxyTranscode(req, res, sourceUrl, reqId) {
    const startTime = Date.now();

    // --- Vérification de la limite de flux concurrents (seulement pour la transcodage) ---
    if (activeStreams >= MAX_STREAMS) {
        console.warn(`[#${reqId}] [REJECTED] Limite de flux atteinte (${activeStreams}/${MAX_STREAMS})`);
        return res.status(503).send("Maximum streams reached");
    }

    activeStreams++;
    console.log(`[#${reqId}] [CONNECT] ${sourceUrl} - Active streams: ${activeStreams}/${MAX_STREAMS}`);

    res.setHeader("Content-Type", "video/mp2t");
    res.setHeader("Cache-Control", "no-cache");
    res.setHeader("Connection", "keep-alive");

    const ffmpegArgs = buildFfmpegArgs(sourceUrl);

    console.log(`[#${reqId}] [FFMPEG] Commande: ffmpeg ${ffmpegArgs.join(" ")}`);

    const ffmpeg = spawn("ffmpeg", ffmpegArgs);

    let ffmpegStarted = false;
    let bytesSent = 0;

    ffmpeg.stdout.on("data", (chunk) => {
        if (!ffmpegStarted) {
            ffmpegStarted = true;
            console.log(`[#${reqId}] [FFMPEG] Premier octet reçu de ffmpeg après ${Date.now() - startTime}ms`);
        }
        bytesSent += chunk.length;
    });

    ffmpeg.stdout.pipe(res);

    ffmpeg.stderr.on("data", (data) => {
        console.log(`[#${reqId}] [FFMPEG-STDERR] ${data.toString().trim()}`);
    });

    ffmpeg.on("error", (err) => {
        console.error(`[#${reqId}] [FFMPEG SPAWN ERROR] Impossible de démarrer ffmpeg: ${err.message}`);
        if (!res.headersSent) {
            res.status(500).send("Impossible de démarrer ffmpeg");
        }
        cleanup("ffmpeg-spawn-error");
    });

    ffmpeg.on("exit", (code, signal) => {
        const duration = Date.now() - startTime;
        console.log(
            `[#${reqId}] [FFMPEG EXIT] code=${code} signal=${signal} durée=${duration}ms octets_envoyés=${bytesSent}`
        );
        if (code !== 0 && code !== null) {
            console.warn(`[#${reqId}] [FFMPEG EXIT] Code de sortie non-zéro, vérifier stderr ci-dessus`);
        }
        if (!res.writableEnded) {
            res.end();
        }
        cleanup("ffmpeg-exit");
    });

    res.on("error", (err) => {
        console.error(`[#${reqId}] [RESPONSE ERROR] ${err.message}`);
        cleanup("response-error");
    });

    let cleaned = false;
    function cleanup(reason) {
        if (cleaned) return;
        cleaned = true;

        if (ffmpeg && !ffmpeg.killed) {
            ffmpeg.kill("SIGKILL");
        }
        activeStreams = Math.max(0, activeStreams - 1);
        const duration = Date.now() - startTime;
        console.log(
            `[#${reqId}] [DISCONNECT] ${sourceUrl} - raison=${reason} durée=${duration}ms octets_envoyés=${bytesSent} - Active streams: ${activeStreams}/${MAX_STREAMS}`
        );
    }

    req.on("close", () => cleanup("client-closed"));
    res.on("close", () => cleanup("response-closed"));
}

// =====================================================================
// Route principale : bifurcation selon le type d'URL
// =====================================================================
app.get("*", (req, res) => {
    const reqId = ++requestCounter;
    const sourceUrl = buildSourceUrl(req);

    console.log(`[#${reqId}] [REQUEST] Méthode=${req.method} URL demandée=${req.originalUrl}`);
    console.log(`[#${reqId}] [REQUEST] URL upstream construite=${sourceUrl}`);

    if (isVideoStream(req.originalUrl)) {
        console.log(`[#${reqId}] [ROUTAGE] -> transcodage ffmpeg (flux vidéo détecté)`);
        proxyTranscode(req, res, sourceUrl, reqId);
    } else {
        console.log(`[#${reqId}] [ROUTAGE] -> relais direct (ressource non-vidéo)`);
        proxyPassthrough(req, res, sourceUrl, reqId);
    }
});

app.listen(PORT, () => {
    console.log(`[STARTUP] Serveur en écoute sur le port ${PORT}`);
    console.log(`[STARTUP] UPSTREAM_URL=${UPSTREAM_URL}`);
    console.log(`[STARTUP] MAX_STREAMS=${MAX_STREAMS}`);
    console.log(`[STARTUP] VIDEO_PATH_PATTERN=${VIDEO_PATH_PATTERN} (regex active: ${videoPathRegex})`);
    console.log(`[STARTUP] FFMPEG_CONFIG=${JSON.stringify(FFMPEG_CONFIG)}`);
});