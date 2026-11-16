"use strict";

/**
 * rtsp-resolver.js
 * Multi-brand RTSP URL builder + auto-detection.
 *
 *   resolveRtsp(device, username, password)  -> used at registration/verification
 *   buildRtspUrl(cameraWithCredentials)      -> used at streaming time
 */

const net = require("net");
const { spawn } = require("child_process");

const pad2 = n => String(n).padStart(2, "0");

const CANDIDATES = [
    {
        id: "hikvision",           // Hikvision, Prama, HiLook, EZVIZ
        brand: "prama",
        brands: ["hikvision", "hik", "prama", "hilook", "ezviz"],
        ports: [8000],
        build: (ch, s) => `/Streaming/Channels/${ch * 100 + (s === 0 ? 1 : 2)}`,
        altBuild: (ch, s) => `/Streaming/Channels/${ch * 100 + (s === 0 ? 2 : 1)}`
    },
    {
        id: "dahua",               // Dahua, CP Plus, Amcrest, Lorex, Imou
        brand: "dahua",
        brands: ["dahua", "cp plus", "cpplus", "cp-plus", "amcrest", "lorex", "imou", "honeywell"],
        ports: [37777],
        build: (ch, s) => `/cam/realmonitor?channel=${ch}&subtype=${s}`,
        altBuild: (ch, s) => `/cam/realmonitor?channel=${ch}&subtype=${s === 0 ? 1 : 0}`
    },
    {
        id: "hikvision-legacy",    // older Hikvision/Prama-style DVRs
        brand: "prama",
        brands: ["hikvision", "hik", "prama"],
        ports: [8000],
        build: (ch, s) => `/h264/ch${ch}/${s === 0 ? "main" : "sub"}/av_stream`
    },
    {
        id: "hikvision-isapi",
        brand: "prama",
        brands: ["hikvision", "hik", "prama"],
        ports: [8000],
        build: (ch, s) => `/ISAPI/Streaming/Channels/${ch * 100 + (s === 0 ? 1 : 2)}`
    },
    {
        id: "hikvision-simple",
        brand: "prama",
        brands: ["hikvision", "hik", "prama"],
        ports: [8000],
        build: (ch, s) => `/Streaming/Channels/${ch}`
    },
    {
        id: "uniview",
        brand: "uniview",
        brands: ["uniview", "unv", "uniarch"],
        build: (ch, s) => ch > 1 ? `/unicast/c${ch}/s${s}/live` : `/media/video${s + 1}`
    },
    {
        id: "axis",
        brand: "axis",
        brands: ["axis"],
        build: () => `/axis-media/media.amp`
    },
    {
        id: "tapo",                // TP-Link Tapo/VIGI and generic cams
        brand: "tapo",
        brands: ["tapo", "tp-link", "tplink", "vigi"],
        build: (ch, s) => `/stream${s + 1}`
    },
    {
        id: "reolink",
        brand: "reolink",
        brands: ["reolink"],
        build: (ch, s) => `/h264Preview_${pad2(ch)}_${s === 0 ? "main" : "sub"}`
    },
    {
        id: "foscam",
        brand: "foscam",
        brands: ["foscam"],
        build: (ch, s) => `/video${s === 0 ? "Main" : "Sub"}`
    },
    {
        id: "vivotek",
        brand: "vivotek",
        brands: ["vivotek"],
        build: (ch, s) => s === 0 ? `/live.sdp` : `/live2.sdp`
    },
    {
        id: "hanwha",              // Hanwha / Samsung Wisenet
        brand: "hanwha",
        brands: ["hanwha", "samsung", "wisenet"],
        build: (ch, s) => `/profile${s + 2}/media.smp`
    },
    {
        id: "bosch",
        brand: "bosch",
        brands: ["bosch"],
        build: () => `/rtsp_tunnel`
    },
    /* generic paths used by many OEM cameras */
    { id: "g-stream1",  brand: "generic", brands: [], build: () => `/stream1` },
    { id: "g-stream0",  brand: "generic", brands: [], build: () => `/stream0` },
    { id: "g-live",     brand: "generic", brands: [], build: () => `/live` },
    { id: "g-livesdp",  brand: "generic", brands: [], build: () => `/live.sdp` },
    { id: "g-h264",     brand: "generic", brands: [], build: () => `/h264` },
    { id: "g-11",       brand: "generic", brands: [], build: (ch, s) => `/${ch}${s + 1}` },
    { id: "g-1",        brand: "generic", brands: [], build: () => `/1` },
    { id: "g-ch0",      brand: "generic", brands: [], build: (ch, s) => `/ch0_${s}.h264` },
    { id: "g-cam-h264", brand: "generic", brands: [], build: (ch) => `/cam${ch}/h264` },
    { id: "g-video1",   brand: "generic", brands: [], build: () => `/video1` },
    { id: "g-onvif1",   brand: "generic", brands: [], build: () => `/onvif1` },
    { id: "g-media",    brand: "generic", brands: [], build: () => `/MediaInput/h264` },
    { id: "g-livech",   brand: "generic", brands: [], build: (ch, s) => `/live/ch${pad2(ch - 1)}_${s}` }
];

/* ------------------------------------------------------------
 * Helpers
 * ------------------------------------------------------------ */
function redact(text) {
    return String(text || "").replace(/:\/\/([^:@/\s]+):([^@/\s]+)@/g, "://***:***@");
}

function brandText(device) {
    return [
        device.brand, device.manufacturer, device.model,
        device.type, device.name, process.env.RTSP_BRAND,
        ...(device.scopes || [])
    ].filter(Boolean).join(" ").toLowerCase();
}

/* Candidates ordered so the most likely ones for this device come first. */
function orderedCandidates(device) {
    const text = brandText(device);
    const ports = device.ports || [];

    const isHik = /prama|hikvision|hik|hilook|ezviz/i.test(text) || ports.includes(8000);
    const isDahua = /dahua|cp[\s_-]?plus|cpplus|cp-plus|amcrest|lorex|imou|honeywell/i.test(text) || ports.includes(37777);

    const score = c => {
        if (c.id === "hikvision" && isHik) return 0;
        if (c.id === "dahua" && isDahua) return 0;
        if (c.id === "hikvision-legacy" && isHik) return 1;
        if (c.brands.some(b => text.includes(b))) return 0;
        if ((c.ports || []).some(p => ports.includes(p))) return 1;
        // Backwards compatibility for existing NVRs without explicit brand:
        if (c.id === "dahua" && (text.includes("nvr") || device.type === "camera/nvr") && !isHik) return 1;
        return 2;
    };

    return CANDIDATES
        .map((c, i) => ({ c, i, s: score(c) }))
        .sort((a, b) => a.s - b.s || a.i - b.i)
        .map(x => x.c);
}

function rtspUrlFor(ip, port, user, pass, path) {
    // IMPORTANT: Do NOT use encodeURIComponent on the password.
    // ffmpeg's RTSP URL parser takes the LAST '@' as the credential/host
    // separator, so a raw '@' in the password is handled correctly.
    // If we encode '@' as '%40', ffmpeg passes the literal string '%40' to
    // its Digest MD5 computation instead of decoding it first -- the camera
    // receives a wrong hash and returns 401 for every path.
    // We only encode ':' (which would split user:pass prematurely) and '%'
    // (to avoid accidental double-decode of any percent sequence in the password).
    const encUser = encodeURIComponent(user);
    const encPass = String(pass)
        .replace(/%/g, '%25')   // encode literal % first to avoid double-encoding
        .replace(/:/g, '%3A');  // colon would split user:pass parsing
    // All other special chars (@ # ? & = space etc.) are left raw;
    // ffmpeg RTSP handles them correctly when they appear before the last @.
    return `rtsp://${encUser}:${encPass}@${ip}:${port}${path}`;
}

function checkPort(ip, port, timeout = 2000) {
    return new Promise(resolve => {
        const sock = net.connect({ host: ip, port });
        const done = ok => { sock.destroy(); resolve(ok); };
        sock.setTimeout(timeout, () => done(false));
        sock.on("connect", () => done(true));
        sock.on("error", () => done(false));
    });
}

function classify(err) {
    if (/401|Unauthorized/i.test(err)) return "auth";
    if (/404|Not Found|461|Unsupported/i.test(err)) return "notfound";
    if (/refused|timed out|No route|unreachable|failed/i.test(err)) return "network";
    return "other";
}

function probeWithFfmpeg(url, timeoutMs = 4000) {
    return new Promise(resolve => {
        const p = spawn("ffmpeg", [
            "-hide_banner",
            "-loglevel", "error",
            "-rtsp_transport", "tcp",
            "-timeout", "2500000",
            "-i", url,
            "-t", "1",
            "-f", "null",
            "-"
        ], { stdio: ["ignore", "ignore", "pipe"] });

        let err = "", done = false;

        const finish = r => {
            if (done) return;
            done = true;
            clearTimeout(timer);
            try { p.kill("SIGKILL"); } catch (_) {}
            resolve(r);
        };

        const timer = setTimeout(() => finish({ ok: false, reason: "timeout", error: "timeout" }), timeoutMs);

        p.stderr.on("data", d => err += d);
        p.on("error", e => finish({ ok: false, reason: "spawn", error: `ffmpeg not available: ${e.message}` }));
        p.on("close", code => {
            if (code === 0) return finish({ ok: true });
            finish({ ok: false, reason: classify(err), error: redact(err.trim().slice(-300)) });
        });
    });
}

function probeUrl(url, timeoutMs = 4000) {
    return new Promise(resolve => {
        const p = spawn("ffprobe", [
            "-v", "error",
            "-rtsp_transport", "tcp",
            "-timeout", "2500000",
            "-select_streams", "v:0",
            "-show_entries", "stream=codec_name,width,height",
            "-of", "json",
            url
        ], { stdio: ["ignore", "pipe", "pipe"] });

        let out = "", err = "", done = false;

        const finish = r => {
            if (done) return;
            done = true;
            clearTimeout(timer);
            try { p.kill("SIGKILL"); } catch (_) {}
            resolve(r);
        };

        const timer = setTimeout(() => finish({ ok: false, reason: "timeout", error: "timeout" }), timeoutMs);

        p.stdout.on("data", d => out += d);
        p.stderr.on("data", d => err += d);
        p.on("error", () => {
            probeWithFfmpeg(url, timeoutMs).then(finish);
        });
        p.on("close", code => {
            try {
                const s = (JSON.parse(out || "{}").streams || [])[0];
                if (s) return finish({ ok: true, codec: s.codec_name, width: s.width, height: s.height });
            } catch (_) {}
            if (code === 0 && out) return finish({ ok: true });
            finish({ ok: false, reason: classify(err), error: redact(err.trim().slice(-300)) });
        });
    });
}

/* ------------------------------------------------------------
 * Optional ONVIF lookup
 * ------------------------------------------------------------ */
async function onvifStreamUri(ip, username, password) {
    let Cam;
    try { Cam = require("onvif").Cam; } catch (_) { return null; }

    for (const port of [80, 8000, 8080, 2020, 8899]) {
        const uri = await new Promise(resolve => {
            try {
                new Cam({ hostname: ip, username, password, port, timeout: 3500 }, function (err) {
                    if (err) return resolve(null);
                    this.getStreamUri({ protocol: "RTSP" }, (e, s) => resolve(e || !s ? null : s.uri));
                });
            } catch (_) { resolve(null); }
        });

        if (uri) {
            try {
                const u = new URL(uri);
                return {
                    path: u.pathname + u.search,
                    port: Number(u.port) || 554
                };
            } catch (_) {}
        }
    }
    return null;
}

/* ------------------------------------------------------------
 * REGISTRATION / VERIFICATION: find the working RTSP path.
 * ------------------------------------------------------------ */
async function resolveRtsp(device, username, password) {
    if (!device || !device.ip) return { success: false, error: "device.ip is required" };

    const ip = device.ip;
    const channel = Number(device.channel || 1);
    const subtype = Number(device.subtype ?? 0);

    /* 1. find an open RTSP port */
    const portList = [...new Set([Number(device.rtspPort) || 554, 554, 8554, 10554])];
    let port = null;
    for (const p of portList) {
        if (await checkPort(ip, p)) { port = p; break; }
    }
    if (!port) {
        return {
            success: false,
            error: `No RTSP port open on ${ip} (tried ${portList.join(", ")}). Enable RTSP in the camera or check the network/VLAN.`
        };
    }

    const tried = [];
    let authFailCount = 0;

    /* 2. try custom URL first if supplied */
    if (device.rtspUrl) {
        const encPass = String(password).replace(/%/g, '%25').replace(/:/g, '%3A');
        const url = String(device.rtspUrl)
            .replace("{username}", encodeURIComponent(username))
            .replace("{password}", encPass);
        const r = await probeUrl(url);
        tried.push({ id: "custom", ok: r.ok, reason: r.reason });
        if (r.ok) {
            return {
                success: true,
                rtspProfile: "custom",
                rtspPort: port,
                rtspPath: device.rtspUrl,
                brand: device.brand || "",
                codec: r.codec, width: r.width, height: r.height,
                tried
            };
        }
        if (r.reason === "auth") authFailCount++;
    }

    /* 3. try custom rtspPath if supplied */
    if (device.rtspPath) {
        let path = String(device.rtspPath)
            .replace("{channel}", String(channel))
            .replace("{subtype}", String(subtype));
        if (!path.startsWith("/")) path = "/" + path;
        const r = await probeUrl(rtspUrlFor(ip, port, username, password, path));
        tried.push({ id: "configured-path", ok: r.ok, reason: r.reason });
        if (r.ok) {
            return {
                success: true,
                rtspProfile: device.rtspProfile || "configured",
                rtspPath: path,
                rtspPort: port,
                brand: device.brand || "",
                codec: r.codec, width: r.width, height: r.height,
                tried
            };
        }
        if (r.reason === "auth") authFailCount++;
    }

    /* 4. brand-ordered candidates */
    const candidates = orderedCandidates(device);

    for (const cand of candidates) {
        // Try requested subtype (main or sub)
        const path = cand.build(channel, subtype);
        const r = await probeUrl(rtspUrlFor(ip, port, username, password, path));
        tried.push({ id: cand.id, path, ok: r.ok, reason: r.reason });
        console.log(`[RTSP PROBE] ${ip} ${cand.id} ${path} -> ${r.ok ? "OK" : r.reason}`);

        if (r.ok) {
            return {
                success: true,
                rtspProfile: cand.id,
                rtspPath: path,
                rtspPort: port,
                brand: cand.brand || (cand.id === "hikvision" ? "prama" : cand.id === "dahua" ? "dahua" : ""),
                codec: r.codec, width: r.width, height: r.height,
                tried
            };
        }

        if (r.reason === "auth") {
            authFailCount++;
        }

        // If alternate stream is defined and main failed, test alternate stream (e.g. sub if main failed)
        if (cand.altBuild) {
            const altPath = cand.altBuild(channel, subtype);
            const rAlt = await probeUrl(rtspUrlFor(ip, port, username, password, altPath));
            tried.push({ id: `${cand.id}-alt`, path: altPath, ok: rAlt.ok, reason: rAlt.reason });
            console.log(`[RTSP PROBE] ${ip} ${cand.id}-alt ${altPath} -> ${rAlt.ok ? "OK" : rAlt.reason}`);

            if (rAlt.ok) {
                return {
                    success: true,
                    rtspProfile: cand.id,
                    rtspPath: altPath,
                    rtspPort: port,
                    brand: cand.brand || (cand.id === "hikvision" ? "prama" : cand.id === "dahua" ? "dahua" : ""),
                    codec: rAlt.codec, width: rAlt.width, height: rAlt.height,
                    tried
                };
            }
        }
    }

    /* 5. ONVIF fallback */
    const onvif = await onvifStreamUri(ip, username, password);
    if (onvif) {
        const r = await probeUrl(rtspUrlFor(ip, onvif.port, username, password, onvif.path));
        tried.push({ id: "onvif", ok: r.ok, reason: r.reason });
        if (r.ok) {
            return {
                success: true,
                rtspProfile: "onvif",
                rtspPath: onvif.path,
                rtspPort: onvif.port,
                brand: device.brand || "",
                codec: r.codec, width: r.width, height: r.height,
                tried
            };
        }
    }

    if (authFailCount > 0) {
        return authFail(tried);
    }

    return {
        success: false,
        error:
            "RTSP port is open but no known stream path worked. " +
            "Please check camera RTSP settings and permissions.",
        tried
    };
}

function authFail(tried) {
    return {
        success: false,
        error:
            "Authentication failed (401). Check username/password, make sure the camera " +
            "account is not locked, and set RTSP Authentication to digest/basic.",
        tried
    };
}

/* ------------------------------------------------------------
 * STREAMING TIME: build the URL from stored camera data.
 * `device` must include credentials: { username, password }.
 * ------------------------------------------------------------ */
function buildRtspUrl(device) {
    if (!device || !device.ip) throw new Error("Camera IP is missing");

    const username = device.credentials?.username;
    const password = device.credentials?.password;
    if (!username || !password) {
        throw new Error(`Stored camera credentials are missing for ${device.ip}`);
    }

    const channel = Number(device.channel || 1);
    const subtype = Number(device.subtype ?? 0);
    const port = Number(device.rtspPort || 554);

    // 1. Explicit full custom URL
    if (device.rtspUrl) {
        const encPass = String(password).replace(/%/g, '%25').replace(/:/g, '%3A');
        return String(device.rtspUrl)
            .replace("{username}", encodeURIComponent(username))
            .replace("{password}", encPass);
    }

    // 2. Explicit or saved rtspPath
    if (device.rtspPath) {
        let path = String(device.rtspPath)
            .replace("{channel}", String(channel))
            .replace("{subtype}", String(subtype));
        if (!path.startsWith("/")) path = "/" + path;
        return rtspUrlFor(device.ip, port, username, password, path);
    }

    // 3. Saved rtspProfile
    if (device.rtspProfile) {
        const cand = CANDIDATES.find(c => c.id === device.rtspProfile);
        if (cand) {
            return rtspUrlFor(device.ip, port, username, password, cand.build(channel, subtype));
        }
    }

    // 4. Heuristic candidate selection
    const cand = orderedCandidates(device)[0];
    return rtspUrlFor(device.ip, port, username, password, cand.build(channel, subtype));
}

module.exports = { resolveRtsp, buildRtspUrl, probeUrl, probeWithFfmpeg, redact, CANDIDATES, orderedCandidates };
