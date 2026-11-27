"use strict";

/**
 * rtsp-auth-proxy.js
 *
 * A tiny local RTSP proxy that does the camera login itself.
 *
 *   ffmpeg  ->  rtsp://127.0.0.1:<proxyPort>/path   (no credentials)
 *   proxy   ->  camera:554                          (adds Digest/Basic login)
 *
 * Why: ffmpeg can only answer MD5 Digest, and when a camera offers several
 * challenges at once (for example MD5 + SHA-256) ffmpeg may pick the wrong one.
 * The proxy reads all challenges, prefers SHA-256, falls back to MD5/Basic,
 * and replays the request with the login. RTP-over-TCP media passes through
 * untouched. The proxy listens on 127.0.0.1 only.
 *
 * Disable with:  RTSP_AUTH_PROXY=off
 */

const net = require("net");
const crypto = require("crypto");

const md5 = s => crypto.createHash("md5").update(s).digest("hex");
const sha256 = s => crypto.createHash("sha256").update(s).digest("hex");

/* key -> { cfg, server, ready } */
const proxies = new Map();

function keyFor(ip, port, username, password) {
    const h = crypto.createHash("sha1").update(String(password)).digest("hex").slice(0, 12);
    return `${ip}:${port}:${username}:${h}`;
}

/* ------------------------------------------------------------
 * Authentication helpers
 * ------------------------------------------------------------ */
function parseChallenges(headText) {
    const out = [];
    for (const line of headText.split("\r\n")) {
        if (!/^www-authenticate:/i.test(line)) continue;
        const value = line.slice(line.indexOf(":") + 1).trim();
        const scheme = value.split(/\s+/)[0].toLowerCase();
        const params = {};
        for (const m of value.matchAll(/(\w+)=(?:"([^"]*)"|([^,\s]*))/g)) {
            params[m[1].toLowerCase()] = m[2] !== undefined ? m[2] : m[3];
        }
        out.push({ scheme, params });
    }
    return out;
}

function algorithmOf(ch) {
    return String(ch.params.algorithm || "MD5").toUpperCase();
}

function labelOf(ch) {
    return ch.scheme === "digest" ? `digest/${algorithmOf(ch)}` : ch.scheme;
}

/*
 * Challenges in the order they should be tried:
 * the algorithm that worked before, then SHA-256, then MD5, then Basic.
 */
function orderChallenges(challenges, preferred) {
    const rank = c => {
        if (preferred && labelOf(c) === preferred) return 0;
        if (c.scheme === "digest" && algorithmOf(c).startsWith("SHA-256")) return 1;
        if (c.scheme === "digest") return 2;
        if (c.scheme === "basic") return 3;
        return 9;
    };
    return challenges
        .filter(c => c.scheme === "digest" || c.scheme === "basic")
        .sort((a, b) => rank(a) - rank(b));
}

function buildAuthorization(ch, user, pass, method, uri, st) {
    if (ch.scheme === "basic") {
        return "Basic " + Buffer.from(`${user}:${pass}`).toString("base64");
    }

    const p = ch.params;
    const alg = algorithmOf(ch);
    const H = alg.startsWith("SHA-256") ? sha256 : md5;
    const cnonce = crypto.randomBytes(8).toString("hex");
    const nc = (++st.nc).toString(16).padStart(8, "0");

    let ha1 = H(`${user}:${p.realm}:${pass}`);
    if (alg.endsWith("-SESS")) ha1 = H(`${ha1}:${p.nonce}:${cnonce}`);

    const ha2 = H(`${method}:${uri}`);
    const useQop = String(p.qop || "").split(",").map(s => s.trim()).includes("auth");

    const response = useQop
        ? H(`${ha1}:${p.nonce}:${nc}:${cnonce}:auth:${ha2}`)
        : H(`${ha1}:${p.nonce}:${ha2}`);

    let h =
        `Digest username="${user}", realm="${p.realm}", nonce="${p.nonce}", ` +
        `uri="${uri}", response="${response}"`;
    if (p.algorithm) h += `, algorithm=${p.algorithm}`;
    if (p.opaque) h += `, opaque="${p.opaque}"`;
    if (useQop) h += `, qop=auth, nc=${nc}, cnonce="${cnonce}"`;
    return h;
}

/* ------------------------------------------------------------
 * RTSP stream splitter: separates text messages from
 * interleaved binary frames ('$' + channel + 16-bit length).
 * ------------------------------------------------------------ */
function makeSplitter(onInterleaved, onMessage) {
    let buf = Buffer.alloc(0);

    return chunk => {
        buf = Buffer.concat([buf, chunk]);

        for (;;) {
            if (!buf.length) return;

            if (buf[0] === 0x24) {
                if (buf.length < 4) return;
                const total = 4 + buf.readUInt16BE(2);
                if (buf.length < total) return;
                onInterleaved(buf.subarray(0, total));
                buf = buf.subarray(total);
                continue;
            }

            if (buf[0] === 0x0d || buf[0] === 0x0a) {
                buf = buf.subarray(1);
                continue;
            }

            const end = buf.indexOf("\r\n\r\n");
            if (end < 0) {
                if (buf.length > 65536) throw new Error("RTSP header too large");
                return;
            }

            const head = buf.subarray(0, end).toString("latin1");
            const m = /^content-length:\s*(\d+)/im.exec(head);
            const total = end + 4 + (m ? Number(m[1]) : 0);
            if (buf.length < total) return;

            const body = buf.subarray(end + 4, total);
            buf = buf.subarray(total);
            onMessage(head, body);
        }
    };
}

/* ------------------------------------------------------------
 * One client connection
 * ------------------------------------------------------------ */
function handleClient(client, cfg) {
    const upstream = net.connect({ host: cfg.host, port: cfg.port });
    client.setNoDelay(true);
    upstream.setNoDelay(true);

    const proxyBases = [
        `rtsp://127.0.0.1:${cfg.proxyPort}`,
        `rtsp://localhost:${cfg.proxyPort}`
    ];
    const camBase = `rtsp://${cfg.host}:${cfg.port}`;

    const state = { challenge: null, nc: 0, pending: null };
    let closed = false;

    function close() {
        if (closed) return;
        closed = true;
        try { client.destroy(); } catch (_) {}
        try { upstream.destroy(); } catch (_) {}
    }

    function forward(to, from, data) {
        if (!to.write(data)) {
            from.pause();
            to.once("drain", () => from.resume());
        }
    }

    function sendRequest(req) {
        const lines = req.lines.slice();
        const cooling = cfg.badUntil && Date.now() < cfg.badUntil;
        if (state.challenge && !cooling) {
            lines.push(
                "Authorization: " +
                buildAuthorization(state.challenge, cfg.username, cfg.password, req.method, req.uri, state)
            );
        }
        upstream.write(
            Buffer.concat([Buffer.from(lines.join("\r\n") + "\r\n\r\n", "latin1"), req.body])
        );
    }

    /* browser-side ffmpeg -> camera */
    const fromClient = makeSplitter(
        frame => forward(upstream, client, frame),
        (head, body) => {
            let lines = head.split("\r\n");

            lines = lines
                .map(l => proxyBases.reduce((s, b) => s.split(b).join(camBase), l))
                .filter(l => !/^authorization:/i.test(l));

            const [method, uri] = lines[0].split(" ");
            const req = { method, uri, lines, body, tried: new Set() };
            state.pending = req;
            sendRequest(req);
        }
    );

    /* camera -> ffmpeg */
    const fromUpstream = makeSplitter(
        frame => forward(client, upstream, frame),
        (head, body) => {
            const status = head.split("\r\n")[0];
            const is401 = /^RTSP\/1\.0 401/.test(status);
            const req = state.pending;

            if (is401 && req) {
                const cooling = cfg.badUntil && Date.now() < cfg.badUntil;
                const options = cooling
                    ? []
                    : orderChallenges(parseChallenges(head), cfg.preferred)
                          .filter(c => !req.tried.has(labelOf(c)));

                if (options.length) {
                    const ch = options[0];
                    req.tried.add(labelOf(ch));
                    state.challenge = ch;
                    state.nc = 0;
                    console.log(`[RTSP-PROXY ${cfg.host}] camera asks for login; trying ${labelOf(ch)}`);
                    sendRequest(req);
                    return;
                }

                if (req.tried.size > 0 && !cooling) {
                    cfg.badUntil = Date.now() + 120000;
                    console.log(
                        `[RTSP-PROXY ${cfg.host}] camera rejected the login (${[...req.tried].join(", ")}). ` +
                        `Not retrying for 2 minutes to avoid locking the account.`
                    );
                }
            } else if (state.challenge && !is401) {
                const label = labelOf(state.challenge);
                if (cfg.preferred !== label) {
                    cfg.preferred = label;
                    console.log(`[RTSP-PROXY ${cfg.host}] login accepted using ${label}`);
                }
            }

            forward(client, upstream, Buffer.concat([Buffer.from(head + "\r\n\r\n", "latin1"), body]));
        }
    );

    client.on("data", chunk => { try { fromClient(chunk); } catch (e) { close(); } });
    upstream.on("data", chunk => { try { fromUpstream(chunk); } catch (e) { close(); } });

    client.on("close", close);
    client.on("error", close);
    upstream.on("close", close);
    upstream.on("error", e => {
        console.log(`[RTSP-PROXY ${cfg.host}] upstream error: ${e.message}`);
        close();
    });
}

/* ------------------------------------------------------------
 * Public API
 * ------------------------------------------------------------ */
function ensureAuthProxy({ ip, port, username, password }) {
    if (process.env.RTSP_AUTH_PROXY === "off") return Promise.resolve(null);

    const key = keyFor(ip, port, username, password);
    const existing = proxies.get(key);
    if (existing) return existing.ready;

    const cfg = { host: ip, port: Number(port), username, password: String(password), proxyPort: 0, preferred: null, badUntil: 0 };
    const entry = { cfg, server: null, ready: null };

    entry.ready = new Promise((resolve, reject) => {
        const server = net.createServer(sock => handleClient(sock, cfg));
        server.on("error", reject);
        server.listen(0, "127.0.0.1", () => {
            cfg.proxyPort = server.address().port;
            entry.server = server;
            server.unref();
            console.log(`[RTSP-PROXY ${ip}] listening on 127.0.0.1:${cfg.proxyPort}`);
            resolve(cfg.proxyPort);
        });
    });

    proxies.set(key, entry);
    entry.ready.catch(() => proxies.delete(key));
    return entry.ready;
}

/* Synchronous lookup: base URL of an existing proxy, or null. */
function getProxyBase(ip, port, username, password) {
    const e = proxies.get(keyFor(ip, port, username, password));
    return e && e.cfg.proxyPort ? `rtsp://127.0.0.1:${e.cfg.proxyPort}` : null;
}

function closeAllProxies() {
    for (const e of proxies.values()) {
        try { e.server && e.server.close(); } catch (_) {}
    }
    proxies.clear();
}

module.exports = { ensureAuthProxy, getProxyBase, closeAllProxies };