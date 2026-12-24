import http from "node:http";
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { gzip as gzipCb } from "node:zlib";
import { promisify } from "node:util";
import { setDefaultResultOrder } from "node:dns";

const gzipAsync = promisify(gzipCb);
import { Cache } from "./lib/cache.mjs";
import { Sources } from "./lib/sources.mjs";
import { Snapshot } from "./lib/snapshot.mjs";
import { loadDanAsset } from "./lib/dan-assets.mjs";
import { Visitors } from "./lib/visitors.mjs";

const root = path.dirname(fileURLToPath(import.meta.url));
setDefaultResultOrder("ipv4first");
const config = JSON.parse(
  await fsp.readFile(path.join(root, "config.json"), "utf8"),
);
const redisUrl = process.env.PPY_REDIS_URL || config.redisUrl || null;
const postgresUrl = process.env.PPY_POSTGRES_URL || config.postgresUrl || null;
const nodeRole = process.env.PPY_NODE_ROLE || config.nodeRole || "worker";

const redis = redisUrl
  ? new (await import("./lib/redis-cache.mjs")).RedisCache(redisUrl)
  : null;
if (redis) await redis.connect();
const cache = new Cache(path.join(root, "data"), {
  memoryBytes:
    Math.max(0, Math.min(256, Number(config.memoryCacheMB) || 0)) * 1048576,
  redis,
  disableSqlite:
    config.disableSqliteCache !== undefined
      ? Boolean(config.disableSqliteCache)
      : Boolean(redis && postgresUrl),
  maxDiskAgeMs: nodeRole === "gateway" ? 3 * 86400 * 1000 : 0,
});
let oauth;
try { oauth = JSON.parse(await fsp.readFile(path.join(root, 'oauth.local.json'), 'utf8')); }
catch (error) { if (error.code !== 'ENOENT') throw new Error('Invalid local OAuth configuration.'); }
if (oauth) oauth.tokenCacheFile = path.join(root, 'data/oauth-token.local.json');
const sources = new Sources(cache, {
  oauth,
  maniaTrackerKey: config.maniaTrackerKey || oauth?.maniaTrackerKey,
  maniaTrackerBackupKey: config.maniaTrackerBackupKey || oauth?.maniaTrackerBackupKey,
  localBeatmapDirectory: config.localBeatmapDirectory,
  preferOfficialMaps: nodeRole === "gateway",
});
sources.snapshot = new Snapshot(path.join(root, 'data/snapshot/snapshot.sqlite'));

let globalIndex;
if (postgresUrl) {
  const { GlobalIndexPg } = await import("./lib/global-index-pg.mjs");
  globalIndex = new GlobalIndexPg(postgresUrl, sources, cache, {
    autoStart: config.disableBackgroundSync !== true && nodeRole === "worker",
    role: nodeRole,
    dataDir: path.join(root, "data"),
  });
  await globalIndex.init();
} else {
  const { GlobalIndex } = await import("./lib/global-index.mjs");
  globalIndex = new GlobalIndex(path.join(root, "data"), sources, cache, {
    autoStart: config.disableBackgroundSync !== true,
  });
}
sources.globalIndex = globalIndex;
const mime = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".otf": "font/otf",
  ".ttf": "font/ttf",
  ".svg": "image/svg+xml",
  ".png": "image/png",
};
let port = Number(process.env.PPHELPER_PORT) || 7277;
const publicOrigin = config.publicOrigin ? new URL(config.publicOrigin).origin : null;
const visitors = new Visitors(sources,cache,path.join(root,'downloads'),!!publicOrigin);
const imgDir = path.join(root, "data", "img-cache");
const imgMem = new Map();
const imgInflight = new Map();

async function fetchCachedImage(href) {
  const mem = imgMem.get(href);
  if (mem && Date.now() - mem.ts < 604800000) {
    imgMem.delete(href);
    imgMem.set(href, mem);
    return mem;
  }
  if (imgInflight.has(href)) return imgInflight.get(href);
  const task = (async () => {
    const hash = createHash("sha1").update(href).digest("hex");
    const diskMeta = path.join(imgDir, `${hash}.json`);
    const diskBin = path.join(imgDir, `${hash}.bin`);
    try {
      const st = await fsp.stat(diskBin);
      if (Date.now() - st.mtimeMs < 604800000) {
        const [metaRaw, buf] = await Promise.all([
          fsp.readFile(diskMeta, "utf8"),
          fsp.readFile(diskBin),
        ]);
        const { type } = JSON.parse(metaRaw);
        const entry = { type, buf, etag: `W/"${hash.slice(0, 16)}-${buf.length}"`, ts: st.mtimeMs };
        if (imgMem.size >= 240) imgMem.delete(imgMem.keys().next().value);
        imgMem.set(href, entry);
        return entry;
      }
    } catch {}
    const response = await fetch(href, { signal: AbortSignal.timeout(15000) });
    const type = response.headers.get("content-type") || "";
    if (!response.ok || !/^image\/(jpeg|png|webp|gif|svg\+xml)/.test(type))
      throw new Error("Image unavailable.");
    const buf = Buffer.from(await response.arrayBuffer());
    if (buf.length > 5000000) throw new Error("Image is too large.");
    const entry = { type, buf, etag: `W/"${hash.slice(0, 16)}-${buf.length}"`, ts: Date.now() };
    if (imgMem.size >= 240) imgMem.delete(imgMem.keys().next().value);
    imgMem.set(href, entry);
    fsp
      .mkdir(imgDir, { recursive: true })
      .then(() =>
        Promise.all([
          fsp.writeFile(diskMeta, JSON.stringify({ type })),
          fsp.writeFile(diskBin, buf),
        ]),
      )
      .catch(() => {});
    return entry;
  })().finally(() => imgInflight.delete(href));
  imgInflight.set(href, task);
  return task;
}
function json(res, status, data, req = null) {
  const raw = JSON.stringify(data);
  if (
    raw.length > 4096 &&
    req &&
    /\bgzip\b/i.test(req.headers["accept-encoding"] || "")
  ) {
    gzipAsync(Buffer.from(raw), { level: 1 })
      .then((compressed) => {
        res.writeHead(status, {
          "Content-Type": "application/json; charset=utf-8",
          "Content-Encoding": "gzip",
          Vary: "Accept-Encoding",
          "Content-Length": compressed.length,
          "Cache-Control": "no-store",
        });
        res.end(compressed);
      })
      .catch(() => {
        if (!res.headersSent) {
          res.writeHead(status, {
            "Content-Type": "application/json; charset=utf-8",
            "Cache-Control": "no-store",
          });
          res.end(raw);
        }
      });
    return;
  }
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
  });
  res.end(raw);
}
async function body(req) {
  let data = "";
  for await (const chunk of req) {
    data += chunk;
    if (data.length > 200000) throw new Error("The request is too large.");
  }
  return data ? JSON.parse(data) : {};
}
const server = http.createServer(async (req, res) => {
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("Referrer-Policy", "no-referrer");
  if (![`127.0.0.1:${port}`, `localhost:${port}`].includes(req.headers.host))
    return json(res, 403, { error: "Invalid host." });
  if (
    req.headers.origin &&
    ![`http://127.0.0.1:${port}`, `http://localhost:${port}`, publicOrigin].includes(
      req.headers.origin,
    )
  )
    return json(res, 403, { error: "Invalid origin." });
  const url = new URL(req.url, `http://127.0.0.1:${port}`);
  try {
    // Stateless public endpoints FIRST (never emit Set-Cookie, enabling full browser & CDN edge caching!)
    if (req.method === "GET" && url.pathname === "/api/health")
      return json(res, 200, { app: "mania-7k-pp-helper", root, port });
    if (req.method === "GET" && url.pathname === "/api/sync/status")
      return json(res, 200, await globalIndex.status());
    if (
      req.method === "GET" &&
      (url.pathname === "/api/player" || url.pathname === "/api/player/analyze")
    ) {
      const userQuery = url.searchParams.get("user") || "";
      const keys = Number(url.searchParams.get("keys")) === 4 ? 4 : 7;
      const refresh = ["1", "true"].includes(
        (url.searchParams.get("refresh") || "").toLowerCase(),
      );
      const autoKeys = ["1", "true"].includes(
        (url.searchParams.get("auto_keys") || "").toLowerCase(),
      );
      const headerAuth = req.headers.authorization || "";
      const bearerToken = headerAuth.startsWith("Bearer ")
        ? headerAuth.slice(7).trim()
        : "";
      const profile = await sources.withForeground(() =>
        sources.analyzePlayer(
          { user: userQuery, keys, autoKeys, refresh, bearerToken },
          AbortSignal.timeout(90000),
        ),
      );
      return json(res, 200, profile, req);
    }
    if (req.method === "GET" && url.pathname === "/api/image") {
      const imageUrl = new URL(url.searchParams.get("url"));
      if (
        imageUrl.protocol !== "https:" ||
        imageUrl.port ||
        !(
          ["a.ppy.sh", "assets.ppy.sh"].includes(imageUrl.hostname) ||
          (imageUrl.hostname === "osu.ppy.sh" &&
            /^\/assets\/images\/flags\/[a-f0-9-]+\.svg$/.test(
              imageUrl.pathname,
            ))
        )
      )
        return json(res, 400, { error: "Unsupported image source." });
      const stored = await fetchCachedImage(imageUrl.href);
      if (req.headers["if-none-match"] === stored.etag) {
        res.writeHead(304, {
          ETag: stored.etag,
          "Cache-Control": "public, max-age=604800, immutable",
        });
        res.end();
        return;
      }
      res.writeHead(200, {
        "Content-Type": stored.type,
        "Content-Length": stored.buf.length,
        ETag: stored.etag,
        "Cache-Control": "public, max-age=604800, immutable",
        "Content-Security-Policy":
          "default-src 'none'; style-src 'unsafe-inline'; sandbox",
      });
      res.end(stored.buf);
      return;
    }
    if ((req.method === "GET" || req.method === "HEAD") && url.pathname.startsWith("/assets/dans/")) {
      const bytes = await loadDanAsset(url.pathname, cache, { root });
      if (!bytes) return json(res, 404, { error: "Unknown dan badge." });
      res.writeHead(200, {
        "Content-Type": "image/svg+xml",
        "Content-Length": bytes.length,
        "Cache-Control": "public, max-age=604800, immutable",
        "Content-Security-Policy":
          "default-src 'none'; style-src 'unsafe-inline'; sandbox",
      });
      res.end(req.method === "HEAD" ? undefined : bytes);
      return;
    }
    if ((req.method === "GET" || req.method === "HEAD") && !url.pathname.startsWith("/api/")) {
      const base = path.join(root, "public");
      const filename = path.resolve(
        base,
        "." +
          decodeURIComponent(url.pathname === "/" ? "/index.html" : url.pathname),
      );
      if (!filename.startsWith(base + path.sep))
        return json(res, 403, { error: "Invalid path." });
      const stat = await fsp.stat(filename).catch(() => null);
      if (!stat?.isFile()) return json(res, 404, { error: "File not found." });
      const etag = `W/"${stat.size.toString(16)}-${Math.trunc(stat.mtimeMs).toString(16)}"`;
      const isImmutable =
        url.pathname.includes("/vendor/") ||
        url.pathname.includes("/fonts/") ||
        url.searchParams.has("v");
      const cacheControl = isImmutable
        ? "public, max-age=604800, immutable"
        : "public, max-age=0, must-revalidate";
      if (req.headers["if-none-match"] === etag) {
        res.writeHead(304, { ETag: etag, "Cache-Control": cacheControl });
        res.end();
        return;
      }
      const ext = path.extname(filename);
      const contentType = mime[ext] || "application/octet-stream";
      if (
        req.method === "GET" &&
        stat.size > 1024 &&
        stat.size < 2097152 &&
        [".html", ".js", ".css", ".svg"].includes(ext) &&
        /\bgzip\b/i.test(req.headers["accept-encoding"] || "")
      ) {
        const rawBytes = await fsp.readFile(filename);
        const compressed = await gzipAsync(rawBytes, { level: 6 });
        res.writeHead(200, {
          "Content-Type": contentType,
          "Content-Encoding": "gzip",
          Vary: "Accept-Encoding",
          "Content-Length": compressed.length,
          ETag: etag,
          "Cache-Control": cacheControl,
        });
        res.end(compressed);
        return;
      }
      res.writeHead(200, {
        "Content-Type": contentType,
        "Content-Length": stat.size,
        ETag: etag,
        "Cache-Control": cacheControl,
      });
      if (req.method === "HEAD") res.end();
      else fs.createReadStream(filename).pipe(res);
      return;
    }

    const {jobs,downloads,token}=visitors.get(req,res);
    if (req.method === 'GET' && /^\/api\/downloads\/files\/\d+$/.test(url.pathname)) {
      const id = Number(url.pathname.split('/').at(-1));
      if (!downloads.status()?.items.some(item=>item.id===id&&item.status==='saved'))
        return json(res,404,{error:'Downloaded file is not available.'});
      const filename=path.join(downloads.directory,`${id}-novideo.osz`);
      const stat=await fsp.stat(filename);
      res.writeHead(200,{'Content-Type':'application/octet-stream','Content-Length':stat.size,
        'Content-Disposition':`attachment; filename="${id}-novideo.osz"`,'Cache-Control':'private, no-store'});
      fs.createReadStream(filename).pipe(res);
      return;
    }
    if (req.method === "GET" && url.pathname === "/api/info")
      return json(res, 200, {
        token,
        root,
        download_directory: downloads.directory,
        hosted: !!publicOrigin,
        active_job:
          [...jobs.jobs.values()].find((j) => j.status === "running")?.id ||
          null,
        latest: jobs.latest
          ? { id: jobs.latest.id, completed_at: jobs.latest.completed_at, keys: jobs.latest.query?.keys || 7 }
          : null,
        latest_by_key: {
          7: jobs.latestFor?.(7) ? { id: jobs.latestFor(7).id, completed_at: jobs.latestFor(7).completed_at } : null,
          4: jobs.latestFor?.(4) ? { id: jobs.latestFor(4).id, completed_at: jobs.latestFor(4).completed_at } : null,
        },
        cache: {
          memory_mb: cache.memoryBytes / 1048576,
          redis: redis?.status || "disabled",
        },
        snapshot: sources.snapshot.open() ? {date:sources.snapshot.date, scope:'Mania top 10,000 sample; legacy BP preview'} : null,
        global_index: await globalIndex.status(),
        cluster: globalIndex.clusterStatus?.() || { enabled: false, healthy: true, degraded: false },
      }, req);
    if (req.method === "GET" && url.pathname === "/api/results/latest") {
      const kParam = url.searchParams.get("keys");
      const target =
        kParam === "4" || kParam === "7"
          ? jobs.latestFor?.(Number(kParam)) ?? null
          : jobs.latest;
      return json(res, 200, target, req);
    }
    if (
      req.method === "GET" &&
      /^\/api\/jobs\/[a-f0-9-]+$/.test(url.pathname)
    ) {
      const job = jobs.status(url.pathname.split("/").at(-1));
      return json(res, job ? 200 : 404, job || { error: "Search not found." }, req);
    }
    if (req.method === "GET" && url.pathname === "/api/downloads")
      return json(res, 200, downloads.status());
    if (req.method === "POST") {
      if (req.headers["x-app-token"] !== token)
        return json(res, 403, { error: "Reload the page and try again." });
      const input = await body(req);
      if (url.pathname === "/api/search")
        return json(res, 202, jobs.start(input));
      if (url.pathname === "/api/player/analyze") {
        const profile = await sources.withForeground(() =>
          sources.analyzePlayer(
            {
              user: input.user || "",
              keys: Number(input.keys) === 4 ? 4 : 7,
              autoKeys: input.auto_keys === true,
              refresh: input.refresh === true,
              bearerToken: input.bearer_token || "",
              localReplays: Array.isArray(input.local_replays)
                ? input.local_replays
                : [],
            },
            AbortSignal.timeout(90000),
          ),
        );
        return json(res, 200, profile, req);
      }
      if (url.pathname === "/api/cancel")
        return json(res, 200, jobs.cancel(input.id));
      if (url.pathname === "/api/downloads")
        return json(res, 202, downloads.start(input.ids, jobs.latest));
      if (url.pathname === "/api/downloads/cancel")
        return json(res, 200, downloads.cancel());
      if (url.pathname === "/api/shutdown") {
        if (publicOrigin) return json(res, 403, {error:'Server shutdown is disabled in hosted mode.'});
        for (const job of jobs.jobs.values()) job.controller.abort();
        downloads.cancel();
        json(res, 200, { ok: true });
        setTimeout(() => {
          server.close();
          process.exit(0);
        }, 200);
        return;
      }
      return json(res, 404, { error: "Endpoint not found." });
    }
    return json(res, 405, { error: "Method not allowed." });
  } catch (error) {
    json(res, 400, { error: error.message });
  }
});
function listen() {
  server.listen(port, "127.0.0.1");
}
server.on("error", (error) => {
  if (error.code === "EADDRINUSE" && port < 7377) {
    port++;
    listen();
  } else {
    console.error(error);
    process.exit(1);
  }
});
server.on("listening", async () => {
  const url = `http://127.0.0.1:${port}`;
  await fsp.writeFile(
    path.join(root, "data", "server.json"),
    JSON.stringify({ pid: process.pid, port, root }),
  );
  console.log(`mania 7k pp helper: ${url}`);
  if (process.argv.includes("--open"))
    spawn("rundll32.exe", ["url.dll,FileProtocolHandler", url], {
      detached: true,
      stdio: "ignore",
      windowsHide: true,
    }).unref();
  if (nodeRole === "gateway" && postgresUrl) {
    setTimeout(async () => {
      try {
        const { STAGE_PRESETS_BY_KEY } = await import("./public/core.js");
        const { SearchJobs } = await import("./lib/jobs.mjs");
        const warmCache = {
          get: (k, ...a) => (k.startsWith("last-result-") ? null : cache.get(k, ...a)),
          getAsync: (k, ...a) =>
            k.startsWith("last-result-") ? Promise.resolve(null) : cache.getAsync(k, ...a),
          set: (k, v, ...a) => (k.startsWith("last-result-") ? v : cache.set(k, v, ...a)),
          has: (k, ...a) => (k.startsWith("last-result-") ? false : cache.has(k, ...a)),
        };
        const warmJobs = new SearchJobs(sources, warmCache, { background: true });
        for (const k of [7, 4]) {
          const keySuffix = k === 4 ? ":4k" : "";
          for (const p of STAGE_PRESETS_BY_KEY[k] || []) {
            const rk = `search-result-top50-hybrid-v8${keySuffix}:${p.mode}:${p.min}:${p.max}`;
            if (cache.has(rk, 7200000)) continue;
            while (sources.foregroundActive > 0) {
              await new Promise((r) => setTimeout(r, 600));
            }
            if (!globalIndex.isHealthy?.()) break;
            const started = warmJobs.start({ keys: k, mode: p.mode, min: p.min, max: p.max });
            const running = warmJobs.jobs.get(started.id);
            if (running?.task) await running.task.catch(() => {});
            await new Promise((r) => setTimeout(r, 1200));
          }
        }
      } catch {}
    }, 3000).unref?.();
  }
});
process.on("SIGINT", () => {
  globalIndex.stop();
  visitors.stop();
  server.close();
  cache.close();
  process.exit(0);
});
listen();
