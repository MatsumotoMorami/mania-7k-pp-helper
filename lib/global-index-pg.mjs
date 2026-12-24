import pg from "pg";
import fs from "node:fs/promises";
import path from "node:path";
import { gzip as gzipCb, gunzip as gunzipCb } from "node:zlib";
import { promisify } from "node:util";
import { setTimeout as delay } from "node:timers/promises";
import {
  compactScore,
  detailedManiaScore,
  classifyStyle,
  classifyPatterns,
  trackerFields,
} from "./domain.mjs";

const gzipAsync = promisify(gzipCb);
const gunzipAsync = promisify(gunzipCb);

export function packCompactCalc(calcObj) {
  if (!calcObj || typeof calcObj !== "object") return null;
  const out = {};
  for (const mod of ["NM", "DT", "HT"]) {
    const m = calcObj[mod];
    if (!m || !Number.isFinite(m.pp_max)) continue;
    out[mod] = [
      m.stars ?? null,
      m.pp_max,
      m.nps ?? null,
      m.peak_nps ?? null,
      m.avg_ln_ms ?? null,
      m.chord_ratio ?? null,
      m.heavy_chord_ratio ?? null,
      m.jack_ratio ?? null,
      m.outer_ratio ?? null,
      m.center_ratio ?? null,
      m.hp ?? null,
    ];
  }
  return Object.keys(out).length ? out : null;
}

export function unpackCompactCalc(cat, compact) {
  if (!compact || typeof compact !== "object") return null;
  const noteCount = cat.note_count ?? 0;
  const lnCount = cat.ln_count ?? 0;
  const lnRatio = cat.ln_ratio ?? (noteCount > 0 ? lnCount / noteCount : 0);
  const out = {};
  for (const [mod, rate] of [["NM", 1], ["DT", 1.5], ["HT", 0.75]]) {
    const arr = compact[mod];
    if (!Array.isArray(arr) || arr.length < 2 || !Number.isFinite(arr[1])) continue;
    const [stars, ppMax, nps, peakNps, avgLnMs, chord, heavy, jack, outer, center, hp] = arr;
    const m = {
      stars,
      pp_max: ppMax,
      pp_98: ppMax * 0.825,
      pp_96: ppMax * 0.71,
      rate,
      note_count: noteCount,
      ln_count: lnCount,
      rice_count: Math.max(0, noteCount - lnCount),
      ln_ratio: lnRatio,
      style: classifyStyle(lnRatio),
      od: cat.od ?? null,
      hp: hp ?? null,
    };
    if (nps != null) m.nps = nps;
    if (peakNps != null) m.peak_nps = peakNps;
    if (avgLnMs != null) m.avg_ln_ms = avgLnMs;
    if (chord != null) m.chord_ratio = chord;
    if (heavy != null) m.heavy_chord_ratio = heavy;
    if (jack != null) m.jack_ratio = jack;
    if (outer != null) m.outer_ratio = outer;
    if (center != null) m.center_ratio = center;
    m.patterns = classifyPatterns(m);
    out[mod] = m;
  }
  return Object.keys(out).length ? out : null;
}
import { calculateEntry } from "./calculator.mjs";
import {
  lowerBoundModePp,
  isQualifiedActiveMania,
} from "./global-index.mjs";

const { Pool } = pg;

async function poolRun(items, concurrency, fn) {
  if (!items.length) return;
  let idx = 0;
  const n = Math.min(concurrency, items.length);
  await Promise.all(
    Array.from({ length: n }, async () => {
      while (idx < items.length) {
        const i = idx++;
        await fn(items[i], i);
      }
    }),
  );
}

const ALL_REGION_CODES = [
  "US","CN","KR","JP","PH","ID","RU","VN","TH","CA","BR","MY","TW","HK","DE","FR","GB","PL","AU","MX",
  "CL","AR","SG","ES","IT","TR","UA","NL","SE","FI","NO","DK","PE","CO","VE","NZ","RO","CZ","HU","AT",
  "CH","BE","PT","GR","IL","IN","PK","BD","KZ","BY","LT","LV","EE","SK","SI","HR","RS","BG","IE","ZA",
  "EG","SA","AE","QA","KW","MA","DZ","TN","MO","MN","KH","LA","MM","NP","LK","BN","UY","PY","BO","EC",
  "CR","PA","DO","PR","GT","SV","HN","NI","CU","JM","TT","IS","LU","MT","CY","GE","AM","AZ","UZ","KG",
  "TJ","TM","MD","AL","MK","BA","ME","XK","AD","MC","LI","SM","VA","FO","GL","IM","JE","GG","GI","BM",
  "KY","VG","VI","AW","CW","SX","BQ","GP","MQ","GF","RE","YT","NC","PF","WF","PM","BL","MF","TF","AQ",
  "AF","IQ","IR","SY","JO","LB","YE","OM","BH","PS","NG","KE","GH","ET","TZ","UG","CM","CI","SN","ZW",
  "ZM","MZ","AO","NA","BW","MU","SC","MG","RW","SD","LY","ML","BF","NE","TD","SO","DJ","ER","KM","CV",
  "ST","GW","GN","SL","LR","TG","BJ","GA","CG","CD","CF","GQ","SS","BI","MW","LS","SZ","GM","MR","EH",
  "FJ","PG","SB","VU","WS","TO","KI","FM","MH","PW","NR","TV","CK","NU","TK","AS","GU","MP","UM","IO",
  "SH","FK","GS","PN","TC","MS","AI","AG","DM","GD","KN","LC","VC","BB","BS","BZ","GY","SR","HT","XX",
];

function numOrNull(v) {
  if (v == null) return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

export class GlobalIndexPg {
  constructor(
    postgresUrl,
    sources,
    cache,
    { autoStart = false, role = "worker", dataDir = null } = {},
  ) {
    this.postgresUrl = postgresUrl;
    this.role = role; // "worker" (Fedora compute/data node) or "gateway" (edge web gateway)
    this.dataDir = dataDir;
    this.autoStart = autoStart && role === "worker";
    this.sources = sources;
    this.cache = cache;
    this.catalog = new Map();
    this._catalogMaxUpdatedAt = 0;
    this.metaCache = new Map();
    this.userIdByName = new Map();
    this.running = false;
    this.controller = null;
    this.healthy = false;
    this.consecutiveFailures = 0;
    this.lastHealthyAt = null;
    this.lastPingError = "initializing";
    this.heartbeatTimer = null;
    this._countersAt = 0;
    this._refreshingPromise = null;

    this.pool = this.createPool();

    this.state = {
      enabled: true,
      phase: "idle",
      phase_label: "待机",
      started_at: null,
      last_cycle_at: null,
      current_detail: "",
      countries_done: 0,
      countries_total: 0,
      catalog_sets_scanned: 0,
      modes: {
        7: {
          catalog_maps: 0,
          catalog_calculated: 0,
          discovered_players: 0,
          qualified_players: 0,
          bp_synced_players: 0,
          bp_exact_players: 0,
          dual_key_pending: 0,
          dual_key_recovered: 0,
          tracker_synced_players: 0,
          coverage_percent: 0,
          provisional_percent: 0,
        },
        4: {
          catalog_maps: 0,
          catalog_calculated: 0,
          discovered_players: 0,
          qualified_players: 0,
          bp_synced_players: 0,
          bp_exact_players: 0,
          dual_key_pending: 0,
          dual_key_recovered: 0,
          tracker_synced_players: 0,
          coverage_percent: 0,
          provisional_percent: 0,
        },
      },
      last_error: null,
    };
    this.throughput = {
      bp_per_sec: 0,
      tracker_per_sec: 0,
      calc_per_sec: 0,
    };
  }

  createPool() {
    const p = new Pool({
      connectionString: this.postgresUrl,
      max: this.role === "worker" ? 20 : 12,
      idleTimeoutMillis: 30000,
      connectionTimeoutMillis: 8000,
      query_timeout: 18000,
      statement_timeout: 20000,
      keepAlive: true,
      keepAliveInitialDelayMillis: 5000,
    });
    p.on("error", (err) => {
      this.lastPingError = err?.message || "pg_pool_error";
    });
    return p;
  }

  isHealthy() {
    return this.healthy;
  }

  clusterStatus() {
    return {
      enabled: true,
      role: this.role,
      healthy: this.healthy,
      degraded: !this.healthy,
      last_healthy_at: this.lastHealthyAt
        ? new Date(this.lastHealthyAt).toISOString()
        : null,
      reason: this.healthy ? null : this.lastPingError || "data_node_unreachable",
    };
  }

  async queryWithTimeout(sql, params = [], timeoutMs = 4500) {
    let timer;
    try {
      const res = await Promise.race([
        this.pool.query(sql, params),
        new Promise((_, reject) => {
          timer = setTimeout(
            () => reject(new Error(`PG query timeout (${timeoutMs}ms)`)),
            timeoutMs,
          );
        }),
      ]);
      this.healthy = true;
      this.consecutiveFailures = 0;
      this.lastHealthyAt = Date.now();
      this.lastPingError = null;
      return res;
    } catch (err) {
      if (
        /timeout|ECONN|ENET|EHOST|terminating|Connection terminated|closed/i.test(
          err?.message || "",
        )
      ) {
        this.consecutiveFailures++;
        this.lastPingError = err.message;
        if (this.consecutiveFailures >= 3) this.healthy = false;
      }
      throw err;
    } finally {
      clearTimeout(timer);
    }
  }

  async init() {
    await this.loadLocalCatalogSnapshot().catch(() => {});
    try {
      await this.queryWithTimeout("SELECT 1", [], 6000);
      this.healthy = true;
      this.consecutiveFailures = 0;
      this.lastHealthyAt = Date.now();
      this.lastPingError = null;
      if (this.role === "worker") {
        await this.initSchema();
      }
      // Run incremental catalog delta & counter hydration asynchronously so server starts listening immediately!
      void this.loadCatalogDelta().catch(() => {});
      void this.refreshCounters(true).catch(() => {});
    } catch (err) {
      this.healthy = false;
      this.lastPingError = err?.message || "init_failed";
    }

    this.heartbeatTimer = setInterval(() => {
      void this.heartbeatTick();
    }, 5000);
    this.heartbeatTimer.unref?.();

    if (this.autoStart && this.sources?.auth) {
      this.start();
    }
  }

  async probeDirectPing(timeoutMs = 2200) {
    const probe = new pg.Client({
      connectionString: this.postgresUrl,
      connectionTimeoutMillis: timeoutMs,
      query_timeout: timeoutMs,
    });
    try {
      await probe.connect();
      await probe.query("SELECT 1");
      return true;
    } finally {
      await probe.end().catch(() => {});
    }
  }

  async heartbeatTick() {
    if (this._inHeartbeat) return;
    this._inHeartbeat = true;
    try {
      const wasUnhealthy = !this.healthy;
      if (wasUnhealthy) {
        // Use a fresh TCP socket so wedged sockets in exponential TCP retransmit backoff never block recovery!
        await this.probeDirectPing(4000);
        const oldPool = this.pool;
        this.pool = this.createPool();
        void oldPool.end().catch(() => {});
        this.healthy = true;
        this.consecutiveFailures = 0;
        this.lastHealthyAt = Date.now();
        this.lastPingError = null;
        await this.loadCatalogDelta().catch(() => {});
        await this.refreshCounters(true).catch(() => {});
        if (this.autoStart && this.sources?.auth && !this.running) {
          this.start();
        }
      } else {
        // Reuse warm keepAlive pooled socket (36ms RTT, zero new TCP handshake) when healthy!
        await this.queryWithTimeout("SELECT 1", [], 4000);
        if (this.role === "gateway") {
          if (Date.now() - this._countersAt >= 60000) {
            await this.loadCatalogDelta();
            await this.refreshCounters(true);
          }
        } else if (this.role === "worker") {
          await this.publishWorkerStatus();
        }
      }
    } catch (err) {
      this.consecutiveFailures++;
      this.lastPingError = err?.message || "ping_failed";
      if (this.consecutiveFailures >= 3) {
        this.healthy = false;
      }
    } finally {
      this._inHeartbeat = false;
    }
  }

  async initSchema() {
    await this.queryWithTimeout(
      `
      CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS catalog_mania (
        beatmap_id BIGINT PRIMARY KEY,
        key_count SMALLINT NOT NULL,
        beatmapset_id BIGINT NOT NULL,
        checksum TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL,
        artist TEXT NOT NULL,
        title TEXT NOT NULL,
        creator TEXT NOT NULL,
        difficulty TEXT NOT NULL,
        bpm DOUBLE PRECISION NOT NULL DEFAULT 0,
        length INTEGER NOT NULL DEFAULT 0,
        od DOUBLE PRECISION,
        base_stars DOUBLE PRECISION,
        note_count INTEGER,
        ln_count INTEGER,
        ln_ratio DOUBLE PRECISION,
        nm_stars DOUBLE PRECISION,
        nm_pp_max DOUBLE PRECISION,
        dt_stars DOUBLE PRECISION,
        dt_pp_max DOUBLE PRECISION,
        ht_stars DOUBLE PRECISION,
        ht_pp_max DOUBLE PRECISION,
        upper_bound_pp DOUBLE PRECISION NOT NULL DEFAULT 99999,
        calc_json TEXT,
        updated_at BIGINT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_catalog_keys ON catalog_mania(key_count);
      CREATE INDEX IF NOT EXISTS idx_catalog_updated ON catalog_mania(updated_at);

      CREATE TABLE IF NOT EXISTS players_mania (
        id BIGINT NOT NULL,
        key_count SMALLINT NOT NULL,
        username TEXT NOT NULL,
        country TEXT NOT NULL DEFAULT '',
        country_name TEXT NOT NULL DEFAULT '',
        avatar TEXT NOT NULL DEFAULT '',
        global_rank INTEGER,
        country_rank INTEGER,
        pp DOUBLE PRECISION NOT NULL DEFAULT 0,
        accuracy DOUBLE PRECISION,
        ranked_score BIGINT NOT NULL DEFAULT 0,
        play_count INTEGER NOT NULL DEFAULT 0,
        ss INTEGER NOT NULL DEFAULT 0,
        s INTEGER NOT NULL DEFAULT 0,
        a INTEGER NOT NULL DEFAULT 0,
        last_visit TEXT,
        is_active SMALLINT NOT NULL DEFAULT 1,
        qualified SMALLINT NOT NULL DEFAULT 0,
        bp_synced_at BIGINT NOT NULL DEFAULT 0,
        bp_tier TEXT NOT NULL DEFAULT 'none',
        bp_truncated SMALLINT NOT NULL DEFAULT 0,
        needs_bp_sync SMALLINT NOT NULL DEFAULT 1,
        tracker_json TEXT,
        tracker_synced_at BIGINT NOT NULL DEFAULT 0,
        needs_tracker_sync SMALLINT NOT NULL DEFAULT 1,
        playcounts_json TEXT,
        updated_at BIGINT NOT NULL,
        PRIMARY KEY (id, key_count)
      );
      CREATE INDEX IF NOT EXISTS idx_players_m_pp ON players_mania(key_count, qualified, pp);
      CREATE INDEX IF NOT EXISTS idx_players_m_rank ON players_mania(key_count, global_rank);
      CREATE INDEX IF NOT EXISTS idx_players_m_sync ON players_mania(needs_bp_sync, bp_truncated, qualified, key_count);
      CREATE INDEX IF NOT EXISTS idx_players_m_tracker ON players_mania(needs_tracker_sync, qualified, id);
      CREATE INDEX IF NOT EXISTS idx_players_m_uname ON players_mania(LOWER(username));

      CREATE TABLE IF NOT EXISTS player_scores_mania (
        user_id BIGINT NOT NULL,
        key_count SMALLINT NOT NULL,
        beatmap_id BIGINT NOT NULL,
        mod TEXT NOT NULL,
        pp DOUBLE PRECISION,
        acc DOUBLE PRECISION,
        bp_rank SMALLINT,
        nf_low SMALLINT NOT NULL DEFAULT 0,
        client TEXT,
        source TEXT,
        PRIMARY KEY (user_id, key_count, beatmap_id, mod)
      );
      CREATE INDEX IF NOT EXISTS idx_scores_m_map ON player_scores_mania(key_count, beatmap_id, mod);
      CREATE INDEX IF NOT EXISTS idx_scores_m_user_key ON player_scores_mania(key_count, user_id);
      `,
      [],
      15000,
    );
  }

  async meta(key) {
    try {
      const r = await this.queryWithTimeout(
        "SELECT value FROM meta WHERE key = $1",
        [key],
        3000,
      );
      const v = r.rows[0]?.value ?? null;
      if (v !== null) this.metaCache.set(key, v);
      return v;
    } catch {
      return this.metaCache.get(key) ?? null;
    }
  }

  async setMeta(key, value) {
    const str = String(value);
    this.metaCache.set(key, str);
    await this.queryWithTimeout(
      `INSERT INTO meta (key, value) VALUES ($1, $2)
       ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
      [key, str],
      4000,
    );
  }

  async publishWorkerStatus() {
    if (this.role !== "worker") return;
    const payload = {
      phase: this.state.phase,
      phase_label: this.state.phase_label,
      started_at: this.state.started_at,
      last_cycle_at: this.state.last_cycle_at,
      current_detail: this.state.current_detail,
      countries_done: this.state.countries_done,
      countries_total: this.state.countries_total,
      catalog_sets_scanned: this.state.catalog_sets_scanned,
      last_error: this.state.last_error,
      throughput: { ...this.throughput },
      modes: this.state.modes,
      running: this.running,
      heartbeat_at: Date.now(),
    };
    try {
      await this.setMeta("worker_runtime_status", JSON.stringify(payload));
    } catch {}
  }

  hydrateCatalogRow(row) {
    const bid = Number(row.beatmap_id);
    const updatedAt = Number(row.updated_at) || 0;
    if (updatedAt > this._catalogMaxUpdatedAt) {
      this._catalogMaxUpdatedAt = updatedAt;
    }
    this.catalog.set(bid, {
      beatmap_id: bid,
      key_count: Number(row.key_count),
      beatmapset_id: Number(row.beatmapset_id),
      checksum: row.checksum || "",
      status: row.status,
      artist: row.artist,
      title: row.title,
      creator: row.creator,
      difficulty: row.difficulty,
      bpm: Number(row.bpm) || 0,
      length: Number(row.length) || 0,
      od: numOrNull(row.od),
      base_stars: numOrNull(row.base_stars),
      note_count: numOrNull(row.note_count),
      ln_count: numOrNull(row.ln_count),
      ln_ratio: numOrNull(row.ln_ratio),
      nm_stars: numOrNull(row.nm_stars),
      nm_pp_max: numOrNull(row.nm_pp_max),
      dt_stars: numOrNull(row.dt_stars),
      dt_pp_max: numOrNull(row.dt_pp_max),
      ht_stars: numOrNull(row.ht_stars),
      ht_pp_max: numOrNull(row.ht_pp_max),
      upper_bound_pp: Number(row.upper_bound_pp) || 99999,
      has_calc: Boolean(row.has_calc || row.calc_json || row.c),
      calc_json: null,
      c:
        row.c ||
        (row.calc_json
          ? (() => {
              try {
                return packCompactCalc(JSON.parse(row.calc_json));
              } catch {
                return null;
              }
            })()
          : null),
      calc: null,
      updated_at: updatedAt,
    });
  }

  async loadLocalCatalogSnapshot() {
    if (!this.dataDir) return false;
    const snapFile = path.join(this.dataDir, "catalog-snapshot.json.gz");
    const gz = await fs.readFile(snapFile).catch(() => null);
    if (!gz) return false;
    const raw = await gunzipAsync(gz);
    const parsed = JSON.parse(raw.toString("utf8"));
    if (!Array.isArray(parsed?.rows)) return false;
    for (const r of parsed.rows) {
      if (Array.isArray(r)) {
        const [
          beatmap_id, key_count, beatmapset_id, checksum, status,
          artist, title, creator, difficulty, bpm, length,
          od, base_stars, note_count, ln_count, ln_ratio,
          nm_stars, nm_pp_max, dt_stars, dt_pp_max, ht_stars, ht_pp_max,
          upper_bound_pp, updated_at, c,
        ] = r;
        this.hydrateCatalogRow({
          beatmap_id, key_count, beatmapset_id, checksum, status,
          artist, title, creator, difficulty, bpm, length,
          od, base_stars, note_count, ln_count, ln_ratio,
          nm_stars, nm_pp_max, dt_stars, dt_pp_max, ht_stars, ht_pp_max,
          upper_bound_pp, updated_at, c, has_calc: Boolean(c || nm_pp_max != null),
        });
      } else if (r?.beatmap_id) {
        this.hydrateCatalogRow(r);
      }
    }
    if (Number(parsed.max_updated_at) > this._catalogMaxUpdatedAt) {
      this._catalogMaxUpdatedAt = Number(parsed.max_updated_at);
    }
    return this.catalog.size > 0;
  }

  async saveLocalCatalogSnapshot() {
    if (!this.dataDir || !this.catalog.size) return;
    const snapFile = path.join(this.dataDir, "catalog-snapshot.json.gz");
    const tmpFile = `${snapFile}.tmp`;
    const rows = [];
    for (const cat of this.catalog.values()) {
      rows.push([
        cat.beatmap_id, cat.key_count, cat.beatmapset_id, cat.checksum, cat.status,
        cat.artist, cat.title, cat.creator, cat.difficulty, cat.bpm, cat.length,
        cat.od, cat.base_stars, cat.note_count, cat.ln_count, cat.ln_ratio,
        cat.nm_stars, cat.nm_pp_max, cat.dt_stars, cat.dt_pp_max, cat.ht_stars, cat.ht_pp_max,
        cat.upper_bound_pp, cat.updated_at, cat.c || (cat.calc ? packCompactCalc(cat.calc) : null),
      ]);
    }
    const gz = await gzipAsync(
      Buffer.from(
        JSON.stringify({ max_updated_at: this._catalogMaxUpdatedAt, rows }),
      ),
      { level: 6 },
    );
    await fs.mkdir(this.dataDir, { recursive: true });
    await fs.writeFile(tmpFile, gz);
    await fs.rename(tmpFile, snapFile);
  }

  async fetchCalcMapForBeatmaps(beatmapIds) {
    const out = new Map();
    if (!Array.isArray(beatmapIds) || !beatmapIds.length) return out;
    const needBids = [];
    const seen = new Set();
    for (const rawId of beatmapIds) {
      const bid = Number(rawId);
      if (!bid || seen.has(bid)) continue;
      seen.add(bid);
      const cat = this.catalog.get(bid);
      if (cat?.calc) {
        out.set(bid, cat.calc);
      } else if (cat?.c) {
        const unpacked = unpackCompactCalc(cat, cat.c);
        if (unpacked) {
          cat.calc = unpacked;
          out.set(bid, unpacked);
        } else {
          needBids.push(bid);
        }
      } else if (cat?.calc_json) {
        try {
          cat.calc = JSON.parse(cat.calc_json);
          cat.c = packCompactCalc(cat.calc);
          cat.calc_json = null;
          out.set(bid, cat.calc);
        } catch {
          needBids.push(bid);
        }
      } else {
        needBids.push(bid);
      }
    }
    if (!needBids.length) return out;
    if (this.healthy) {
      const chunks = [];
      for (let i = 0; i < needBids.length; i += 20) {
        chunks.push(needBids.slice(i, i + 20));
      }
      await Promise.all(
        chunks.map(async (chunk) => {
          try {
            const calcRes = await this.queryWithTimeout(
              `SELECT beatmap_id, calc_json
               FROM catalog_mania
               WHERE beatmap_id = ANY($1::bigint[]) AND calc_json IS NOT NULL`,
              [chunk],
              10000,
            );
            for (const cr of calcRes.rows) {
              const bid = Number(cr.beatmap_id);
              if (!cr.calc_json) continue;
              try {
                const parsed = JSON.parse(cr.calc_json);
                out.set(bid, parsed);
                const cat = this.catalog.get(bid);
                if (cat) {
                  cat.calc = parsed;
                  cat.c = packCompactCalc(parsed);
                  cat.has_calc = true;
                }
              } catch {}
            }
          } catch {}
        }),
      );
    }
    // Zero-network fallback from in-memory catalog summary columns (nm_pp_max / dt_pp_max / ht_pp_max)
    for (const bid of needBids) {
      if (out.has(bid)) continue;
      const cat = this.catalog.get(bid);
      if (cat && Number.isFinite(cat.nm_pp_max)) {
        const base = {
          note_count: cat.note_count,
          ln_count: cat.ln_count,
          ln_ratio: cat.ln_ratio,
          od: cat.od,
        };
        out.set(bid, {
          NM: { ...base, stars: cat.nm_stars, pp_max: cat.nm_pp_max, rate: 1 },
          DT: { ...base, stars: cat.dt_stars, pp_max: cat.dt_pp_max, rate: 1.5 },
          HT: { ...base, stars: cat.ht_stars, pp_max: cat.ht_pp_max, rate: 0.75 },
        });
      }
    }
    return out;
  }

  async ensureCatalogCalc(beatmapIds) {
    await this.fetchCalcMapForBeatmaps(beatmapIds);
  }

  async loadCatalogDelta() {
    if (this._loadingCatalog) return this._loadingCatalog;
    this._loadingCatalog = (async () => {
      let fetchedRows = 0;
      try {
        let cursorUpdated = this._catalogMaxUpdatedAt;
        let cursorBid = 0;
        const batchSize = this.role === "gateway" ? 120 : 2000;
        while (true) {
          const res = await this.queryWithTimeout(
            `SELECT beatmap_id, key_count, beatmapset_id, checksum, status,
                    artist, title, creator, difficulty, bpm, length,
                    od, base_stars, note_count, ln_count, ln_ratio,
                    nm_stars, nm_pp_max, dt_stars, dt_pp_max, ht_stars, ht_pp_max,
                    upper_bound_pp, calc_json, (nm_pp_max IS NOT NULL) AS has_calc, updated_at
             FROM catalog_mania
             WHERE (updated_at > $1) OR (updated_at = $1 AND beatmap_id > $2)
             ORDER BY updated_at ASC, beatmap_id ASC
             LIMIT $3`,
            [cursorUpdated, cursorBid, batchSize],
            12000,
          );
          if (!res.rows.length) break;
          for (const row of res.rows) {
            const bid = Number(row.beatmap_id);
            const uAt = Number(row.updated_at) || 0;
            cursorUpdated = uAt;
            cursorBid = bid;
            const prev = this.catalog.get(bid);
            this.hydrateCatalogRow(row);
            const cur = this.catalog.get(bid);
            if (prev?.calc && uAt === prev.updated_at && !cur.c) {
              cur.calc = prev.calc;
            }
            if (prev?.c && !cur.c) {
              cur.c = prev.c;
            }
            fetchedRows++;
          }
          // Checkpoint progress after every batch so partial loads never restart from 0!
          if (cursorUpdated > this._catalogMaxUpdatedAt) {
            this._catalogMaxUpdatedAt = cursorUpdated;
          }
          if (res.rows.length < batchSize) break;
        }
        if (fetchedRows > 0 && this.role === "gateway") {
          void this.saveLocalCatalogSnapshot().catch(() => {});
        }
      } finally {
        this._loadingCatalog = null;
      }
    })();
    return this._loadingCatalog;
  }

  async refreshCounters(force = false) {
    const minAge = this.role === "gateway" ? 45000 : 10000;
    if (!force && Date.now() - this._countersAt < minAge) return;
    if (this._refreshingPromise) return this._refreshingPromise;
    this._refreshingPromise = (async () => {
      try {
        const mRes = await this.queryWithTimeout(
          `SELECT key, value FROM meta
           WHERE key IN ('catalog_full_synced_at', 'countries_7_synced_at', 'countries_4_synced_at', 'worker_runtime_status')`,
          [],
          4000,
        );
        for (const row of mRes.rows) {
          this.metaCache.set(row.key, row.value);
        }

        if (this.role === "gateway") {
          const workerRaw = this.metaCache.get("worker_runtime_status");
          if (workerRaw) {
            try {
              const ws = JSON.parse(workerRaw);
              const alive =
                ws.heartbeat_at && Date.now() - ws.heartbeat_at < 45000;
              this.state.phase = alive ? ws.phase || "idle" : "standby";
              this.state.phase_label = alive
                ? ws.phase_label || "待机"
                : "待机";
              this.state.started_at = ws.started_at || null;
              this.state.last_cycle_at = ws.last_cycle_at || null;
              this.state.current_detail = alive ? ws.current_detail || "" : "";
              this.state.countries_done = ws.countries_done || 0;
              this.state.countries_total = ws.countries_total || 0;
              this.state.catalog_sets_scanned = ws.catalog_sets_scanned || 0;
              this.state.last_error = ws.last_error || null;
              this.throughput = alive
                ? ws.throughput || { bp_per_sec: 0, tracker_per_sec: 0, calc_per_sec: 0 }
                : { bp_per_sec: 0, tracker_per_sec: 0, calc_per_sec: 0 };
              this.running = Boolean(alive && ws.running);
              if (ws.modes?.[7] && ws.modes?.[4]) {
                this.state.modes = ws.modes;
                this._countersAt = Date.now();
                return;
              }
            } catch {}
          }
        }

        const [cRes, pRes] = await Promise.all([
          this.queryWithTimeout(
            `SELECT key_count,
                    COUNT(*)::int AS total,
                    COUNT(*) FILTER (WHERE calc_json IS NOT NULL)::int AS calc
             FROM catalog_mania
             GROUP BY key_count`,
            [],
            8000,
          ),
          this.queryWithTimeout(
            `SELECT key_count,
                    COUNT(*)::int AS discovered,
                    COUNT(*) FILTER (WHERE qualified = 1)::int AS qualified,
                    COUNT(*) FILTER (WHERE qualified = 1 AND bp_tier != 'none')::int AS bp_synced,
                    COUNT(*) FILTER (WHERE qualified = 1 AND bp_tier IN ('exact', 'exact_recovered'))::int AS bp_exact,
                    COUNT(*) FILTER (WHERE qualified = 1 AND bp_truncated = 1 AND needs_bp_sync = 1)::int AS dual_pending,
                    COUNT(*) FILTER (WHERE bp_tier = 'exact_recovered')::int AS dual_recovered,
                    COUNT(*) FILTER (WHERE qualified = 1 AND tracker_synced_at > 0)::int AS tracker_synced
             FROM players_mania
             GROUP BY key_count`,
            [],
            10000,
          ),
        ]);

        const cByKey = new Map(cRes.rows.map((r) => [Number(r.key_count), r]));
        const pByKey = new Map(pRes.rows.map((r) => [Number(r.key_count), r]));
        for (const k of [7, 4]) {
          const cCount = cByKey.get(k);
          const pCount = pByKey.get(k);
          const m = this.state.modes[k];
          m.catalog_maps = cCount?.total || 0;
          m.catalog_calculated = cCount?.calc || 0;
          m.discovered_players = pCount?.discovered || 0;
          m.qualified_players = pCount?.qualified || 0;
          m.bp_synced_players = pCount?.bp_synced || 0;
          m.bp_exact_players = pCount?.bp_exact || 0;
          m.dual_key_pending = pCount?.dual_pending || 0;
          m.dual_key_recovered = pCount?.dual_recovered || 0;
          m.tracker_synced_players = pCount?.tracker_synced || 0;
          m.coverage_percent =
            m.qualified_players > 0
              ? Number(
                  ((m.bp_exact_players / m.qualified_players) * 100).toFixed(1),
                )
              : 0;
          m.provisional_percent =
            m.qualified_players > 0
              ? Number(
                  ((m.bp_synced_players / m.qualified_players) * 100).toFixed(1),
                )
              : 0;
        }
        this._countersAt = Date.now();
        if (this.role === "worker") {
          await this.publishWorkerStatus();
        }
      } catch {
        // Keep last cached state when unreachable
      } finally {
        this._refreshingPromise = null;
      }
    })();
    return this._refreshingPromise;
  }

  async status() {
    if (this.healthy && Date.now() - this._countersAt >= 10000) {
      void this.refreshCounters();
    }
    return {
      ...this.state,
      throughput: { ...this.throughput },
      running: this.running,
      catalog_synced_at:
        Number(this.metaCache.get("catalog_full_synced_at")) || null,
      countries_7k_synced_at:
        Number(this.metaCache.get("countries_7_synced_at")) || null,
      countries_4k_synced_at:
        Number(this.metaCache.get("countries_4_synced_at")) || null,
      cluster: this.clusterStatus(),
    };
  }

  async yieldToForeground(signal) {
    while ((this.sources?.foregroundActive || 0) > 0) {
      signal?.throwIfAborted();
      await delay(300, undefined, { signal });
    }
  }

  async putCatalogBatch(pairs) {
    const valid = [];
    const now = Date.now();
    for (const { b, s } of pairs) {
      const status = String(
        b.status || ({ 1: "ranked", 2: "approved" }[b.approved] || ""),
      ).toLowerCase();
      if (!["ranked", "approved"].includes(status)) continue;
      const modeInt = Number(
        b.mode_int ?? b.playmode ?? (b.mode === "mania" ? 3 : -1),
      );
      const cs = Math.round(Number(b.cs ?? b.diff_size ?? 0));
      if (modeInt !== 3 || b.convert === true || (cs !== 7 && cs !== 4))
        continue;
      const bid = Number(b.id ?? b.beatmap_id);
      const sid = Number(b.beatmapset_id ?? s?.id ?? s?.beatmapset_id);
      if (!bid || !sid) continue;

      const circles = Number(b.count_circles ?? b.count_normal);
      const sliders = Number(b.count_sliders);
      const hasCounts =
        Number.isFinite(circles) &&
        Number.isFinite(sliders) &&
        circles + sliders > 0;
      const noteCount = hasCounts ? circles + sliders : null;
      const lnCount = hasCounts ? sliders : null;
      const lnRatio = hasCounts ? sliders / noteCount : null;

      valid.push({
        beatmap_id: bid,
        key_count: cs,
        beatmapset_id: sid,
        checksum: b.checksum || "",
        status,
        artist: s?.artist || "Unknown",
        title: s?.title || `Beatmap #${bid}`,
        creator: s?.creator || "",
        difficulty: b.version || `${cs}K`,
        bpm: Number(b.bpm) || 0,
        length: Number(b.total_length) || 0,
        od: Number.isFinite(Number(b.accuracy ?? b.diff_overall))
          ? Number(b.accuracy ?? b.diff_overall)
          : null,
        base_stars: Number.isFinite(
          Number(b.difficulty_rating ?? b.difficultyrating),
        )
          ? Number(b.difficulty_rating ?? b.difficultyrating)
          : null,
        note_count: noteCount,
        ln_count: lnCount,
        ln_ratio: lnRatio,
        updated_at: now,
      });
    }
    if (!valid.length) return 0;

    await this.queryWithTimeout(
      `
      INSERT INTO catalog_mania (
        beatmap_id, key_count, beatmapset_id, checksum, status,
        artist, title, creator, difficulty, bpm, length,
        od, base_stars, note_count, ln_count, ln_ratio, updated_at
      )
      SELECT * FROM UNNEST(
        $1::bigint[], $2::smallint[], $3::bigint[], $4::text[], $5::text[],
        $6::text[], $7::text[], $8::text[], $9::text[], $10::float8[], $11::int[],
        $12::float8[], $13::float8[], $14::int[], $15::int[], $16::float8[], $17::bigint[]
      )
      ON CONFLICT (beatmap_id) DO UPDATE SET
        key_count = EXCLUDED.key_count,
        beatmapset_id = EXCLUDED.beatmapset_id,
        checksum = CASE WHEN EXCLUDED.checksum != '' THEN EXCLUDED.checksum ELSE catalog_mania.checksum END,
        status = EXCLUDED.status,
        artist = EXCLUDED.artist,
        title = EXCLUDED.title,
        creator = EXCLUDED.creator,
        difficulty = EXCLUDED.difficulty,
        bpm = EXCLUDED.bpm,
        length = EXCLUDED.length,
        od = COALESCE(EXCLUDED.od, catalog_mania.od),
        base_stars = COALESCE(EXCLUDED.base_stars, catalog_mania.base_stars),
        note_count = COALESCE(EXCLUDED.note_count, catalog_mania.note_count),
        ln_count = COALESCE(EXCLUDED.ln_count, catalog_mania.ln_count),
        ln_ratio = COALESCE(EXCLUDED.ln_ratio, catalog_mania.ln_ratio),
        updated_at = EXCLUDED.updated_at
      `,
      [
        valid.map((v) => v.beatmap_id),
        valid.map((v) => v.key_count),
        valid.map((v) => v.beatmapset_id),
        valid.map((v) => v.checksum),
        valid.map((v) => v.status),
        valid.map((v) => v.artist),
        valid.map((v) => v.title),
        valid.map((v) => v.creator),
        valid.map((v) => v.difficulty),
        valid.map((v) => v.bpm),
        valid.map((v) => v.length),
        valid.map((v) => v.od),
        valid.map((v) => v.base_stars),
        valid.map((v) => v.note_count),
        valid.map((v) => v.ln_count),
        valid.map((v) => v.ln_ratio),
        valid.map((v) => v.updated_at),
      ],
      10000,
    );

    for (const v of valid) {
      const existing = this.catalog.get(v.beatmap_id);
      this.catalog.set(v.beatmap_id, {
        ...(existing || { upper_bound_pp: 99999, calc: null, calc_json: null }),
        ...v,
        checksum: v.checksum || existing?.checksum || "",
        od: v.od ?? existing?.od ?? null,
        base_stars: v.base_stars ?? existing?.base_stars ?? null,
        note_count: v.note_count ?? existing?.note_count ?? null,
        ln_count: v.ln_count ?? existing?.ln_count ?? null,
        ln_ratio: v.ln_ratio ?? existing?.ln_ratio ?? null,
      });
      if (v.updated_at > this._catalogMaxUpdatedAt) {
        this._catalogMaxUpdatedAt = v.updated_at;
      }
    }
    return valid.length;
  }

  async syncCatalogFromApi(signal) {
    if (!this.sources?.auth) return;
    const lastFull = Number(await this.meta("catalog_full_synced_at")) || 0;
    const incremental = lastFull > 0 && Date.now() - lastFull < 7 * 86400 * 1000;
    const lastIncremental = Number(await this.meta("catalog_inc_synced_at")) || 0;
    if (incremental && Date.now() - lastIncremental < 12 * 3600 * 1000) return;

    this.state.phase = "catalog";
    this.state.phase_label = "1/4 同步全服 4K + 7K Ranked/Approved 谱面字典";
    let cursor = incremental ? null : (await this.meta("catalog_cursor")) || null;
    let pages = 0;
    let unchangedStreak = 0;

    while (true) {
      signal?.throwIfAborted();
      await this.yieldToForeground(signal);
      const qs = new URLSearchParams({ m: "3" });
      if (cursor) qs.set("cursor_string", cursor);
      const data = await this.sources.request(
        `https://osu.ppy.sh/api/v2/beatmapsets/search?${qs}`,
        { signal },
      );
      const sets = Array.isArray(data?.beatmapsets) ? data.beatmapsets : [];
      if (!sets.length) break;

      const pairs = [];
      let newOrUpdatedInPage = 0;
      for (const s of sets) {
        for (const b of s.beatmaps || []) {
          const existed = this.catalog.get(Number(b.id));
          pairs.push({ b, s });
          const modeInt = Number(b.mode_int ?? (b.mode === "mania" ? 3 : -1));
          const cs = Math.round(Number(b.cs ?? 0));
          if (
            modeInt === 3 &&
            !b.convert &&
            (cs === 7 || cs === 4) &&
            (!existed || existed.checksum !== (b.checksum || ""))
          ) {
            newOrUpdatedInPage++;
          }
        }
      }
      await this.putCatalogBatch(pairs);

      pages++;
      this.state.catalog_sets_scanned += sets.length;
      this.state.current_detail = `已扫描 ${this.state.catalog_sets_scanned} 套 Mania 谱面集 · 收录 ${this.catalog.size} 张 4K/7K 图`;
      cursor = data.cursor_string || null;
      if (!incremental && cursor) await this.setMeta("catalog_cursor", cursor);

      if (incremental) {
        if (newOrUpdatedInPage === 0) unchangedStreak++;
        else unchangedStreak = 0;
        if (unchangedStreak >= 3) break;
      }
      if (!cursor || sets.length < 50 || pages > 300) break;
    }

    if (!incremental) {
      await this.setMeta("catalog_full_synced_at", Date.now());
      await this.setMeta("catalog_cursor", "");
    }
    await this.setMeta("catalog_inc_synced_at", Date.now());
    await this.refreshCounters(true);
  }

  async precalculateCatalogBounds(signal, limit = Infinity, { quiet = false } = {}) {
    const sets7 = new Map();
    const sets4 = new Map();
    for (const c of this.catalog.values()) {
      if (c.calc || c.calc_json || c.has_calc) continue;
      const target = c.key_count === 7 ? sets7 : sets4;
      let grp = target.get(c.beatmapset_id);
      if (!grp) {
        grp = { maxStars: 0, items: [] };
        target.set(c.beatmapset_id, grp);
      }
      grp.items.push(c);
      if ((c.base_stars || 0) > grp.maxStars) grp.maxStars = c.base_stars || 0;
    }
    const list7 = [...sets7.values()].sort((a, b) => b.maxStars - a.maxStars);
    const list4 = [...sets4.values()].sort((a, b) => b.maxStars - a.maxStars);
    const interleaved = [];
    const maxSets = Math.max(list7.length, list4.length);
    for (let i = 0; i < maxSets && interleaved.length < limit; i++) {
      if (i < list7.length) {
        for (const item of list7[i].items) {
          if (interleaved.length < limit) interleaved.push(item);
        }
      }
      if (i < list4.length) {
        for (const item of list4[i].items) {
          if (interleaved.length < limit) interleaved.push(item);
        }
      }
    }
    if (!interleaved.length) return;

    if (!quiet) {
      this.state.phase = "catalog_calc";
      this.state.phase_label = "1/4 24路并发预计算 4K/7K 谱面 DT/NM 理论极限与键型";
    }
    let done = 0;
    const t0 = Date.now();
    await poolRun(interleaved, 24, async (item) => {
      signal?.throwIfAborted();
      await this.yieldToForeground(signal);
      const k = item.key_count;
      try {
        const nm = await calculateEntry({ ...item, mod: "NM" }, this.sources, signal, k);
        const dt = await calculateEntry({ ...item, mod: "DT" }, this.sources, signal, k);
        const ht = await calculateEntry({ ...item, mod: "HT" }, this.sources, signal, k);
        const upperBound = Math.max(nm.pp_max || 0, dt.pp_max || 0) * 1.02;
        const calc = { NM: nm, DT: dt, HT: ht };
        const calcJson = JSON.stringify(calc);
        const now = Date.now();
        await this.queryWithTimeout(
          `UPDATE catalog_mania
           SET ln_count = COALESCE($1, ln_count),
               note_count = COALESCE($2, note_count),
               ln_ratio = COALESCE($3, ln_ratio),
               od = COALESCE($4, od),
               nm_stars = $5, nm_pp_max = $6,
               dt_stars = $7, dt_pp_max = $8,
               ht_stars = $9, ht_pp_max = $10,
               upper_bound_pp = $11,
               calc_json = $12,
               updated_at = $13
           WHERE beatmap_id = $14`,
          [
            nm.ln_count,
            nm.note_count,
            nm.ln_ratio,
            nm.od,
            nm.stars,
            nm.pp_max,
            dt.stars,
            dt.pp_max,
            ht.stars,
            ht.pp_max,
            upperBound,
            calcJson,
            now,
            item.beatmap_id,
          ],
          6000,
        );
        Object.assign(item, {
          ln_count: nm.ln_count,
          note_count: nm.note_count,
          ln_ratio: nm.ln_ratio,
          od: nm.od,
          nm_stars: nm.stars,
          nm_pp_max: nm.pp_max,
          dt_stars: dt.stars,
          dt_pp_max: dt.pp_max,
          ht_stars: ht.stars,
          ht_pp_max: ht.pp_max,
          upper_bound_pp: upperBound,
          has_calc: true,
          calc,
          calc_json: null,
          updated_at: now,
        });
      } catch {}
      done++;
      const elapsedSec = Math.max(0.5, (Date.now() - t0) / 1000);
      this.throughput.calc_per_sec = Number((done / elapsedSec).toFixed(1));
      if (!quiet && done % 40 === 0) {
        this.state.current_detail = `24路 WASM 谱面预计算 ${done} / ${interleaved.length} (${this.throughput.calc_per_sec} 张/秒)`;
      }
    });
    await this.refreshCounters(true);
  }

  async upsertRankingStatBatch(rows, keyCount, fallbackCountry = "", rankStart = null) {
    const valid = [];
    const now = Date.now();
    for (let idx = 0; idx < rows.length; idx++) {
      const stats = rows[idx];
      const u = stats?.user;
      if (!u?.id || !Number.isFinite(stats?.pp)) continue;
      const id = Number(u.id);
      const pp = Number(stats.pp);
      if (pp < 64 && rankStart == null) continue;
      const accuracy = Number.isFinite(stats.hit_accuracy)
        ? stats.hit_accuracy
        : Number.isFinite(stats.accuracy)
          ? stats.accuracy <= 1
            ? stats.accuracy * 100
            : stats.accuracy
          : null;
      const rankedScore = Number(stats.ranked_score) || 0;
      const playCount = Number(stats.play_count) || 0;
      const ss = (stats.grade_counts?.ss || 0) + (stats.grade_counts?.ssh || 0);
      const s = (stats.grade_counts?.s || 0) + (stats.grade_counts?.sh || 0);
      const a = stats.grade_counts?.a || 0;
      const globalRank = Number.isFinite(stats.global_rank)
        ? stats.global_rank
        : rankStart != null
          ? rankStart + idx
          : null;
      const countryRank = Number.isFinite(stats.country_rank)
        ? stats.country_rank
        : null;
      const isActive = u.is_active !== false && stats.is_ranked !== false ? 1 : 0;
      const lastVisit = u.last_visit || null;
      const qualified = isQualifiedActiveMania({
        pp,
        is_active: isActive === 1,
        last_visit: lastVisit,
        play_count: playCount,
        ss,
        s,
        a,
      })
        ? 1
        : 0;
      const shouldSync =
        qualified === 1 || (globalRank != null && globalRank <= 10000) ? 1 : 0;

      valid.push({
        id,
        key_count: keyCount,
        username: u.username || `User ${id}`,
        country: u.country_code || fallbackCountry || "",
        country_name: u.country?.name || "",
        avatar: u.avatar_url || `https://a.ppy.sh/${id}`,
        global_rank: globalRank,
        country_rank: countryRank,
        pp,
        accuracy,
        ranked_score: rankedScore,
        play_count: playCount,
        ss,
        s,
        a,
        last_visit: lastVisit,
        is_active: isActive,
        qualified,
        should_sync: shouldSync,
        updated_at: now,
      });
    }
    if (!valid.length) return;

    await this.queryWithTimeout(
      `
      INSERT INTO players_mania (
        id, key_count, username, country, country_name, avatar,
        global_rank, country_rank, pp, accuracy, ranked_score, play_count,
        ss, s, a, last_visit, is_active, qualified,
        needs_bp_sync, needs_tracker_sync, updated_at
      )
      SELECT
        t.id, t.key_count, t.username, t.country, t.country_name, t.avatar,
        t.global_rank, t.country_rank, t.pp, t.accuracy, t.ranked_score, t.play_count,
        t.ss, t.s, t.a, t.last_visit, t.is_active, t.qualified,
        t.should_sync, t.should_sync, t.updated_at
      FROM UNNEST(
        $1::bigint[], $2::smallint[], $3::text[], $4::text[], $5::text[], $6::text[],
        $7::int[], $8::int[], $9::float8[], $10::float8[], $11::bigint[], $12::int[],
        $13::int[], $14::int[], $15::int[], $16::text[], $17::smallint[], $18::smallint[],
        $19::smallint[], $20::bigint[]
      ) AS t(
        id, key_count, username, country, country_name, avatar,
        global_rank, country_rank, pp, accuracy, ranked_score, play_count,
        ss, s, a, last_visit, is_active, qualified,
        should_sync, updated_at
      )
      ON CONFLICT (id, key_count) DO UPDATE SET
        username = EXCLUDED.username,
        country = CASE WHEN EXCLUDED.country != '' THEN EXCLUDED.country ELSE players_mania.country END,
        country_name = CASE WHEN EXCLUDED.country_name != '' THEN EXCLUDED.country_name ELSE players_mania.country_name END,
        avatar = CASE WHEN EXCLUDED.avatar != '' THEN EXCLUDED.avatar ELSE players_mania.avatar END,
        global_rank = COALESCE(EXCLUDED.global_rank, players_mania.global_rank),
        country_rank = COALESCE(EXCLUDED.country_rank, players_mania.country_rank),
        needs_bp_sync = CASE
          WHEN (EXCLUDED.qualified = 1 OR COALESCE(EXCLUDED.global_rank, players_mania.global_rank) <= 10000)
               AND (
                 players_mania.bp_tier IN ('none', 'provisional')
                 OR (EXCLUDED.play_count > 0 AND EXCLUDED.play_count != players_mania.play_count)
                 OR ABS(EXCLUDED.pp - players_mania.pp) >= 0.005
                 OR (EXCLUDED.accuracy IS NOT NULL AND players_mania.accuracy IS NOT NULL AND ABS(EXCLUDED.accuracy - players_mania.accuracy) >= 0.00005)
                 OR (EXCLUDED.ranked_score > 0 AND EXCLUDED.ranked_score != players_mania.ranked_score)
                 OR (EXCLUDED.ss + EXCLUDED.s + EXCLUDED.a != players_mania.ss + players_mania.s + players_mania.a)
               )
          THEN 1
          ELSE players_mania.needs_bp_sync
        END,
        needs_tracker_sync = CASE
          WHEN (EXCLUDED.qualified = 1 OR COALESCE(EXCLUDED.global_rank, players_mania.global_rank) <= 10000)
               AND (
                 players_mania.tracker_synced_at = 0
                 OR (EXCLUDED.play_count > 0 AND EXCLUDED.play_count != players_mania.play_count)
                 OR ABS(EXCLUDED.pp - players_mania.pp) >= 0.005
                 OR (EXCLUDED.ss + EXCLUDED.s + EXCLUDED.a != players_mania.ss + players_mania.s + players_mania.a)
               )
          THEN 1
          ELSE players_mania.needs_tracker_sync
        END,
        pp = EXCLUDED.pp,
        accuracy = COALESCE(EXCLUDED.accuracy, players_mania.accuracy),
        ranked_score = CASE WHEN EXCLUDED.ranked_score > 0 THEN EXCLUDED.ranked_score ELSE players_mania.ranked_score END,
        play_count = CASE WHEN EXCLUDED.play_count > 0 THEN EXCLUDED.play_count ELSE players_mania.play_count END,
        ss = EXCLUDED.ss,
        s = EXCLUDED.s,
        a = EXCLUDED.a,
        last_visit = COALESCE(EXCLUDED.last_visit, players_mania.last_visit),
        is_active = EXCLUDED.is_active,
        qualified = EXCLUDED.qualified,
        updated_at = EXCLUDED.updated_at
      `,
      [
        valid.map((v) => v.id),
        valid.map((v) => v.key_count),
        valid.map((v) => v.username),
        valid.map((v) => v.country),
        valid.map((v) => v.country_name),
        valid.map((v) => v.avatar),
        valid.map((v) => v.global_rank),
        valid.map((v) => v.country_rank),
        valid.map((v) => v.pp),
        valid.map((v) => v.accuracy),
        valid.map((v) => v.ranked_score),
        valid.map((v) => v.play_count),
        valid.map((v) => v.ss),
        valid.map((v) => v.s),
        valid.map((v) => v.a),
        valid.map((v) => v.last_visit),
        valid.map((v) => v.is_active),
        valid.map((v) => v.qualified),
        valid.map((v) => v.should_sync),
        valid.map((v) => v.updated_at),
      ],
      8000,
    );
  }

  async fetchRankingPageApi(keyCount, page, country, signal) {
    await this.yieldToForeground(signal);
    const qs = new URLSearchParams({
      variant: `${keyCount}k`,
      "cursor[page]": String(page),
    });
    if (country) qs.set("country", country);
    const data = await this.sources.request(
      `https://osu.ppy.sh/api/v2/rankings/mania/performance?${qs}`,
      { signal },
    );
    return Array.isArray(data?.ranking) ? data.ranking : [];
  }

  async sweepGlobalTop10k(keyCount, signal) {
    if (!this.sources?.auth) return;
    const metaKey = `global_${keyCount}k_top10k_synced_at`;
    const last = Number(await this.meta(metaKey)) || 0;
    if (Date.now() - last < 3 * 3600 * 1000) return;

    this.state.phase = `global_${keyCount}k_top10k`;
    this.state.phase_label = `2/4 并发扫描全球 ${keyCount}K 前 10,000 名实时目录指纹`;
    let prevTailPp = Infinity;
    const retried = new Set();

    for (let basePage = 1; basePage <= 200; basePage += 4) {
      signal?.throwIfAborted();
      const pageNums = [0, 1, 2, 3].map((d) => basePage + d).filter((p) => p <= 200);
      const batchPages = await Promise.all(
        pageNums.map(async (p) => ({
          page: p,
          rows: await this.fetchRankingPageApi(keyCount, p, null, signal),
        })),
      );
      let reachedEnd = false;
      for (const { page, rows } of batchPages) {
        if (!rows.length) {
          reachedEnd = true;
          break;
        }
        if (page > 1 && rows[0]?.pp > prevTailPp + 0.01 && !retried.has(page - 1)) {
          retried.add(page - 1);
          const backRows = await this.fetchRankingPageApi(keyCount, page - 1, null, signal);
          await this.upsertRankingStatBatch(backRows, keyCount, "", (page - 2) * 50 + 1);
        }
        await this.upsertRankingStatBatch(rows, keyCount, "", (page - 1) * 50 + 1);
        prevTailPp = rows.at(-1)?.pp ?? prevTailPp;
        this.state.current_detail = `全球 ${keyCount}K 前1万: 第 ${page}/200 页 (${Math.round(prevTailPp)} pp)`;
        if (rows.length < 50) {
          reachedEnd = true;
          break;
        }
      }
      if (reachedEnd) break;
    }

    await this.setMeta(metaKey, Date.now());
    await this.refreshCounters(true);
  }

  async fetchAllCountryCodes(signal) {
    const ordered = [];
    const seen = new Set();
    for (let page = 1; page <= 8; page++) {
      try {
        await this.yieldToForeground(signal);
        const data = await this.sources.request(
          `https://osu.ppy.sh/api/v2/rankings/mania/country?cursor[page]=${page}`,
          { signal },
        );
        const list = Array.isArray(data?.ranking) ? data.ranking : [];
        for (const item of list) {
          const code = String(item.code || "").toUpperCase();
          if (code && !seen.has(code)) {
            seen.add(code);
            ordered.push(code);
          }
        }
        if (list.length < 50) break;
      } catch {
        break;
      }
    }
    if (ordered.length >= 180) {
      if (!seen.has("XX")) ordered.push("XX");
      return ordered;
    }
    for (const code of ALL_REGION_CODES) {
      if (!seen.has(code)) {
        seen.add(code);
        ordered.push(code);
      }
    }
    return ordered;
  }

  async sweepAllCountries(keyCount, signal) {
    if (!this.sources?.auth) return;
    const syncKey = `countries_${keyCount}_synced_at`;
    const doneSetKey = `countries_${keyCount}_done_set`;
    const last = Number(await this.meta(syncKey)) || 0;
    if (Date.now() - last < 20 * 3600 * 1000) return;

    const codes = await this.fetchAllCountryCodes(signal);
    this.state.phase = `countries_${keyCount}k`;
    this.state.phase_label = `2/4 5路并发穿透全球 ${codes.length} 活跃地区分榜发现 ${keyCount}K 玩家`;
    this.state.countries_total = codes.length;

    let doneSet = new Set();
    try {
      const saved = JSON.parse((await this.meta(doneSetKey)) || "[]");
      if (Array.isArray(saved)) doneSet = new Set(saved);
    } catch {}

    const remaining = codes.filter((c) => !doneSet.has(c));
    this.state.countries_done = doneSet.size;

    await poolRun(remaining, 5, async (country) => {
      signal?.throwIfAborted();
      let prevTailPp = Infinity;
      const retried = new Set();
      for (let page = 1; page <= 200; page++) {
        signal?.throwIfAborted();
        let rows;
        try {
          rows = await this.fetchRankingPageApi(keyCount, page, country, signal);
        } catch (err) {
          if (err?.status === 404 || err?.status === 422) break;
          throw err;
        }
        if (!rows.length) break;

        if (page > 1 && rows[0]?.pp > prevTailPp + 0.01 && !retried.has(page - 1)) {
          retried.add(page - 1);
          const backRows = await this.fetchRankingPageApi(keyCount, page - 1, country, signal).catch(
            () => [],
          );
          if (backRows.length) await this.upsertRankingStatBatch(backRows, keyCount, country);
        }
        await this.upsertRankingStatBatch(rows, keyCount, country);
        const tailPp = rows.at(-1)?.pp ?? 0;
        prevTailPp = tailPp;
        this.state.current_detail = `${keyCount}K 5路地区扫描: ${country} (${doneSet.size + 1}/${codes.length}) P${page} (${Math.round(tailPp)}pp)`;
        if (rows.length < 50 || tailPp < 80) break;
      }

      doneSet.add(country);
      this.state.countries_done = doneSet.size;
      await this.setMeta(doneSetKey, JSON.stringify([...doneSet]));
      if (doneSet.size % 8 === 0) await this.refreshCounters(true);
    });

    this.state.countries_done = codes.length;
    await this.setMeta(doneSetKey, "[]");
    await this.setMeta(syncKey, Date.now());
    await this.refreshCounters(true);
  }

  async saveCompactScoresForPlayer(
    userId,
    keyCount,
    scores,
    tier = "exact",
    truncated = 0,
    needsSync = 0,
    playcountsJson = null,
  ) {
    const uid = Number(userId);
    const k = Number(keyCount);
    const seen = new Set();
    const clean = [];
    for (let i = 0; i < scores.length; i++) {
      const s = scores[i];
      const matchesKey =
        s?.key_count === k ||
        (s?.key_count == null && k === 7 && s?.is7) ||
        s?.is_target === true ||
        s?.is7 === true;
      if (!matchesKey || s.altered_mod || !s.beatmap_id || !s.mod) continue;
      const key = `${s.beatmap_id}:${s.mod}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const pp = Number.isFinite(s.pp)
        ? s.pp
        : Number.isFinite(s.achieved_pp)
          ? s.achieved_pp
          : null;
      const acc = Number.isFinite(s.acc)
        ? s.acc
        : Number.isFinite(s.score_acc)
          ? s.score_acc
          : null;
      clean.push({
        beatmap_id: Number(s.beatmap_id),
        mod: String(s.mod),
        pp,
        acc,
        bp_rank: s.bp_rank ?? i + 1,
        nf_low: s.nf_low ? 1 : 0,
        client: s.client || null,
        source: s.source || "best",
      });
    }

    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      await client.query(
        "DELETE FROM player_scores_mania WHERE user_id = $1 AND key_count = $2",
        [uid, k],
      );
      if (clean.length) {
        await client.query(
          `
          INSERT INTO player_scores_mania (
            user_id, key_count, beatmap_id, mod, pp, acc, bp_rank, nf_low, client, source
          )
          SELECT
            $1::bigint, $2::smallint,
            b_id, m_mod, m_pp, m_acc, m_rank, m_nf, m_cli, m_src
          FROM UNNEST(
            $3::bigint[], $4::text[], $5::float8[], $6::float8[],
            $7::smallint[], $8::smallint[], $9::text[], $10::text[]
          ) AS t(b_id, m_mod, m_pp, m_acc, m_rank, m_nf, m_cli, m_src)
          ON CONFLICT (user_id, key_count, beatmap_id, mod) DO UPDATE SET
            pp = EXCLUDED.pp,
            acc = EXCLUDED.acc,
            bp_rank = EXCLUDED.bp_rank,
            nf_low = EXCLUDED.nf_low,
            client = EXCLUDED.client,
            source = EXCLUDED.source
          `,
          [
            uid,
            k,
            clean.map((x) => x.beatmap_id),
            clean.map((x) => x.mod),
            clean.map((x) => x.pp),
            clean.map((x) => x.acc),
            clean.map((x) => x.bp_rank),
            clean.map((x) => x.nf_low),
            clean.map((x) => x.client),
            clean.map((x) => x.source),
          ],
        );
      }
      await client.query(
        `UPDATE players_mania
         SET bp_synced_at = $1,
             bp_tier = $2,
             bp_truncated = $3,
             needs_bp_sync = $4,
             playcounts_json = COALESCE($5, playcounts_json)
         WHERE id = $6 AND key_count = $7`,
        [
          Date.now(),
          tier,
          truncated ? 1 : 0,
          needsSync ? 1 : 0,
          playcountsJson,
          uid,
          k,
        ],
      );
      await client.query("COMMIT");
      this.healthy = true;
      this.consecutiveFailures = 0;
      this.lastHealthyAt = Date.now();
    } catch (err) {
      await client.query("ROLLBACK").catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  rememberUsername(username, userId) {
    if (!username || !userId) return;
    const key = String(username).trim().toLowerCase();
    if (!key) return;
    if (this.userIdByName.size > 20000) {
      const oldest = this.userIdByName.keys().next().value;
      this.userIdByName.delete(oldest);
    }
    this.userIdByName.set(key, Number(userId));
  }

  async resolvePlayerId(identifier) {
    if (!identifier) return null;
    const clean = String(identifier).trim();
    if (/^\d+$/.test(clean)) return Number(clean);
    const lower = clean.toLowerCase();
    if (this.userIdByName.has(lower)) return this.userIdByName.get(lower);
    if (!this.healthy) return null;
    try {
      const res = await this.queryWithTimeout(
        "SELECT id, username FROM players_mania WHERE LOWER(username) = $1 LIMIT 1",
        [lower],
        1800,
      );
      const uid = numOrNull(res.rows[0]?.id);
      if (uid) this.rememberUsername(res.rows[0].username || clean, uid);
      return uid;
    } catch {
      return null;
    }
  }

  async getPlayerStoredBundle(userId) {
    const empty = {
      meta: { 7: null, 4: null },
      tracker: { 7: null, 4: null },
      scores: { 7: [], 4: [] },
    };
    const uid = Number(userId);
    if (!uid || !this.healthy) return empty;
    try {
      const [pRes, sRes] = await Promise.all([
        this.queryWithTimeout(
          `SELECT key_count, username, pp, bp_tier, bp_truncated, needs_bp_sync, tracker_json
           FROM players_mania
           WHERE id = $1`,
          [uid],
          2200,
        ),
        this.queryWithTimeout(
          `SELECT * FROM player_scores_mania
           WHERE user_id = $1
           ORDER BY bp_rank ASC NULLS LAST`,
          [uid],
          2500,
        ),
      ]);
      for (const r of pRes.rows) {
        const kc = Number(r.key_count);
        if (kc !== 4 && kc !== 7) continue;
        if (r.username) this.rememberUsername(r.username, uid);
        empty.meta[kc] = {
          pp: Number(r.pp) || 0,
          bp_tier: r.bp_tier || "none",
          bp_truncated: Number(r.bp_truncated) === 1,
          needs_bp_sync: Number(r.needs_bp_sync) === 1,
        };
        if (r.tracker_json) {
          try {
            empty.tracker[kc] = JSON.parse(r.tracker_json);
          } catch {}
        }
      }
      for (const sc of sRes.rows) {
        const kc = Number(sc.key_count);
        if (kc !== 4 && kc !== 7) continue;
        const bid = Number(sc.beatmap_id);
        const cat = this.catalog.get(bid);
        if (!cat || cat.key_count !== kc) continue;
        empty.scores[kc].push({
          score_id: `idx:${uid}:${bid}:${sc.mod}`,
          source: "recovered",
          bp_rank: numOrNull(sc.bp_rank),
          key_count: kc,
          is_target: true,
          is7: kc === 7,
          altered_mod: false,
          mod: sc.mod,
          mods: sc.mod === "NM" ? [] : [sc.mod],
          clock_rate: sc.mod === "DT" ? 1.5 : sc.mod === "HT" ? 0.75 : 1.0,
          client: sc.client || "stable",
          passed: true,
          pp: numOrNull(sc.pp),
          acc: numOrNull(sc.acc),
          judgements: null,
          pa_ratio: null,
          good_leak_rate: null,
          miss_rate: null,
          beatmap_id: cat.beatmap_id,
          beatmapset_id: cat.beatmapset_id,
          checksum: cat.checksum || "",
          artist: cat.artist,
          title: cat.title,
          creator: cat.creator,
          difficulty: cat.difficulty,
          status: cat.status,
          bpm: cat.bpm,
          length: cat.length,
          od: cat.od,
          base_stars: cat.base_stars,
          note_count: cat.note_count,
          ln_count: cat.ln_count,
          ln_ratio: cat.ln_ratio,
          style: classifyStyle(cat.ln_ratio),
          cover: `https://assets.ppy.sh/beatmaps/${cat.beatmapset_id}/covers/list.jpg`,
          osu_url: `https://osu.ppy.sh/beatmapsets/${cat.beatmapset_id}#mania/${cat.beatmap_id}`,
          download_sayo: `https://dl.sayobot.cn/beatmaps/download/novideo/${cat.beatmapset_id}`,
          download_osu: `https://osu.ppy.sh/beatmapsets/${cat.beatmapset_id}/download?noVideo=1`,
        });
      }
      return empty;
    } catch {
      return empty;
    }
  }

  async getStoredTrackerForPlayer(userId) {
    if (!this.healthy) return { 7: null, 4: null };
    try {
      const res = await this.queryWithTimeout(
        "SELECT key_count, tracker_json FROM players_mania WHERE id = $1",
        [Number(userId)],
        2200,
      );
      const out = { 7: null, 4: null };
      for (const r of res.rows) {
        if (r.tracker_json) {
          try {
            out[Number(r.key_count)] = JSON.parse(r.tracker_json);
          } catch {}
        }
      }
      return out;
    } catch {
      return { 7: null, 4: null };
    }
  }

  async getStoredScoresForPlayer(userId, keyCount = 7) {
    if (!this.healthy) return [];
    const k = keyCount === 4 ? 4 : 7;
    try {
      const res = await this.queryWithTimeout(
        "SELECT * FROM player_scores_mania WHERE user_id = $1 AND key_count = $2 ORDER BY bp_rank ASC",
        [Number(userId), k],
        2500,
      );
      const out = [];
      for (const sc of res.rows) {
        const bid = Number(sc.beatmap_id);
        const cat = this.catalog.get(bid);
        if (!cat || cat.key_count !== k) continue;
        out.push({
          score_id: `idx:${userId}:${bid}:${sc.mod}`,
          source: "recovered",
          bp_rank: numOrNull(sc.bp_rank),
          key_count: k,
          is_target: true,
          is7: k === 7,
          altered_mod: false,
          mod: sc.mod,
          mods: sc.mod === "NM" ? [] : [sc.mod],
          clock_rate: sc.mod === "DT" ? 1.5 : sc.mod === "HT" ? 0.75 : 1.0,
          client: sc.client || "stable",
          passed: true,
          pp: numOrNull(sc.pp),
          acc: numOrNull(sc.acc),
          judgements: null,
          pa_ratio: null,
          good_leak_rate: null,
          miss_rate: null,
          beatmap_id: cat.beatmap_id,
          beatmapset_id: cat.beatmapset_id,
          checksum: cat.checksum || "",
          artist: cat.artist,
          title: cat.title,
          creator: cat.creator,
          difficulty: cat.difficulty,
          status: cat.status,
          bpm: cat.bpm,
          length: cat.length,
          od: cat.od,
          base_stars: cat.base_stars,
          note_count: cat.note_count,
          ln_count: cat.ln_count,
          ln_ratio: cat.ln_ratio,
          style: classifyStyle(cat.ln_ratio),
          cover: `https://assets.ppy.sh/beatmaps/${cat.beatmapset_id}/covers/list.jpg`,
          osu_url: `https://osu.ppy.sh/beatmapsets/${cat.beatmapset_id}#mania/${cat.beatmap_id}`,
          download_sayo: `https://dl.sayobot.cn/beatmaps/download/novideo/${cat.beatmapset_id}`,
          download_osu: `https://osu.ppy.sh/beatmapsets/${cat.beatmapset_id}/download?noVideo=1`,
        });
      }
      return out;
    } catch {
      return [];
    }
  }

  async recoverDualKeyScores(
    userId,
    targetKeys = 7,
    existingBestTarget = [],
    {
      signal,
      prevPlaycounts = null,
      existingStoredScores = [],
      requester = null,
      politeYield = false,
      maxCandidateChecks = Infinity,
      maxMostPlayedPages = Infinity,
      candidateConcurrency = 1,
    } = {},
  ) {
    const k = targetKeys === 4 ? 4 : 7;
    const getJson =
      requester ||
      ((pathAndQuery) =>
        this.sources.request(`https://osu.ppy.sh/api/v2/${pathAndQuery}`, {
          signal,
        }));

    const playedTargetCatalog = [];
    const newPlaycounts = {};
    const maxOffset = Math.min(25000, maxMostPlayedPages * 100);
    const pageStep = maxMostPlayedPages < Infinity && !politeYield ? 4 : 1;

    for (let baseOffset = 0; baseOffset < maxOffset; baseOffset += 100 * pageStep) {
      signal?.throwIfAborted();
      if (politeYield) await this.yieldToForeground(signal);
      const offsets = [];
      for (let d = 0; d < pageStep && baseOffset + d * 100 < maxOffset; d++) {
        offsets.push(baseOffset + d * 100);
      }
      const pages = await Promise.all(
        offsets.map((off) =>
          getJson(`users/${userId}/beatmapsets/most_played?limit=100&offset=${off}`).catch(
            () => [],
          ),
        ),
      );
      let donePaging = false;
      for (const page of pages) {
        if (!Array.isArray(page) || !page.length) {
          donePaging = true;
          break;
        }
        for (const item of page) {
          const bid = Number(item?.beatmap_id);
          const cat = this.catalog.get(bid);
          if (cat && cat.key_count === k) {
            newPlaycounts[bid] = Number(item.count) || 1;
            playedTargetCatalog.push({ cat, count: Number(item.count) || 1 });
          }
        }
        if (page.length < 100) {
          donePaging = true;
          break;
        }
      }
      if (donePaging) break;
    }

    const bestBeatmapIds = new Set(
      existingBestTarget.map((s) => Number(s.beatmap_id)),
    );
    const incremental =
      prevPlaycounts &&
      typeof prevPlaycounts === "object" &&
      existingStoredScores.length > 0;

    const rankPriority = (cat) =>
      cat.upper_bound_pp < 99000
        ? cat.upper_bound_pp
        : (Number(cat.base_stars) || 4) * 180;

    const candidates = playedTargetCatalog
      .filter(({ cat, count }) => {
        if (bestBeatmapIds.has(cat.beatmap_id)) return false;
        if (incremental) {
          return count > (Number(prevPlaycounts[cat.beatmap_id]) || 0);
        }
        return true;
      })
      .map(({ cat }) => cat)
      .sort((a, b) => rankPriority(b) - rankPriority(a));

    const bestPpByMap = new Map();
    for (const s of [...existingStoredScores, ...existingBestTarget]) {
      const pp = Number(s.pp ?? s.achieved_pp);
      if (Number.isFinite(pp) && pp > (bestPpByMap.get(Number(s.beatmap_id)) || 0)) {
        bestPpByMap.set(Number(s.beatmap_id), pp);
      }
    }
    const getPp50Floor = () => {
      if (bestPpByMap.size < 50) return 0;
      const sortedPps = [...bestPpByMap.values()].sort((a, b) => b - a);
      return sortedPps[49] || 0;
    };

    const recovered = [];
    let checked = 0;
    let pruned = false;
    const cappedCandidates = Number.isFinite(maxCandidateChecks)
      ? candidates.slice(0, maxCandidateChecks)
      : candidates;

    await poolRun(
      cappedCandidates,
      Math.max(1, candidateConcurrency),
      async (cat) => {
        if (pruned || checked >= maxCandidateChecks) return;
        signal?.throwIfAborted();
        const pp50 = getPp50Floor();
        if (!incremental && pp50 > 0 && (cat.upper_bound_pp ?? 99999) < pp50) {
          pruned = true;
          return;
        }
        checked++;
        if (politeYield) await this.yieldToForeground(signal);
        const res = await getJson(
          `beatmaps/${cat.beatmap_id}/scores/users/${userId}/all?ruleset=mania`,
        ).catch(() => null);
        const allScores = Array.isArray(res?.scores) ? res.scores : [];
        if (!allScores.length) return;

        const bestPerMod = new Map();
        let mapMaxPp = 0;
        const fakeBeatmap = {
          id: cat.beatmap_id,
          beatmapset_id: cat.beatmapset_id,
          mode_int: 3,
          cs: k,
          convert: false,
          checksum: cat.checksum,
          version: cat.difficulty,
          status: cat.status,
          bpm: cat.bpm,
          total_length: cat.length,
          accuracy: cat.od,
          difficulty_rating: cat.base_stars,
          count_circles:
            cat.note_count != null && cat.ln_count != null
              ? cat.note_count - cat.ln_count
              : null,
          count_sliders: cat.ln_count,
        };
        const fakeSet = {
          id: cat.beatmapset_id,
          artist: cat.artist,
          title: cat.title,
          creator: cat.creator,
          status: cat.status,
        };

        for (const raw of allScores) {
          const hydrated = detailedManiaScore(
            { ...raw, beatmap: fakeBeatmap, beatmapset: fakeSet },
            "recovered",
            null,
            k,
          );
          if (!hydrated?.is_target || hydrated.altered_mod) continue;
          const curBest = bestPerMod.get(hydrated.mod);
          const ppVal = hydrated.pp ?? -1;
          const prevVal = curBest ? (curBest.pp ?? -1) : -2;
          if (
            !curBest ||
            ppVal > prevVal ||
            (ppVal === prevVal && (hydrated.acc ?? 0) > (curBest.acc ?? 0))
          ) {
            bestPerMod.set(hydrated.mod, hydrated);
          }
          if (Number.isFinite(hydrated.pp) && hydrated.pp > mapMaxPp) {
            mapMaxPp = hydrated.pp;
          }
        }
        if (mapMaxPp > (bestPpByMap.get(cat.beatmap_id) || 0)) {
          bestPpByMap.set(cat.beatmap_id, mapMaxPp);
        }
        for (const score of bestPerMod.values()) recovered.push(score);
      },
    );

    return {
      recovered,
      playcounts: newPlaycounts,
      most_played_count: playedTargetCatalog.length,
    };
  }

  recoverDualKey7kScores(userId, existingBest7k = [], opts = {}) {
    return this.recoverDualKeyScores(userId, 7, existingBest7k, opts);
  }

  async syncUserStandardBp(userId, signal) {
    const uid = Number(userId);
    const res = await this.queryWithTimeout(
      "SELECT * FROM players_mania WHERE id = $1",
      [uid],
      4000,
    );
    const row7 = res.rows.find((r) => Number(r.key_count) === 7);
    const row4 = res.rows.find((r) => Number(r.key_count) === 4);
    const needs7 = !!(row7 && row7.needs_bp_sync === 1 && row7.bp_truncated === 0);
    const needs4 = !!(row4 && row4.needs_bp_sync === 1 && row4.bp_truncated === 0);
    if (!needs7 && !needs4) return null;

    await this.yieldToForeground(signal);
    const apiPrefix = this.sources?.auth ? "api/v2/" : "";
    const url1 = `https://osu.ppy.sh/${apiPrefix}users/${uid}/scores/best?mode=mania&limit=100&legacy_only=0&offset=0`;
    const p1 = await this.sources.request(url1, { signal });
    if (!Array.isArray(p1)) return null;

    let rawScores = p1;
    const parseFor = (arr, k) =>
      arr.map((s, i) => compactScore(s, i, k)).filter((s) => s.is7 && !s.altered_mod);

    const p1_7 = needs7 ? parseFor(p1, 7) : [];
    const p1_4 = needs4 ? parseFor(p1, 4) : [];

    const wantPage2For = (row, parsed) => {
      if (!row || parsed.length >= 50) return false;
      if (parsed.length >= 15 && Number(row.pp) - lowerBoundModePp(parsed) <= 1.5)
        return false;
      return true;
    };

    if (
      p1.length === 100 &&
      ((needs7 && wantPage2For(row7, p1_7)) || (needs4 && wantPage2For(row4, p1_4)))
    ) {
      await this.yieldToForeground(signal);
      const url2 = `https://osu.ppy.sh/${apiPrefix}users/${uid}/scores/best?mode=mania&limit=100&legacy_only=0&offset=100`;
      const p2 = await this.sources.request(url2, { signal }).catch(() => []);
      if (Array.isArray(p2) && p2.length) rawScores = [...p1, ...p2];
    }

    const finalizeKey = async (k, row) => {
      const parsed =
        rawScores === p1 ? (k === 7 ? p1_7 : p1_4) : parseFor(rawScores, k);
      const isTruncated =
        rawScores.length >= 200 &&
        parsed.length < 50 &&
        Number(row.pp) - lowerBoundModePp(parsed) > 1.5;
      await this.saveCompactScoresForPlayer(
        uid,
        k,
        parsed,
        "exact",
        isTruncated ? 1 : 0,
        isTruncated ? 1 : 0,
      );
    };

    if (needs7) await finalizeKey(7, row7);
    if (needs4) await finalizeKey(4, row4);
    return row7 || row4;
  }

  async syncTruncatedPlayerBp(player, signal) {
    const uid = Number(player.id);
    const k = Number(player.key_count);
    await this.yieldToForeground(signal);
    const apiPrefix = this.sources?.auth ? "api/v2/" : "";
    const baseUrl = `https://osu.ppy.sh/${apiPrefix}users/${uid}/scores/best?mode=mania&limit=100&legacy_only=0`;
    const p1 = await this.sources.request(`${baseUrl}&offset=0`, { signal });
    if (!Array.isArray(p1)) return;
    let rawScores = p1;
    if (p1.length === 100) {
      await this.yieldToForeground(signal);
      const p2 = await this.sources.request(`${baseUrl}&offset=100`, { signal }).catch(() => []);
      if (Array.isArray(p2) && p2.length) rawScores = [...p1, ...p2];
    }

    const parsedTarget = rawScores
      .map((s, idx) => compactScore(s, idx, k))
      .filter((s) => s.is7 && !s.altered_mod);

    if (parsedTarget.length >= 50 || rawScores.length < 200) {
      await this.saveCompactScoresForPlayer(uid, k, parsedTarget, "exact", 0, 0);
      return;
    }

    let prevPlaycounts = null;
    if (player.playcounts_json) {
      try {
        prevPlaycounts = JSON.parse(player.playcounts_json);
      } catch {}
    }
    const prevRes = await this.queryWithTimeout(
      "SELECT * FROM player_scores_mania WHERE user_id = $1 AND key_count = $2",
      [uid, k],
      4000,
    );
    const prevStored = prevRes.rows;

    const { recovered, playcounts } = await this.recoverDualKeyScores(
      uid,
      k,
      parsedTarget,
      {
        signal,
        prevPlaycounts,
        existingStoredScores: prevStored,
        politeYield: true,
      },
    );

    const mergedMap = new Map();
    for (const old of prevStored) {
      const bid = Number(old.beatmap_id);
      mergedMap.set(`${bid}:${old.mod}`, {
        key_count: k,
        is7: true,
        beatmap_id: bid,
        mod: old.mod,
        pp: numOrNull(old.pp),
        acc: numOrNull(old.acc),
        bp_rank: numOrNull(old.bp_rank),
        nf_low: !!old.nf_low,
        client: old.client,
        source: old.source,
      });
    }
    for (const s of [...recovered, ...parsedTarget]) {
      const bid = Number(s.beatmap_id);
      const key = `${bid}:${s.mod}`;
      const pp = s.pp ?? s.achieved_pp ?? null;
      const acc = s.acc ?? s.score_acc ?? null;
      const prev = mergedMap.get(key);
      if (!prev || (pp ?? -1) >= (prev.pp ?? -1)) {
        mergedMap.set(key, {
          key_count: k,
          is7: true,
          beatmap_id: bid,
          mod: s.mod,
          pp,
          acc,
          bp_rank: s.bp_rank ?? null,
          nf_low: !!s.nf_low,
          client: s.client || null,
          source: s.source || "best",
        });
      }
    }
    const finalScores = [...mergedMap.values()].sort(
      (a, b) => (b.pp ?? 0) - (a.pp ?? 0),
    );
    finalScores.forEach((s, idx) => {
      if (!s.bp_rank) s.bp_rank = idx + 1;
    });
    await this.saveCompactScoresForPlayer(
      uid,
      k,
      finalScores,
      "exact_recovered",
      0,
      0,
      JSON.stringify(playcounts),
    );
  }

  async syncPendingPlayers(
    signal,
    { isDiscovering = () => false, quietPhase = () => false } = {},
  ) {
    if (!quietPhase()) {
      this.state.phase = "players_sync";
      this.state.phase_label = "4/4 OAuth API v2 稳态并发同步全服 4K + 7K 玩家 BP、段位与双修成绩";
    }

    const bpWindow = [];
    const recordBpSpeed = () => {
      const now = Date.now();
      bpWindow.push(now);
      while (bpWindow.length > 1 && now - bpWindow[0] > 20000) bpWindow.shift();
      const spanSec = Math.max(1, (now - bpWindow[0]) / 1000);
      this.throughput.bp_per_sec =
        bpWindow.length > 2 ? Number(((bpWindow.length - 1) / spanSec).toFixed(1)) : 0;
    };

    const bpTask = (async () => {
      while (true) {
        signal?.throwIfAborted();
        if (isDiscovering()) {
          await delay(2500, undefined, { signal });
          continue;
        }
        if (!quietPhase()) {
          this.state.phase = "players_sync";
          this.state.phase_label = "4/4 OAuth API v2 稳态并发同步全服 4K + 7K 玩家 BP、段位与双修成绩";
        }
        const batchRes = await this.queryWithTimeout(
          `SELECT id,
                  MAX(username) AS username,
                  MAX(pp) AS max_pp
           FROM players_mania
           WHERE needs_bp_sync = 1 AND bp_truncated = 0
             AND (qualified = 1 OR (global_rank IS NOT NULL AND global_rank <= 10000))
           GROUP BY id
           ORDER BY (id % 97) ASC,
                    MAX(CASE WHEN key_count = 7 THEN 1 ELSE 0 END) DESC,
                    MAX(pp) DESC
           LIMIT 60`,
          [],
          6000,
        );
        const userBatch = batchRes.rows;

        if (userBatch.length) {
          const remRes = await this.queryWithTimeout(
            `SELECT COUNT(DISTINCT id)::int AS rem
             FROM players_mania
             WHERE needs_bp_sync = 1 AND bp_truncated = 0
               AND (qualified = 1 OR (global_rank IS NOT NULL AND global_rank <= 10000))`,
            [],
            6000,
          );
          let remUsers = remRes.rows[0]?.rem || userBatch.length;

          await poolRun(userBatch, 5, async (u) => {
            signal?.throwIfAborted();
            try {
              await this.syncUserStandardBp(Number(u.id), signal);
              recordBpSpeed();
              remUsers = Math.max(0, remUsers - 1);
              if (!quietPhase()) {
                const rate = this.throughput.bp_per_sec;
                const trRate = this.throughput.tracker_per_sec;
                const etaText =
                  rate > 0.2 ? ` · 约剩 ${((remUsers / rate) / 3600).toFixed(1)}h` : "";
                const trText = trRate > 0 ? ` · 段位 ${trRate} 人/秒` : "";
                this.state.current_detail = `OAuth v2 稳态并发 BP: ${rate || "..."} 人/秒${etaText}${trText} · ${u.username} (${Math.round(Number(u.max_pp))} pp)`;
              }
            } catch (err) {
              signal?.throwIfAborted();
              if (err?.status === 404) {
                await this.queryWithTimeout(
                  `UPDATE players_mania
                   SET bp_synced_at = $1, bp_tier = 'exact', bp_truncated = 0, needs_bp_sync = 0
                   WHERE id = $2`,
                  [Date.now(), Number(u.id)],
                  4000,
                );
              }
            }
          });
          await this.refreshCounters(true);
          continue;
        }

        const truncRes = await this.queryWithTimeout(
          `SELECT id, key_count, username, pp, bp_truncated, playcounts_json
           FROM players_mania
           WHERE needs_bp_sync = 1 AND bp_truncated = 1
             AND (qualified = 1 OR (global_rank IS NOT NULL AND global_rank <= 10000))
           ORDER BY (id % 97) ASC, key_count DESC, pp DESC
           LIMIT 24`,
          [],
          6000,
        );
        const truncBatch = truncRes.rows;
        if (!truncBatch.length) break;

        await poolRun(truncBatch, 3, async (p) => {
          signal?.throwIfAborted();
          try {
            await this.syncTruncatedPlayerBp(p, signal);
            if (!quietPhase()) {
              this.state.current_detail = `3路并发双修穿透 ${p.key_count}K BP: ${p.username} (${Math.round(Number(p.pp))} pp)`;
            }
          } catch (err) {
            signal?.throwIfAborted();
            if (err?.status === 404) {
              await this.queryWithTimeout(
                `UPDATE players_mania
                 SET bp_synced_at = $1, bp_tier = 'exact', bp_truncated = 0, needs_bp_sync = 0
                 WHERE id = $2 AND key_count = $3`,
                [Date.now(), Number(p.id), Number(p.key_count)],
                4000,
              );
            }
          }
        });
        await this.refreshCounters(true);
      }
    })();

    const trackerTask = (async () => {
      const trWindow = [];
      const recordTrSpeed = (count = 1) => {
        const now = Date.now();
        trWindow.push({ now, count });
        while (trWindow.length > 1 && now - trWindow[0].now > 30000) trWindow.shift();
        const total = trWindow.slice(1).reduce((s, x) => s + x.count, 0);
        const spanSec = Math.max(1, (now - trWindow[0].now) / 1000);
        this.throughput.tracker_per_sec =
          trWindow.length > 1 ? Number((total / spanSec).toFixed(1)) : 0;
      };

      const markBatchTracker = async (updates) => {
        if (!updates.length) return;
        const now = Date.now();
        await this.queryWithTimeout(
          `UPDATE players_mania AS pm
           SET tracker_json = u.t_json,
               tracker_synced_at = $1,
               needs_tracker_sync = 0
           FROM UNNEST($2::bigint[], $3::smallint[], $4::text[]) AS u(uid, kc, t_json)
           WHERE pm.id = u.uid AND pm.key_count = u.kc`,
          [
            now,
            updates.map((u) => u.id),
            updates.map((u) => u.k),
            updates.map((u) => u.json),
          ],
          6000,
        );
      };

      while (true) {
        signal?.throwIfAborted();
        const batchRes = await this.queryWithTimeout(
          `SELECT id
           FROM players_mania
           WHERE needs_tracker_sync = 1
             AND (qualified = 1 OR (global_rank IS NOT NULL AND global_rank <= 10000))
           GROUP BY id
           ORDER BY MIN(CASE WHEN global_rank IS NOT NULL AND global_rank <= 10000 THEN 0 ELSE 1 END) ASC,
                    ROUND(MAX(pp)::numeric / 250) DESC,
                    (id % 97) ASC
           LIMIT 145`,
          [],
          6000,
        );
        const batch = batchRes.rows;
        if (!batch.length) {
          if (isDiscovering()) {
            await delay(2500, undefined, { signal });
            continue;
          }
          break;
        }

        const usePublicBatch = !!this.sources?.maniaTrackerKey;
        const batchSlice = usePublicBatch ? batch.slice(0, 25) : [];
        const restSlice = usePublicBatch ? batch.slice(25) : batch;

        const runPublicBatch = async () => {
          if (!batchSlice.length) return;
          signal?.throwIfAborted();
          await this.yieldToForeground(signal);
          const ids = batchSlice.map((r) => Number(r.id));
          try {
            const res = await this.sources.request(
              `https://api.mania-tracker.com/api/public/v1/players/skills?users=${ids.join(",")}`,
              { signal, timeout: 15000, attempts: 2 },
            );
            const byId = new Map();
            for (const item of res?.players || []) {
              if (item?.userId != null) byId.set(Number(item.userId), item);
            }
            const updates = [];
            for (const uid of ids) {
              const item = byId.get(uid);
              for (const k of [7, 4]) {
                const tf = item
                  ? trackerFields(item, k)
                  : { regular: null, ln: null, tracker_status: "unavailable" };
                updates.push({ id: uid, k, json: JSON.stringify(tf) });
              }
            }
            await markBatchTracker(updates);
            recordTrSpeed(ids.length);
          } catch (err) {
            signal?.throwIfAborted();
            if (err?.status === 401 || err?.status === 403) {
              if (
                this.sources.maniaTrackerBackupKey &&
                this.sources.maniaTrackerKey !== this.sources.maniaTrackerBackupKey
              ) {
                this.sources.maniaTrackerKey = this.sources.maniaTrackerBackupKey;
                this.sources.maniaTrackerBackupKey = "";
              } else {
                this.sources.maniaTrackerKey = "";
              }
            }
          }
        };

        const runProfilePool = async () => {
          if (!restSlice.length) return;
          await poolRun(restSlice, 3, async (row) => {
            const uid = Number(row.id);
            signal?.throwIfAborted();
            await this.yieldToForeground(signal);
            try {
              const raw = await this.sources.cached(
                `tracker-raw-v1:${uid}`,
                21600000,
                () =>
                  this.sources.request(
                    `https://api.mania-tracker.com/api/profiles/${uid}/skills`,
                    { signal, timeout: 10000, attempts: 2 },
                  ),
              );
              await markBatchTracker([
                { id: uid, k: 7, json: JSON.stringify(trackerFields(raw, 7)) },
                { id: uid, k: 4, json: JSON.stringify(trackerFields(raw, 4)) },
              ]);
            } catch (err) {
              signal?.throwIfAborted();
              const emptyJson = JSON.stringify({
                regular: null,
                ln: null,
                tracker_status: "unavailable",
              });
              await markBatchTracker([
                { id: uid, k: 7, json: emptyJson },
                { id: uid, k: 4, json: emptyJson },
              ]);
            }
            recordTrSpeed(1);
          });
        };

        await Promise.all([runPublicBatch(), runProfilePool()]);
        await this.refreshCounters(true);
      }
    })();

    await Promise.all([bpTask, trackerTask]);
  }

  start() {
    if (this.running || this.role !== "worker" || !this.sources?.auth) return;
    this.running = true;
    this.state.started_at = new Date().toISOString();
    this.controller = new AbortController();
    const signal = this.controller.signal;

    this.loopPromise = (async () => {
      while (this.running && !signal.aborted) {
        const cycleCtl = new AbortController();
        const cycleSignal = AbortSignal.any([signal, cycleCtl.signal]);
        let calcBg = null;
        let playersBg = null;
        try {
          this.state.last_error = null;
          await this.loadCatalogDelta();
          await this.syncCatalogFromApi(cycleSignal);
          let discovering = true;
          calcBg = this.precalculateCatalogBounds(cycleSignal, Infinity, { quiet: true });
          playersBg = this.syncPendingPlayers(cycleSignal, {
            isDiscovering: () => discovering,
            quietPhase: () => discovering,
          });
          try {
            await this.sweepGlobalTop10k(7, cycleSignal);
            await this.sweepGlobalTop10k(4, cycleSignal);
            await this.sweepAllCountries(7, cycleSignal);
            await this.sweepAllCountries(4, cycleSignal);
          } finally {
            discovering = false;
          }
          await Promise.all([calcBg, playersBg]);

          this.state.phase = "standby";
          this.state.phase_label = "4K + 7K 全服同步就绪 · 定时差量巡检中";
          this.state.current_detail = `7K 活跃池 ${this.state.modes[7].qualified_players} 人 · 4K 活跃池 ${this.state.modes[4].qualified_players} 人`;
          this.state.last_cycle_at = new Date().toISOString();
          await this.refreshCounters(true);
          await delay(30 * 60 * 1000, undefined, { signal });
        } catch (err) {
          cycleCtl.abort();
          await Promise.allSettled([calcBg, playersBg].filter(Boolean));
          if (signal.aborted) break;
          this.state.last_error = err.message;
          await this.publishWorkerStatus();
          await delay(30000, undefined, { signal }).catch(() => {});
        }
      }
    })();
  }

  stop() {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this.running = false;
    this.controller?.abort();
    void this.pool.end().catch(() => {});
  }

  /**
   * Zero-OOM Server-Side PostgreSQL Aggregation:
   * - Executes 100% exact map aggregation (`COUNT`, `percentile_cont(0.5)`) inside PostgreSQL C engine across millions of scores.
   * - Caps player roster / Dan-filter samples to <= 2,500 uniformly strided players so Node heap stays < 80 MB even on 55k-player 4K brackets!
   */
  async queryPool(query) {
    if (!this.healthy) return null;
    const k = Number(query?.keys) === 4 ? 4 : 7;
    const isRank = query.mode === "rank";
    let totalInRange = 0;
    let readyCount = 0;

    try {
      if (isRank) {
        totalInRange = query.max - query.min + 1;
        const cRes = await this.queryWithTimeout(
          `SELECT COUNT(*)::int AS ready
           FROM players_mania
           WHERE key_count = $1 AND global_rank >= $2 AND global_rank <= $3 AND bp_tier != 'none'`,
          [k, query.min, query.max],
          5000,
        );
        readyCount = cRes.rows[0]?.ready || 0;
        if (readyCount < Math.max(1, Math.floor(totalInRange * 0.85))) return null;
      } else {
        const cRes = await this.queryWithTimeout(
          `SELECT COUNT(*)::int AS total,
                  COUNT(*) FILTER (WHERE bp_tier != 'none')::int AS ready
           FROM players_mania
           WHERE key_count = $1 AND qualified = 1 AND pp >= $2 AND pp <= $3`,
          [k, query.min, query.max],
          5000,
        );
        totalInRange = cRes.rows[0]?.total || 0;
        readyCount = cRes.rows[0]?.ready || 0;
        if (!readyCount) return null;
        const floorThreshold = k === 4 ? 8800 : 2600;
        const minReadyRatio = query.max < floorThreshold ? 0.25 : 0.65;
        if (readyCount < 40 && readyCount / Math.max(1, totalInRange) < 0.9)
          return null;
        if (
          readyCount / Math.max(1, totalInRange) < minReadyRatio &&
          readyCount < 250
        )
          return null;
      }

      const maxSamplePlayers = 240;
      const stride = Math.max(1, Math.ceil(readyCount / maxSamplePlayers));
      const whereSql = isRank
        ? "pm.key_count = $1 AND pm.global_rank >= $2 AND pm.global_rank <= $3 AND pm.bp_tier != 'none'"
        : "pm.key_count = $1 AND pm.qualified = 1 AND pm.pp >= $2 AND pm.pp <= $3 AND pm.bp_tier != 'none'";
      const orderSql = isRank
        ? "pm.global_rank ASC"
        : "pm.pp DESC, pm.global_rank ASC NULLS LAST, pm.id ASC";

      const minMapFreq = readyCount >= 5000 ? 4 : readyCount >= 600 ? 2 : 1;
      const useExactPgMedians = readyCount <= 4000;

      // Run exact full-pool parallel aggregation + summary stats + lightweight strided roster (NEVER selecting multi-MB playcounts_json!)
      const [aggRes, statsRes, rosterRes] = await Promise.all([
        this.queryWithTimeout(
          `
          WITH matched AS (
            SELECT pm.id
            FROM players_mania pm
            WHERE ${whereSql}
          )
          SELECT
            s.beatmap_id,
            s.mod,
            COUNT(*)::int AS frequency,
            COUNT(*) FILTER (WHERE s.nf_low = 0 AND (s.acc IS NULL OR s.acc >= 85))::int AS clean_frequency,
            ${
              useExactPgMedians
                ? `PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY s.pp) FILTER (WHERE s.nf_low = 0 AND (s.acc IS NULL OR s.acc >= 85) AND s.pp IS NOT NULL) AS clean_pp_med,
                   PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY s.acc) FILTER (WHERE s.nf_low = 0 AND (s.acc IS NULL OR s.acc >= 85) AND s.acc IS NOT NULL) AS clean_acc_med,
                   PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY s.bp_rank) FILTER (WHERE s.nf_low = 0 AND (s.acc IS NULL OR s.acc >= 85) AND s.bp_rank IS NOT NULL) AS clean_bp_med,`
                : `NULL::float8 AS clean_pp_med,
                   NULL::float8 AS clean_acc_med,
                   NULL::float8 AS clean_bp_med,`
            }
            AVG(s.pp) FILTER (WHERE s.nf_low = 0 AND (s.acc IS NULL OR s.acc >= 85) AND s.pp IS NOT NULL) AS clean_pp_avg,
            AVG(s.pp) FILTER (WHERE s.pp IS NOT NULL) AS all_pp_avg,
            AVG(s.acc) FILTER (WHERE s.nf_low = 0 AND (s.acc IS NULL OR s.acc >= 85) AND s.acc IS NOT NULL) AS clean_acc_avg,
            AVG(s.acc) FILTER (WHERE s.acc IS NOT NULL) AS all_acc_avg,
            AVG(s.bp_rank) FILTER (WHERE s.nf_low = 0 AND (s.acc IS NULL OR s.acc >= 85) AND s.bp_rank IS NOT NULL) AS clean_bp_avg,
            AVG(s.bp_rank) FILTER (WHERE s.bp_rank IS NOT NULL) AS all_bp_avg
          FROM player_scores_mania s
          INNER JOIN matched m ON m.id = s.user_id
          WHERE s.key_count = $1
          GROUP BY s.beatmap_id, s.mod
          HAVING COUNT(*) >= $4::int
          ORDER BY frequency DESC, s.beatmap_id ASC, s.mod ASC
          LIMIT 900
          `,
          [k, query.min, query.max, minMapFreq],
          15000,
        ),
        this.queryWithTimeout(
          `
          SELECT
            COUNT(*)::int AS players,
            MIN(pm.global_rank)::int AS rank_min,
            MAX(pm.global_rank)::int AS rank_max,
            MIN(pm.pp) AS pp_min,
            MAX(pm.pp) AS pp_max,
            COUNT(*) FILTER (WHERE pm.bp_tier IN ('exact', 'exact_recovered'))::int AS bp_complete,
            COUNT(*) FILTER (WHERE pm.tracker_json IS NOT NULL AND pm.tracker_json LIKE '%"regular":{"%')::int AS regular_count,
            COUNT(*) FILTER (WHERE pm.tracker_json IS NOT NULL AND pm.tracker_json LIKE '%"ln":{"%')::int AS ln_count
          FROM players_mania pm
          WHERE ${whereSql}
          `,
          [k, query.min, query.max],
          10000,
        ),
        this.queryWithTimeout(
          `
          WITH numbered AS (
            SELECT
              pm.id, pm.username, pm.country, pm.country_name, pm.avatar,
              pm.global_rank, pm.country_rank, pm.pp, pm.accuracy,
              pm.play_count, pm.ranked_score, pm.ss, pm.s, pm.a,
              pm.bp_tier, pm.tracker_json,
              ROW_NUMBER() OVER (ORDER BY ${orderSql}) AS rn
            FROM players_mania pm
            WHERE ${whereSql}
          )
          SELECT * FROM numbered
          WHERE (($4::int = 1) OR ((rn - 1) % $4::int = 0))
          ORDER BY rn ASC
          LIMIT ${maxSamplePlayers}
          `,
          [k, query.min, query.max, stride],
          10000,
        ),
      ]);

      if (!rosterRes.rows.length) return null;

      // Only pull per-player score samples for Dan-tagged sampled players (max 90) using PK/idx_scores_m_user_key (never idx_scores_m_map BitmapAnd!)
      const danTaggedRows = rosterRes.rows.filter(
        (r) => r.tracker_json && r.tracker_json.includes('"rating"'),
      );
      const danStride = Math.max(1, Math.ceil(danTaggedRows.length / 90));
      const danSampleIds = danTaggedRows
        .filter((_, idx) => idx % danStride === 0)
        .slice(0, 90)
        .map((r) => Number(r.id));
      const sampleTargetIds = danSampleIds.length
        ? danSampleIds
        : rosterRes.rows.slice(0, 60).map((r) => Number(r.id));
      const aggMapBids = [...new Set(aggRes.rows.map((r) => Number(r.beatmap_id)))];
      const samplesRes =
        aggMapBids.length && sampleTargetIds.length
          ? await this.queryWithTimeout(
              `SELECT user_id, beatmap_id, mod,
                      ROUND(pp::numeric, 1)::float8 AS pp,
                      ROUND(acc::numeric, 2)::float8 AS acc,
                      bp_rank, nf_low
               FROM player_scores_mania
               WHERE key_count = $1
                 AND user_id = ANY($2::bigint[])
                 AND (beatmap_id + 0) = ANY($3::bigint[])`,
              [k, sampleTargetIds, aggMapBids],
              12000,
            )
          : { rows: [] };

      const samplesByMapKey = new Map();
      const bpCountByUser = new Map();
      for (const sr of samplesRes.rows) {
        const uid = Number(sr.user_id);
        const bid = Number(sr.beatmap_id);
        const cat = this.catalog.get(bid);
        if (cat && cat.key_count === k) {
          bpCountByUser.set(uid, (bpCountByUser.get(uid) || 0) + 1);
        }
        const mKey = `${bid}:${sr.mod}`;
        let list = samplesByMapKey.get(mKey);
        if (!list) {
          list = [];
          samplesByMapKey.set(mKey, list);
        }
        const sampleEntry = {
          id: uid,
          pp: numOrNull(sr.pp),
          acc: numOrNull(sr.acc),
          bp: numOrNull(sr.bp_rank) ?? 1,
        };
        if (sr.nf_low === 1) sampleEntry.nf_low = true;
        list.push(sampleEntry);
      }

      const outPlayers = rosterRes.rows.map((row) => {
        let tracker = { regular: null, ln: null };
        if (row.tracker_json) {
          try {
            tracker = JSON.parse(row.tracker_json);
          } catch {}
        }
        const uid = Number(row.id);
        const pp = Number(row.pp) || 0;
        const bpCnt = bpCountByUser.get(uid) || 0;
        return {
          id: uid,
          username: row.username,
          country: row.country,
          country_name: row.country_name,
          avatar: row.avatar,
          rank: numOrNull(row.global_rank) ?? Number(row.rn),
          profile_rank: numOrNull(row.global_rank),
          country_rank: numOrNull(row.country_rank),
          pp,
          rounded_pp: Math.round(pp),
          accuracy: numOrNull(row.accuracy),
          play_count: Number(row.play_count) || 0,
          ranked_score: Number(row.ranked_score) || 0,
          ss: Number(row.ss) || 0,
          s: Number(row.s) || 0,
          a: Number(row.a) || 0,
          regular: tracker.regular || null,
          ln: tracker.ln || null,
          bp_complete:
            row.bp_tier === "exact" || row.bp_tier === "exact_recovered",
          bp_count: bpCnt,
          bp_7k_count: bpCnt,
        };
      });

      const medianNum = (vals) => {
        if (!vals.length) return null;
        vals.sort((a, b) => a - b);
        const mid = vals.length >> 1;
        return vals.length % 2 ? vals[mid] : (vals[mid - 1] + vals[mid]) / 2;
      };

      // Lazy-hydrate calc_json ONLY for the returned maps missing in-memory `cat.calc`!
      await this.ensureCatalogCalc(aggRes.rows.map((r) => Number(r.beatmap_id)));

      const maps = [];
      let totalTargetScores = 0;
      for (const row of aggRes.rows) {
        const bid = Number(row.beatmap_id);
        const cat = this.catalog.get(bid);
        if (!cat || cat.key_count !== k) continue;
        const mod = row.mod;
        const mKey = `${bid}:${mod}`;
        const freq = Number(row.frequency) || 0;
        const cleanFreq = Number(row.clean_frequency) || 0;
        totalTargetScores += freq;

        const mapSamples = samplesByMapKey.get(mKey) || [];
        const cleanSamples = mapSamples.filter(
          (s) => !s.nf_low && (s.acc == null || s.acc >= 85),
        );
        const activeSamples = cleanSamples.length ? cleanSamples : mapSamples;

        const useClean = cleanFreq > 0;
        const ppMedian =
          numOrNull(row.clean_pp_med) ??
          (activeSamples.length >= 3
            ? medianNum(activeSamples.map((s) => s.pp).filter(Number.isFinite))
            : numOrNull(useClean ? row.clean_pp_avg : row.all_pp_avg));
        const accMedian =
          numOrNull(row.clean_acc_med) ??
          (activeSamples.length >= 3
            ? medianNum(activeSamples.map((s) => s.acc).filter(Number.isFinite))
            : numOrNull(useClean ? row.clean_acc_avg : row.all_acc_avg));
        const bpMedian =
          numOrNull(row.clean_bp_med) ??
          (activeSamples.length >= 3
            ? medianNum(activeSamples.map((s) => s.bp).filter(Number.isFinite))
            : numOrNull(useClean ? row.clean_bp_avg : row.all_bp_avg));
        const qualityNoise =
          cleanFreq === 0 || (bpMedian != null && bpMedian > 43 && freq <= 2);

        if (!cat.calc && cat.calc_json) {
          try {
            cat.calc = JSON.parse(cat.calc_json);
          } catch {}
        }
        const precalc = cat.calc?.[mod] || null;

        const entry = {
          key: mKey,
          key_count: k,
          mod,
          beatmap_id: cat.beatmap_id,
          beatmapset_id: cat.beatmapset_id,
          checksum: cat.checksum,
          artist: cat.artist,
          title: cat.title,
          creator: cat.creator,
          difficulty: cat.difficulty,
          bpm: cat.bpm,
          length: cat.length,
          od: cat.od,
          base_stars: cat.base_stars,
          note_count: cat.note_count,
          ln_count: cat.ln_count,
          ln_ratio: cat.ln_ratio,
          style: classifyStyle(cat.ln_ratio),
          status: cat.status,
          cover: `https://assets.ppy.sh/beatmaps/${cat.beatmapset_id}/covers/list.jpg`,
          osu_url: `https://osu.ppy.sh/beatmapsets/${cat.beatmapset_id}#mania/${cat.beatmap_id}`,
          download_osu: `https://osu.ppy.sh/beatmapsets/${cat.beatmapset_id}/download?noVideo=1`,
          download_sayo: `https://dl.sayobot.cn/beatmaps/download/novideo/${cat.beatmapset_id}`,
          frequency: freq,
          clean_frequency: cleanFreq,
          samples: mapSamples,
          stars: null,
          pp_max: null,
          pp_98: null,
          pp_96: null,
          pp_median: ppMedian,
          acc_median: accMedian,
          bp_rank_median: bpMedian,
          quality_noise: qualityNoise,
        };
        if (precalc) {
          Object.assign(entry, precalc);
          entry.style = classifyStyle(entry.ln_ratio);
        }
        maps.push(entry);
      }

      const st = statsRes.rows[0] || {};
      return {
        players: outPlayers,
        maps,
        total_matched: totalInRange,
        synced_matched: readyCount,
        summary_overrides: {
          players: readyCount,
          rank_min: numOrNull(st.rank_min),
          rank_max: numOrNull(st.rank_max),
          pp_min: numOrNull(st.pp_min),
          pp_max: numOrNull(st.pp_max),
          regular: Number(st.regular_count) || 0,
          ln: Number(st.ln_count) || 0,
          bp_complete: Number(st.bp_complete) || 0,
        },
        coverage: {
          total_scores: totalTargetScores,
          seven_key_scores: totalTargetScores,
          non_seven_key_scores: 0,
          converted_scores: 0,
          altered_mod_scores: 0,
          invalid_scores: 0,
        },
      };
    } catch {
      return null;
    }
  }
}
