import { DatabaseSync } from "node:sqlite";
import pg from "pg";
import path from "node:path";

const { Client } = pg;

const sqlitePath =
  process.argv[2] || path.resolve(process.cwd(), "data/global-index.sqlite");
const postgresUrl = process.argv[3] || process.env.PPY_POSTGRES_URL;

if (!postgresUrl) {
  console.error("Usage: node tools/migrate-sqlite-to-pg.mjs <sqlite-path> <postgres-url>");
  process.exit(1);
}

console.log(`[migrate] Opening SQLite source: ${sqlitePath}`);
const sqlite = new DatabaseSync(sqlitePath, { readOnly: true });
const client = new Client({ connectionString: postgresUrl });
await client.connect();
console.log("[migrate] Connected to PostgreSQL target.");

await client.query(`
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
`);

// 1. Migrate meta
const metaRows = sqlite.prepare("SELECT key, value FROM meta").all();
for (const r of metaRows) {
  await client.query(
    `INSERT INTO meta (key, value) VALUES ($1, $2)
     ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
    [r.key, String(r.value)],
  );
}
console.log(`[migrate] meta: ${metaRows.length} rows migrated.`);

// 2. Migrate catalog_mania in batches of 2,000
let catCount = 0;
let catBatch = [];
const flushCatalog = async (batch) => {
  if (!batch.length) return;
  await client.query(
    `
    INSERT INTO catalog_mania (
      beatmap_id, key_count, beatmapset_id, checksum, status,
      artist, title, creator, difficulty, bpm, length,
      od, base_stars, note_count, ln_count, ln_ratio,
      nm_stars, nm_pp_max, dt_stars, dt_pp_max, ht_stars, ht_pp_max,
      upper_bound_pp, calc_json, updated_at
    )
    SELECT * FROM UNNEST(
      $1::bigint[], $2::smallint[], $3::bigint[], $4::text[], $5::text[],
      $6::text[], $7::text[], $8::text[], $9::text[], $10::float8[], $11::int[],
      $12::float8[], $13::float8[], $14::int[], $15::int[], $16::float8[],
      $17::float8[], $18::float8[], $19::float8[], $20::float8[], $21::float8[], $22::float8[],
      $23::float8[], $24::text[], $25::bigint[]
    )
    ON CONFLICT (beatmap_id) DO UPDATE SET
      key_count = EXCLUDED.key_count,
      beatmapset_id = EXCLUDED.beatmapset_id,
      checksum = EXCLUDED.checksum,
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
      nm_stars = COALESCE(EXCLUDED.nm_stars, catalog_mania.nm_stars),
      nm_pp_max = COALESCE(EXCLUDED.nm_pp_max, catalog_mania.nm_pp_max),
      dt_stars = COALESCE(EXCLUDED.dt_stars, catalog_mania.dt_stars),
      dt_pp_max = COALESCE(EXCLUDED.dt_pp_max, catalog_mania.dt_pp_max),
      ht_stars = COALESCE(EXCLUDED.ht_stars, catalog_mania.ht_stars),
      ht_pp_max = COALESCE(EXCLUDED.ht_pp_max, catalog_mania.ht_pp_max),
      upper_bound_pp = EXCLUDED.upper_bound_pp,
      calc_json = COALESCE(EXCLUDED.calc_json, catalog_mania.calc_json),
      updated_at = GREATEST(EXCLUDED.updated_at, catalog_mania.updated_at)
    `,
    [
      batch.map((r) => r.beatmap_id),
      batch.map((r) => r.key_count),
      batch.map((r) => r.beatmapset_id),
      batch.map((r) => r.checksum || ""),
      batch.map((r) => r.status),
      batch.map((r) => r.artist),
      batch.map((r) => r.title),
      batch.map((r) => r.creator),
      batch.map((r) => r.difficulty),
      batch.map((r) => r.bpm || 0),
      batch.map((r) => r.length || 0),
      batch.map((r) => r.od),
      batch.map((r) => r.base_stars),
      batch.map((r) => r.note_count),
      batch.map((r) => r.ln_count),
      batch.map((r) => r.ln_ratio),
      batch.map((r) => r.nm_stars),
      batch.map((r) => r.nm_pp_max),
      batch.map((r) => r.dt_stars),
      batch.map((r) => r.dt_pp_max),
      batch.map((r) => r.ht_stars),
      batch.map((r) => r.ht_pp_max),
      batch.map((r) => r.upper_bound_pp ?? 99999),
      batch.map((r) => r.calc_json),
      batch.map((r) => r.updated_at || Date.now()),
    ],
  );
};

for (const row of sqlite.prepare("SELECT * FROM catalog_mania").iterate()) {
  catBatch.push(row);
  catCount++;
  if (catBatch.length >= 1500) {
    await flushCatalog(catBatch);
    catBatch = [];
  }
}
await flushCatalog(catBatch);
console.log(`[migrate] catalog_mania: ${catCount} rows migrated.`);

// 3. Migrate players_mania in batches of 5,000
let playerCount = 0;
let playerBatch = [];
const flushPlayers = async (batch) => {
  if (!batch.length) return;
  await client.query(
    `
    INSERT INTO players_mania (
      id, key_count, username, country, country_name, avatar,
      global_rank, country_rank, pp, accuracy, ranked_score, play_count,
      ss, s, a, last_visit, is_active, qualified,
      bp_synced_at, bp_tier, bp_truncated, needs_bp_sync,
      tracker_json, tracker_synced_at, needs_tracker_sync,
      playcounts_json, updated_at
    )
    SELECT * FROM UNNEST(
      $1::bigint[], $2::smallint[], $3::text[], $4::text[], $5::text[], $6::text[],
      $7::int[], $8::int[], $9::float8[], $10::float8[], $11::bigint[], $12::int[],
      $13::int[], $14::int[], $15::int[], $16::text[], $17::smallint[], $18::smallint[],
      $19::bigint[], $20::text[], $21::smallint[], $22::smallint[],
      $23::text[], $24::bigint[], $25::smallint[],
      $26::text[], $27::bigint[]
    )
    ON CONFLICT (id, key_count) DO UPDATE SET
      username = EXCLUDED.username,
      country = EXCLUDED.country,
      country_name = EXCLUDED.country_name,
      avatar = EXCLUDED.avatar,
      global_rank = EXCLUDED.global_rank,
      country_rank = EXCLUDED.country_rank,
      pp = EXCLUDED.pp,
      accuracy = EXCLUDED.accuracy,
      ranked_score = EXCLUDED.ranked_score,
      play_count = EXCLUDED.play_count,
      ss = EXCLUDED.ss,
      s = EXCLUDED.s,
      a = EXCLUDED.a,
      last_visit = EXCLUDED.last_visit,
      is_active = EXCLUDED.is_active,
      qualified = EXCLUDED.qualified,
      bp_synced_at = GREATEST(EXCLUDED.bp_synced_at, players_mania.bp_synced_at),
      bp_tier = CASE WHEN EXCLUDED.bp_tier != 'none' THEN EXCLUDED.bp_tier ELSE players_mania.bp_tier END,
      bp_truncated = EXCLUDED.bp_truncated,
      needs_bp_sync = EXCLUDED.needs_bp_sync,
      tracker_json = COALESCE(EXCLUDED.tracker_json, players_mania.tracker_json),
      tracker_synced_at = GREATEST(EXCLUDED.tracker_synced_at, players_mania.tracker_synced_at),
      needs_tracker_sync = EXCLUDED.needs_tracker_sync,
      playcounts_json = COALESCE(EXCLUDED.playcounts_json, players_mania.playcounts_json),
      updated_at = GREATEST(EXCLUDED.updated_at, players_mania.updated_at)
    `,
    [
      batch.map((r) => r.id),
      batch.map((r) => r.key_count),
      batch.map((r) => r.username),
      batch.map((r) => r.country || ""),
      batch.map((r) => r.country_name || ""),
      batch.map((r) => r.avatar || ""),
      batch.map((r) => r.global_rank),
      batch.map((r) => r.country_rank),
      batch.map((r) => r.pp || 0),
      batch.map((r) => r.accuracy),
      batch.map((r) => r.ranked_score || 0),
      batch.map((r) => r.play_count || 0),
      batch.map((r) => r.ss || 0),
      batch.map((r) => r.s || 0),
      batch.map((r) => r.a || 0),
      batch.map((r) => r.last_visit),
      batch.map((r) => r.is_active ?? 1),
      batch.map((r) => r.qualified ?? 0),
      batch.map((r) => r.bp_synced_at || 0),
      batch.map((r) => r.bp_tier || "none"),
      batch.map((r) => r.bp_truncated || 0),
      batch.map((r) => r.needs_bp_sync ?? 1),
      batch.map((r) => r.tracker_json),
      batch.map((r) => r.tracker_synced_at || 0),
      batch.map((r) => r.needs_tracker_sync ?? 1),
      batch.map((r) => r.playcounts_json),
      batch.map((r) => r.updated_at || Date.now()),
    ],
  );
};

for (const row of sqlite.prepare("SELECT * FROM players_mania").iterate()) {
  playerBatch.push(row);
  playerCount++;
  if (playerBatch.length >= 5000) {
    await flushPlayers(playerBatch);
    playerBatch = [];
    if (playerCount % 50000 === 0) {
      console.log(`[migrate] players_mania progress: ${playerCount}...`);
    }
  }
}
await flushPlayers(playerBatch);
console.log(`[migrate] players_mania: ${playerCount} rows migrated.`);

// 4. Stream player_scores_mania in batches of 25,000
let scoreCount = 0;
let scoreBatch = [];
const t0 = Date.now();
const flushScores = async (batch) => {
  if (!batch.length) return;
  await client.query(
    `
    INSERT INTO player_scores_mania (
      user_id, key_count, beatmap_id, mod, pp, acc, bp_rank, nf_low, client, source
    )
    SELECT * FROM UNNEST(
      $1::bigint[], $2::smallint[], $3::bigint[], $4::text[],
      $5::float8[], $6::float8[], $7::smallint[], $8::smallint[],
      $9::text[], $10::text[]
    )
    ON CONFLICT (user_id, key_count, beatmap_id, mod) DO UPDATE SET
      pp = EXCLUDED.pp,
      acc = EXCLUDED.acc,
      bp_rank = EXCLUDED.bp_rank,
      nf_low = EXCLUDED.nf_low,
      client = COALESCE(EXCLUDED.client, player_scores_mania.client),
      source = COALESCE(EXCLUDED.source, player_scores_mania.source)
    `,
    [
      batch.map((r) => r.user_id),
      batch.map((r) => r.key_count),
      batch.map((r) => r.beatmap_id),
      batch.map((r) => r.mod),
      batch.map((r) => r.pp),
      batch.map((r) => r.acc),
      batch.map((r) => r.bp_rank),
      batch.map((r) => r.nf_low || 0),
      batch.map((r) => r.client),
      batch.map((r) => r.source),
    ],
  );
};

for (const row of sqlite.prepare("SELECT * FROM player_scores_mania").iterate()) {
  scoreBatch.push(row);
  scoreCount++;
  if (scoreBatch.length >= 25000) {
    await flushScores(scoreBatch);
    scoreBatch = [];
    if (scoreCount % 500000 === 0) {
      const elapsed = ((Date.now() - t0) / 1000).toFixed(1);
      console.log(`[migrate] player_scores_mania progress: ${scoreCount} rows (${elapsed}s)...`);
    }
  }
}
await flushScores(scoreBatch);
console.log(`[migrate] player_scores_mania: ${scoreCount} rows migrated in ${((Date.now() - t0) / 1000).toFixed(1)}s.`);

console.log("[migrate] Building/verifying indexes & running ANALYZE...");
await client.query(`
  CREATE INDEX IF NOT EXISTS idx_catalog_keys ON catalog_mania(key_count);
  CREATE INDEX IF NOT EXISTS idx_catalog_updated ON catalog_mania(updated_at);
  CREATE INDEX IF NOT EXISTS idx_players_m_pp ON players_mania(key_count, qualified, pp);
  CREATE INDEX IF NOT EXISTS idx_players_m_rank ON players_mania(key_count, global_rank);
  CREATE INDEX IF NOT EXISTS idx_players_m_sync ON players_mania(needs_bp_sync, bp_truncated, qualified, key_count);
  CREATE INDEX IF NOT EXISTS idx_players_m_tracker ON players_mania(needs_tracker_sync, qualified, id);
  CREATE INDEX IF NOT EXISTS idx_scores_m_map ON player_scores_mania(key_count, beatmap_id, mod);
  CREATE INDEX IF NOT EXISTS idx_scores_m_user_key ON player_scores_mania(key_count, user_id);
  ANALYZE catalog_mania;
  ANALYZE players_mania;
  ANALYZE player_scores_mania;
`);

await client.end();
sqlite.close();
console.log("[migrate] ALL DONE SUCCESSFULLY.");
