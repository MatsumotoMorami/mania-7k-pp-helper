import { createClient } from "@redis/client";
import { gzip as gzipCb, gunzip as gunzipCb } from "node:zlib";
import { promisify } from "node:util";

const gzipAsync = promisify(gzipCb);
const gunzipAsync = promisify(gunzipCb);

function isAllowedRedisHost(hostname) {
  if (["localhost", "127.0.0.1", "[::1]", "::1", "redis", "ppy-helper-redis"].includes(hostname)) {
    return true;
  }
  if (/^10\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(hostname)) return true;
  if (/^192\.168\.\d{1,3}\.\d{1,3}$/.test(hostname)) return true;
  if (/^172\.(1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3}$/.test(hostname)) return true;
  return false;
}

// Redis supports loopback, private ZeroTier/LAN subnets, and internal Docker networks.
export class RedisCache {
  constructor(url) {
    const parsed = new URL(url);
    if (
      !["redis:", "rediss:"].includes(parsed.protocol) ||
      !isAllowedRedisHost(parsed.hostname)
    )
      throw new Error("The optional Redis cache must use a loopback address.");
    this.status = "connecting";
    this.closed = false;
    this.client = createClient({
      url,
      disableOfflineQueue: true,
      socket: {
        connectTimeout: 2500,
        keepAlive: 5000,
        reconnectStrategy: (retries) => {
          if (this.closed) return false;
          this.status = "reconnecting";
          return Math.min(250 + retries * 250, 3000);
        },
      },
    });
    this.client.on("ready", () => {
      this.status = "ready";
    });
    this.client.on("end", () => {
      if (!this.closed) this.status = "unavailable";
    });
    this.client.on("error", () => {
      if (!this.client.isReady) this.status = "unavailable";
    });
  }
  async connect() {
    try {
      await this.client.connect();
      this.status = "ready";
    } catch {
      this.status = "unavailable";
    }
  }
  async command(operation, timeoutMs = 2500) {
    if (!this.client.isReady) return null;
    let timer;
    try {
      const res = await Promise.race([
        operation(),
        new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error("Redis timeout")), timeoutMs);
        }),
      ]);
      this.status = "ready";
      return res;
    } catch {
      if (!this.client.isReady) this.status = "unavailable";
      return null;
    } finally {
      clearTimeout(timer);
    }
  }
  async get(key) {
    let text = await this.command(
      () => this.client.get(`mania7k:v1:${key}`),
      3500,
    );
    if (!text) return null;
    try {
      if (text.startsWith("gz:")) {
        const buf = await gunzipAsync(Buffer.from(text.slice(3), "base64"));
        text = buf.toString("utf8");
      }
      return JSON.parse(text);
    } catch {
      return null;
    }
  }
  async set(key, value, ttlSec = 86400) {
    let payload = JSON.stringify(value);
    if (payload.length > 1024) {
      try {
        const gz = await gzipAsync(Buffer.from(payload), { level: 1 });
        payload = "gz:" + gz.toString("base64");
      } catch {}
    }
    await this.command(
      () =>
        this.client.set(`mania7k:v1:${key}`, payload, {
          EX: ttlSec,
        }),
      3500,
    );
  }
  close() {
    this.closed = true;
    this.status = "closed";
    if (this.client.isOpen) this.client.destroy();
  }
}
