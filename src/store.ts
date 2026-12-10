import { Mutex } from "./locks.js";
import type { Replica, ReplicaValue } from "./replica.js";

export interface ReplicaStatus {
  health: "match" | "missing" | "differs" | "unreadable" | "unknown";
  version: number | null;
  token: string | null;
  writtenAt: string | null;
}

export interface CatalogEntry {
  version: number;
  token: string;
  writtenAt: string;
  body: string;
}

export interface WriteAck {
  version: number;
  token: string;
  writtenAt: string;
  /** What each replica returned when read back after the write. */
  readback: { A: ReplicaValue; B: ReplicaValue };
}

/**
 * Two replicas plus the authoritative catalog.
 *
 * Catalog = the latest *acknowledged* write per key (version, token, body).
 * A foreground write takes the per-key lock, writes both replicas, reads both
 * back, and only then records the catalog entry and returns.
 *
 * The patrol takes the same per-key lock for its verify/repair step, so a
 * repair can never interleave with a client overwrite. The catalog entry, when
 * present, is the repair target, which makes "repaired content == latest
 * successful write" true by construction.
 */
export class ObjectStore {
  private readonly keyLocks = new Map<string, Mutex>();
  private readonly catalog = new Map<string, CatalogEntry>();
  private readonly statusCache = new Map<string, [ReplicaStatus, ReplicaStatus]>();
  /**
   * Serializes foreground mutations (write/delete) against an online disk
   * swap. A swap takes the same gate, so it drains any in-flight foreground
   * write before it cuts over: a write can never straddle the old and new
   * directory and leave the two replicas with different tokens.
   */
  private readonly storageGate = new Mutex();

  constructor(
    readonly replicaA: Replica,
    readonly replicaB: Replica,
  ) {}

  keys(): string[] {
    return [...this.catalog.keys()].sort();
  }

  latest(key: string): CatalogEntry | undefined {
    return this.catalog.get(key);
  }

  /** Run a foreground write/delete that touches both replicas. */
  runForegroundMutation<T>(fn: () => Promise<T>): Promise<T> {
    return this.storageGate.runExclusive(fn);
  }

  /** Run an online disk swap, draining in-flight foreground mutations first. */
  runStorageSwap<T>(fn: () => Promise<T>): Promise<T> {
    return this.storageGate.runExclusive(fn);
  }

  cachedStatus(key: string): [ReplicaStatus, ReplicaStatus] {
    const cached = this.statusCache.get(key);
    if (cached) return cached;
    const unknown: ReplicaStatus = {
      health: "unknown",
      version: null,
      token: null,
      writtenAt: null,
    };
    return [{ ...unknown }, { ...unknown }];
  }

  cacheStatus(key: string, a: ReplicaStatus, b: ReplicaStatus): void {
    this.statusCache.set(key, [a, b]);
  }

  /** Drop cached replica health without touching the authoritative catalog. */
  invalidateStatus(key: string): void {
    this.statusCache.delete(key);
  }

  /** Record the latest acknowledged value (caller holds the key lock). */
  setLatest(key: string, value: ReplicaValue): void {
    this.catalog.set(key, {
      version: value.version,
      token: value.token,
      writtenAt: value.writtenAt,
      body: value.body,
    });
  }

  forget(key: string): void {
    this.catalog.delete(key);
    this.statusCache.delete(key);
  }

  async withKey<T>(key: string, fn: () => Promise<T>): Promise<T> {
    let lock = this.keyLocks.get(key);
    if (!lock) {
      lock = new Mutex();
      this.keyLocks.set(key, lock);
    }
    return lock.runExclusive(fn);
  }

  /**
   * Foreground write. Resolves only after both replicas hold the new token and
   * a read-back has confirmed it. Caller must hold the key lock.
   */
  async writeBothLocked(key: string, body: string): Promise<WriteAck> {
    const prev = this.catalog.get(key);
    const version = (prev?.version ?? 0) + 1;
    const token = randomToken();
    const writtenAt = new Date().toISOString();
    const value: ReplicaValue = { version, token, writtenAt, body };

    const a = await this.writeAndConfirm(this.replicaA, key, value);
    if (!a) throw new Error("replica A did not confirm the write");
    const b = await this.writeAndConfirm(this.replicaB, key, value);
    if (!b) throw new Error("replica B did not confirm the write");

    this.setLatest(key, value);
    const match: ReplicaStatus = {
      health: "match",
      version,
      token,
      writtenAt,
    };
    this.cacheStatus(key, { ...match }, { ...match });
    return { version, token, writtenAt, readback: { A: a, B: b } };
  }

  private async writeAndConfirm(
    replica: Replica,
    key: string,
    value: ReplicaValue,
  ): Promise<ReplicaValue | null> {
    try {
      await replica.write(key, value, "foreground");
      const check = await replica.readDirect(key, "foreground");
      return check.parsed?.token === value.token ? check.parsed : null;
    } catch {
      return null;
    }
  }
}

function randomToken(): string {
  const bytes = new Uint8Array(12);
  globalThis.crypto.getRandomValues(bytes);
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}
