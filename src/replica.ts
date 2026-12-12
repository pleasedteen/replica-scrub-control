import { mkdir, readFile, readdir, writeFile, rename, rm } from "node:fs/promises";
import { join } from "node:path";
import type { Origin, ReplicaMetrics } from "./metrics.js";

export type ReplicaId = "A" | "B";

export interface ReplicaValue {
  /** Monotonic per key, assigned by the store under the key lock. */
  version: number;
  /** Unique per acknowledged write. */
  token: string;
  writtenAt: string;
  body: string;
}

export interface ReplicaReadResult {
  exists: boolean;
  parsed: ReplicaValue | null;
  /** File exists but cannot be parsed as a valid value. */
  corrupt: boolean;
  /** Artificial media latency actually applied, in ms. */
  delayMs: number;
  /** Wall-clock start of the read (ms since epoch). */
  startedAt: number;
  /** True when the op was refused because the patrol guard was closed. */
  skipped: boolean;
}

export interface ReadOptions {
  origin: Origin;
  /**
   * When false, artificial delays are ignored. Used for short verification
   * reads the patrol performs while holding the per-key lock.
   */
  inject?: boolean;
}

/** Thrown when a patrol write is refused because a pause was acknowledged. */
export class PatrolHaltedError extends Error {
  constructor() {
    super("patrol is paused; medium mutation refused");
    this.name = "PatrolHaltedError";
  }
}

interface InjectedDelay {
  key: string;
  ms: number;
  origin: Origin;
  remaining: number;
}

/**
 * One replica = one directory, one file per key. Every call is a real
 * asynchronous file operation, so a slow medium shows up as an in-flight
 * operation an operator can observe.
 *
 * Patrol guard: every patrol-origin operation passes a synchronous predicate
 * immediately before it starts. If the predicate is closed (pause requested),
 * a read returns `skipped` and a write throws `PatrolHaltedError`. Because the
 * check and the start are in the same synchronous turn, no patrol operation
 * can begin after the pause flag is set. Patrol writes are also counted
 * synchronously so a pause acknowledgement can wait for them to drain.
 */
export class Replica {
  private readonly injected: InjectedDelay[] = [];
  private patrolGuard: (() => boolean) | null = null;
  private patrolWritesPending = 0;

  constructor(
    readonly id: ReplicaId,
    private readonly dir: string,
    private readonly metrics: ReplicaMetrics,
  ) {}

  async init(): Promise<void> {
    await mkdir(this.dir, { recursive: true });
  }

  /** Installed by the patrol. Returns false when patrol work must halt. */
  setPatrolGuard(guard: () => boolean): void {
    this.patrolGuard = guard;
  }

  /** Patrol-origin writes currently between start and completion. */
  get pendingPatrolWrites(): number {
    return this.patrolWritesPending;
  }

  private guardOpen(): boolean {
    return this.patrolGuard === null || this.patrolGuard();
  }

  /** Delay the next matching read(s). Used by the drill to simulate a slow medium. */
  injectReadDelay(rule: {
    key: string;
    origin: Origin;
    ms: number;
    remaining?: number;
  }): void {
    this.injected.push({
      key: rule.key,
      origin: rule.origin,
      ms: rule.ms,
      remaining: rule.remaining ?? 1,
    });
  }

  clearInjected(): void {
    this.injected.length = 0;
  }

  private pathFor(key: string): string {
    return join(this.dir, encodeURIComponent(key));
  }

  private takeDelay(key: string, origin: Origin): number {
    for (const rule of this.injected) {
      if (rule.remaining > 0 && rule.key === key && rule.origin === origin) {
        rule.remaining -= 1;
        return rule.ms;
      }
    }
    return 0;
  }

  async read(key: string, opts: ReadOptions): Promise<ReplicaReadResult> {
    const origin = opts.origin;
    // Synchronous guard: no patrol read may start once a pause is acknowledged.
    if (origin === "patrol" && !this.guardOpen()) {
      return {
        exists: false,
        parsed: null,
        corrupt: false,
        delayMs: 0,
        startedAt: Date.now(),
        skipped: true,
      };
    }
    const inject = opts.inject !== false;
    const readId = this.metrics.onReadStart(this.id, origin, key);
    const startedAt = Date.now();
    let ok = false;
    let bytes = 0;
    const delayMs = inject ? this.takeDelay(key, origin) : 0;
    try {
      // The medium captures the bytes when the read is issued, then takes its
      // time. A slow read therefore returns content as of its start, which is
      // exactly the stale-read hazard the patrol must survive.
      let raw: string | null = null;
      let missing = false;
      let unreadable = false;
      try {
        raw = await readFile(this.pathFor(key), "utf8");
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === "ENOENT") missing = true;
        else unreadable = true;
      }
      if (delayMs > 0) await sleep(delayMs);
      if (missing) {
        ok = true;
        return {
          exists: false,
          parsed: null,
          corrupt: false,
          delayMs,
          startedAt,
          skipped: false,
        };
      }
      if (unreadable || raw === null) {
        return {
          exists: true,
          parsed: null,
          corrupt: true,
          delayMs,
          startedAt,
          skipped: false,
        };
      }
      bytes = Buffer.byteLength(raw);
      const parsed = parseValue(raw);
      ok = true;
      return {
        exists: true,
        parsed,
        corrupt: parsed === null,
        delayMs,
        startedAt,
        skipped: false,
      };
    } finally {
      this.metrics.onReadEnd(readId, this.id, origin, ok, bytes);
    }
  }

  /** Verification read that never picks up a slow-medium injection. */
  readDirect(key: string, origin: Origin = "patrol"): Promise<ReplicaReadResult> {
    return this.read(key, { origin, inject: false });
  }

  /** Atomic replace via temp file + rename. */
  async write(key: string, value: ReplicaValue, origin: Origin): Promise<void> {
    // Synchronous guard + in-flight registration in the same turn: either the
    // write has started (and the pause ack will wait for it) or it never will.
    const patrol = origin === "patrol";
    if (patrol) {
      if (!this.guardOpen()) throw new PatrolHaltedError();
      this.patrolWritesPending += 1;
    }
    const body = JSON.stringify(value);
    const path = this.pathFor(key);
    const tmp = `${path}.tmp-${globalThis.crypto.randomUUID()}`;
    try {
      await writeFile(tmp, body, "utf8");
      await rename(tmp, path);
      this.metrics.onWrite(this.id, origin, true, Buffer.byteLength(body));
    } catch (err) {
      this.metrics.onWrite(this.id, origin, false, 0);
      throw err;
    } finally {
      if (patrol) this.patrolWritesPending -= 1;
    }
  }

  /** Byte-level tamper used by the drill to create divergence. */
  async writeRaw(key: string, raw: string): Promise<void> {
    await writeFile(this.pathFor(key), raw, "utf8");
  }

  /**
   * Keys that have a file in this replica, including files whose content is
   * unreadable or corrupt. Temporary files from an interrupted atomic replace
   * are ignored.
   */
  async listKeys(): Promise<string[]> {
    let names: string[];
    try {
      names = await readdir(this.dir);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") return [];
      throw err;
    }
    const keys: string[] = [];
    for (const name of names) {
      // Ignore temp files from an interrupted temp-file+rename.
      if (/\.tmp-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(name)) {
        continue;
      }
      try {
        keys.push(decodeURIComponent(name));
      } catch {
        // Not a name this replica wrote; leave it alone.
      }
    }
    return keys.sort();
  }

  async remove(key: string, origin: Origin = "foreground"): Promise<void> {
    // Patrol removals obey the same gate as patrol writes: either registered
    // (and drained by the pause ack) or refused before touching the medium.
    const patrol = origin === "patrol";
    if (patrol) {
      if (!this.guardOpen()) throw new PatrolHaltedError();
      this.patrolWritesPending += 1;
    }
    try {
      await rm(this.pathFor(key), { force: true });
      this.metrics.onWrite(this.id, origin, true, 0);
    } catch (err) {
      this.metrics.onWrite(this.id, origin, false, 0);
      throw err;
    } finally {
      if (patrol) this.patrolWritesPending -= 1;
    }
  }
}

function parseValue(raw: string): ReplicaValue | null {
  try {
    const v = JSON.parse(raw) as unknown;
    if (
      typeof v === "object" &&
      v !== null &&
      typeof (v as ReplicaValue).version === "number" &&
      typeof (v as ReplicaValue).token === "string" &&
      typeof (v as ReplicaValue).writtenAt === "string" &&
      typeof (v as ReplicaValue).body === "string"
    ) {
      return v as ReplicaValue;
    }
    return null;
  } catch {
    return null;
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
