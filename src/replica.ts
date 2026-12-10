import { mkdir, readFile, writeFile, rename, rm } from "node:fs/promises";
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
  /**
   * Directory generation the read was issued against. A retarget bumps it; a
   * result carrying an older generation belongs to the removed disk and must
   * be discarded rather than used for verification or repair.
   */
  generation: number;
}

/** Result of an online disk retarget (swap). */
export interface RetargetResult {
  previousDir: string;
  dir: string;
  generation: number;
  /** Foreground operations drained before the switch. */
  drained: boolean;
  /** Delayed reads on the old disk that were released early. */
  cancelledDelays: number;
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

  /** Current data directory; changes on an online retarget (swap). */
  private currentDir: string;
  /** Bumped on every retarget. Reads tag their result with it. */
  private generation = 0;
  /**
   * In-flight foreground ops per generation. A retarget drains them so it can
   * report exactly when the old disk is idle and safe to remove.
   */
  private readonly fgInFlight = new Map<number, number>();
  /** Delayed reads held on the old disk; a retarget releases them at once. */
  private readonly delayReleases = new Set<() => void>();
  /** Waiters woken when the generation changes (see `whenGenerationChanges`). */
  private readonly generationWaiters = new Set<() => void>();
  /** Retargets serialize so two swaps cannot interleave. */
  private retargeting: Promise<void> = Promise.resolve();

  constructor(
    readonly id: ReplicaId,
    dir: string,
    private readonly metrics: ReplicaMetrics,
  ) {
    this.currentDir = dir;
  }

  get dir(): string {
    return this.currentDir;
  }

  async init(): Promise<void> {
    await mkdir(this.currentDir, { recursive: true });
  }

  /** Current directory generation. */
  get currentGeneration(): number {
    return this.generation;
  }

  /** Installed by the patrol. Returns false when patrol work must halt. */
  setPatrolGuard(guard: () => boolean): void {
    this.patrolGuard = guard;
  }

  /** Patrol-origin writes currently between start and completion. */
  get pendingPatrolWrites(): number {
    return this.patrolWritesPending;
  }

  /** Foreground operations (reads/writes) currently in flight. */
  get pendingForegroundOps(): number {
    let n = 0;
    for (const v of this.fgInFlight.values()) n += v;
    return n;
  }

  private guardOpen(): boolean {
    return this.patrolGuard === null || this.patrolGuard();
  }

  private trackForeground(generation: number, delta: 1 | -1): void {
    const next = (this.fgInFlight.get(generation) ?? 0) + delta;
    if (next > 0) this.fgInFlight.set(generation, next);
    else this.fgInFlight.delete(generation);
  }

  /**
   * Watch for the directory generation to move away from `generation`.
   * Returns a promise plus a `stop` that deregisters the waiter. This is a
   * local notification, not a medium operation, so the patrol can use it to
   * abandon a read whose disk was swapped out without touching the new disk.
   */
  watchGeneration(generation: number): { promise: Promise<void>; stop: () => void } {
    if (this.generation !== generation) {
      return { promise: Promise.resolve(), stop: () => undefined };
    }
    let resolveFn!: () => void;
    const promise = new Promise<void>((resolve) => {
      resolveFn = resolve;
    });
    const wake = () => {
      this.generationWaiters.delete(wake);
      resolveFn();
    };
    this.generationWaiters.add(wake);
    return {
      promise,
      stop: () => {
        this.generationWaiters.delete(wake);
      },
    };
  }

  /**
   * Online disk swap under the B replica.
   *
   * Synchronously bumps the generation and points at `newDir`, so every patrol
   * read already on the old medium is recognizable as stale, and the patrol's
   * generation waiters wake up immediately (a read that would take 8 s no
   * longer holds a round). Delayed reads parked on the old disk are released
   * and any pending injected faults (which model the removed medium) are
   * dropped. The method then drains foreground ops issued against the old disk
   * so it can report when the old disk is idle and safe to remove.
   *
   * The caller is expected to hold the patrol paused and to have prepared an
   * empty `newDir`.
   */
  retarget(newDir: string, drainBudgetMs: number): Promise<RetargetResult> {
    const run = async (): Promise<RetargetResult> => {
      // The target must exist before the synchronous switch, because a
      // foreground op can start the instant the generation moves.
      await mkdir(newDir, { recursive: true });
      const previousDir = this.currentDir;
      const oldGeneration = this.generation;
      this.generation += 1;
      this.currentDir = newDir;
      for (const wake of [...this.generationWaiters]) wake();
      const releases = [...this.delayReleases];
      for (const release of releases) release();
      this.injected.length = 0;

      const start = performance.now();
      while (
        (this.fgInFlight.get(oldGeneration) ?? 0) > 0 &&
        performance.now() - start < drainBudgetMs
      ) {
        await sleep(1);
      }
      const drained = (this.fgInFlight.get(oldGeneration) ?? 0) === 0;
      return {
        previousDir,
        dir: newDir,
        generation: this.generation,
        drained,
        cancelledDelays: releases.length,
      };
    };
    const next = this.retargeting.then(run, run);
    this.retargeting = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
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
        generation: this.generation,
      };
    }
    // Synchronous snapshot: a read belongs to the directory generation and
    // path in effect when it was issued. If the disk is swapped while it is on
    // the medium, the generation lets the caller discard the stale result.
    const generation = this.generation;
    const path = this.pathFor(key);
    if (origin === "foreground") this.trackForeground(generation, 1);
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
        raw = await readFile(path, "utf8");
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === "ENOENT") missing = true;
        else unreadable = true;
      }
      if (delayMs > 0) await this.sleepCancellable(delayMs, generation);
      if (missing) {
        ok = true;
        return {
          exists: false,
          parsed: null,
          corrupt: false,
          delayMs,
          startedAt,
          skipped: false,
          generation,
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
          generation,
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
        generation,
      };
    } finally {
      this.metrics.onReadEnd(readId, this.id, origin, ok, bytes);
      if (origin === "foreground") this.trackForeground(generation, -1);
    }
  }

  /** Sleep that a retarget can cut short (frees delayed ops on a removed disk). */
  private sleepCancellable(ms: number, generation: number): Promise<void> {
    return new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) return;
        done = true;
        this.delayReleases.delete(finish);
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(finish, ms);
      // Only ops issued on the current generation are parked on a live disk;
      // a later retarget releases them.
      if (generation === this.generation) this.delayReleases.add(finish);
    });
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
    const generation = this.generation;
    // Resolve the target synchronously against the generation it is issued in.
    const path = this.pathFor(key);
    if (!patrol) this.trackForeground(generation, 1);
    const body = JSON.stringify(value);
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
      else this.trackForeground(generation, -1);
    }
  }

  /** Byte-level tamper used by the drill to create divergence. */
  async writeRaw(key: string, raw: string): Promise<void> {
    await writeFile(this.pathFor(key), raw, "utf8");
  }

  /**
   * Atomically place one value into an arbitrary directory and read it back to
   * confirm the bytes. Used to carry the acknowledged latest writes onto a
   * freshly installed disk before it is cut over; not tied to the live
   * generation (the disk is not B yet).
   */
  async seedInto(dir: string, key: string, value: ReplicaValue): Promise<void> {
    const body = JSON.stringify(value);
    const path = join(dir, encodeURIComponent(key));
    const tmp = `${path}.seed-${globalThis.crypto.randomUUID()}`;
    try {
      await writeFile(tmp, body, "utf8");
      await rename(tmp, path);
      this.metrics.onWrite(this.id, "foreground", true, Buffer.byteLength(body));
    } catch (err) {
      this.metrics.onWrite(this.id, "foreground", false, 0);
      throw err;
    }
    const parsed = parseValue(await readFile(path, "utf8"));
    if (parsed?.token !== value.token || parsed.body !== value.body) {
      throw new Error(`seeded value for ${key} did not read back intact`);
    }
  }

  /** Remove one key's file from an arbitrary directory (seed reconciliation). */
  async removeFrom(dir: string, key: string): Promise<void> {
    await rm(join(dir, encodeURIComponent(key)), { force: true });
  }

  async remove(key: string): Promise<void> {
    const generation = this.generation;
    const path = this.pathFor(key);
    this.trackForeground(generation, 1);
    try {
      await rm(path, { force: true });
    } finally {
      this.trackForeground(generation, -1);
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
