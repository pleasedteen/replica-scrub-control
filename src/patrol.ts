import { PatrolHaltedError } from "./replica.js";
import type { Replica, ReplicaReadResult, ReplicaValue } from "./replica.js";
import type { CatalogEntry, ObjectStore, ReplicaStatus } from "./store.js";
import { nowIso, round2 } from "./util.js";

export type PatrolPhase =
  | "idle"
  | "reading-primary"
  | "reading-secondary"
  | "verifying"
  | "repairing"
  | "waiting"
  | "paused";

export interface RoundState {
  id: number;
  startedAt: string;
  completedAt: string | null;
  keys: string[];
  checked: number;
  verified: number;
  repaired: number;
  failed: number;
  /** Keys settled by a repair in this round (each counted once). */
  repairedKeys: string[];
  /** Keys whose verification a pause interrupted and that were re-run. */
  resumedKeys: string[];
}

export interface PatrolProgress {
  state: "idle" | "running" | "paused" | "completed";
  paused: boolean;
  pausedAt: string | null;
  resumedAt: string | null;
  pauseCount: number;
  resumeCount: number;
  phase: PatrolPhase;
  round: {
    id: number;
    startedAt: string;
    completedAt: string | null;
    total: number;
    checked: number;
    verified: number;
    repaired: number;
    failed: number;
    remaining: number;
    currentKey: string | null;
    repairedKeys: string[];
    resumedKeys: string[];
  } | null;
  lastPauseAckMs: number | null;
  lastError: string | null;
}

/**
 * Online patrol (巡检): verify the secondary replica against the primary and
 * repair it when it is missing or differs.
 *
 * Pause contract (what the on-call operator relies on):
 *  - `requestPause()` sets a synchronous flag. Both replicas carry a patrol
 *    guard that consults that flag in the same synchronous turn in which a
 *    medium read or write begins. Once the flag is set, no further patrol
 *    medium operation can *start*: reads return `skipped`, writes throw.
 *  - A read already in flight is allowed to finish; its result is discarded
 *    and the key is re-verified after resume. Patrol writes already in flight
 *    are local temp-file+rename operations that take milliseconds and are
 *    counted synchronously; `awaitQuiescent()` waits for them to drain before
 *    the pause is acknowledged. Between pause ack and resume the patrol starts
 *    no medium operation and changes no replica.
 *  - The round keeps its position. After resume it re-runs the interrupted key
 *    and continues with every key not yet verified or repaired.
 *
 * Repair correctness: verification + repair of one key runs under the store's
 * per-key lock. The repair target is the catalog entry — the latest write
 * acknowledged to a client — so a client overwrite that landed during a slow
 * patrol read always wins and a repair can never revert it.
 */
export class Patrol {
  private pausedFlag = false;
  private pausedAt: string | null = null;
  private resumedAt: string | null = null;
  private pauseCount = 0;
  private resumeCount = 0;
  private phase: PatrolPhase = "idle";
  private round: RoundState | null = null;
  private running = false;
  private currentKey: string | null = null;
  private lastError: string | null = null;
  private lastPauseAckMs: number | null = null;

  private resumeWaiters: Array<() => void> = [];
  private roundSeq = 0;

  constructor(
    private readonly primary: Replica,
    private readonly secondary: Replica,
    private readonly store: ObjectStore,
  ) {
    const guard = () => !this.pausedFlag;
    this.primary.setPatrolGuard(guard);
    this.secondary.setPatrolGuard(guard);
  }

  get paused(): boolean {
    return this.pausedFlag;
  }

  progress(): PatrolProgress {
    const r = this.round;
    const state: PatrolProgress["state"] = this.pausedFlag
      ? "paused"
      : this.running
        ? "running"
        : r?.completedAt
          ? "completed"
          : "idle";
    return {
      state,
      paused: this.pausedFlag,
      pausedAt: this.pausedAt,
      resumedAt: this.resumedAt,
      pauseCount: this.pauseCount,
      resumeCount: this.resumeCount,
      phase: state === "paused" ? "paused" : this.phase,
      round: r
        ? {
            id: r.id,
            startedAt: r.startedAt,
            completedAt: r.completedAt,
            total: r.keys.length,
            checked: r.checked,
            verified: r.verified,
            repaired: r.repaired,
            failed: r.failed,
            remaining: r.keys.length - r.checked,
            currentKey: this.currentKey,
            repairedKeys: [...r.repairedKeys],
            resumedKeys: [...r.resumedKeys],
          }
        : null,
      lastPauseAckMs: this.lastPauseAckMs,
      lastError: this.lastError,
    };
  }

  /** Start a round. Returns immediately; progress is polled via `progress()`. */
  run(keys?: string[]): { accepted: true; roundId: number } {
    if (this.running) throw new Error("a patrol round is already running");
    if (this.pausedFlag) {
      throw new Error("patrol is paused; resume before starting a new round");
    }
    const list = keys ?? this.store.keys();
    this.roundSeq += 1;
    const round: RoundState = {
      id: this.roundSeq,
      startedAt: nowIso(),
      completedAt: null,
      keys: [...list],
      checked: 0,
      verified: 0,
      repaired: 0,
      failed: 0,
      repairedKeys: [],
      resumedKeys: [],
    };
    this.round = round;
    this.lastError = null;
    this.running = true;
    this.phase = "waiting";
    void this.runRound(round).catch((err: unknown) => {
      this.lastError = err instanceof Error ? err.message : String(err);
      this.running = false;
      this.phase = "idle";
    });
    return { accepted: true, roundId: round.id };
  }

  private async runRound(round: RoundState): Promise<void> {
    for (const key of round.keys) {
      await this.waitWhilePaused();
      this.currentKey = key;

      let interrupted = false;
      let settled = false;
      while (!settled) {
        if (this.pausedFlag) {
          interrupted = true;
          await this.waitWhilePaused();
          continue;
        }
        try {
          if ((await this.verifyKey(key)) === "paused") {
            interrupted = true;
            await this.waitWhilePaused();
            continue;
          }
          settled = true;
        } catch (err) {
          this.lastError = `${key}: ${err instanceof Error ? err.message : String(err)}`;
          round.failed += 1;
          settled = true;
        }
      }
      if (interrupted && !round.resumedKeys.includes(key)) {
        round.resumedKeys.push(key);
      }
      round.checked += 1;
    }

    this.currentKey = null;
    round.completedAt = nowIso();
    this.running = false;
    this.phase = "idle";
  }

  /**
   * Verify and, if needed, repair one key.
   * Returns "paused" if the pause flag was observed before the key settled;
   * the caller re-runs the same key after resume.
   */
  private async verifyKey(key: string): Promise<"ok" | "paused"> {
    if (this.pausedFlag) return "paused";
    this.phase = "reading-primary";
    const primaryRead = await this.primary.read(key, { origin: "patrol" });
    if (primaryRead.skipped || this.pausedFlag) return "paused";

    this.phase = "reading-secondary";
    const secondaryRead = await this.secondary.read(key, { origin: "patrol" });
    if (secondaryRead.skipped || this.pausedFlag) return "paused";

    this.phase = "verifying";
    return this.store.withKey(key, async () => {
      // A client write may have completed while the slow reads were on the
      // medium. Re-read both replicas under the key lock (where no client
      // write can be half done) and let the catalog decide the reference.
      if (this.pausedFlag) return "paused" as const;
      const freshA = await this.primary.readDirect(key, "patrol");
      if (freshA.skipped || this.pausedFlag) return "paused" as const;
      const freshB = await this.secondary.readDirect(key, "patrol");
      if (freshB.skipped || this.pausedFlag) return "paused" as const;

      const catalog = this.store.latest(key);
      let target: ReplicaValue | null;
      if (catalog) {
        target = catalogToValue(catalog);
      } else {
        // Never written through this service: the primary is the reference,
        // per "以主副本为准", falling back to the secondary if A is empty.
        target =
          primaryRead.parsed ?? freshA.parsed ?? secondaryRead.parsed ?? freshB.parsed;
        if (target) {
          this.store.setLatest(key, target);
          this.store.invalidateStatus(key);
        }
      }

      if (target === null) {
        this.store.cacheStatus(key, statusOf(freshA, null), statusOf(freshB, null));
        this.phase = "verifying";
        return "ok" as const;
      }

      const aOk = freshA.parsed?.token === target.token;
      const bOk = freshB.parsed?.token === target.token;

      if (aOk && bOk) {
        this.store.cacheStatus(key, statusOf(freshA, target), statusOf(freshB, target));
        const round = this.round;
        if (round) round.verified += 1;
        this.phase = "verifying";
        return "ok" as const;
      }

      // Repair. Replica writes consult the patrol guard synchronously, so a
      // write is either registered before a pause ack (and drained first) or
      // refused. A refusal means: re-run this key after resume.
      this.phase = "repairing";
      if (this.pausedFlag) return "paused" as const;
      let wrote = false;
      try {
        if (!aOk) {
          await this.primary.write(key, target, "patrol");
          wrote = true;
        }
        if (this.pausedFlag) return "paused" as const;
        if (!bOk) {
          await this.secondary.write(key, target, "patrol");
          wrote = true;
        }
      } catch (err) {
        if (err instanceof PatrolHaltedError) return "paused" as const;
        throw err;
      }
      if (wrote) this.recordRepair(key);

      if (this.pausedFlag) return "paused" as const;
      const finalA = aOk ? freshA : await this.primary.readDirect(key, "patrol");
      if (finalA.skipped || this.pausedFlag) return "paused" as const;
      const finalB = bOk ? freshB : await this.secondary.readDirect(key, "patrol");
      if (finalB.skipped || this.pausedFlag) return "paused" as const;
      this.store.cacheStatus(key, statusOf(finalA, target), statusOf(finalB, target));

      this.phase = "verifying";
      return "ok" as const;
    });
  }

  /** Count a key as repaired once per round, even if the round re-runs it. */
  private recordRepair(key: string): void {
    const round = this.round;
    if (!round || round.repairedKeys.includes(key)) return;
    round.repairedKeys.push(key);
    round.repaired += 1;
  }

  // ---------------------------------------------------------------------
  // Pause / resume
  // ---------------------------------------------------------------------

  /** Synchronous pause request; follow with `awaitQuiescent()` before acking. */
  requestPause(): { alreadyPaused: boolean; pausedAt: string } {
    if (this.pausedFlag) {
      return { alreadyPaused: true, pausedAt: this.pausedAt ?? nowIso() };
    }
    this.pausedFlag = true;
    this.pausedAt = nowIso();
    this.pauseCount += 1;
    this.phase = "paused";
    return { alreadyPaused: false, pausedAt: this.pausedAt };
  }

  /** Wait until no patrol replica write is in progress (bounded). */
  async awaitQuiescent(
    maxMs: number,
  ): Promise<{ quiescent: boolean; waitedMs: number }> {
    const start = performance.now();
    const pending = () =>
      this.primary.pendingPatrolWrites + this.secondary.pendingPatrolWrites;
    while (pending() > 0 && performance.now() - start < maxMs) {
      await new Promise((resolve) => setTimeout(resolve, 1));
    }
    return {
      quiescent: pending() === 0,
      waitedMs: round2(performance.now() - start),
    };
  }

  resume(): { alreadyRunning: boolean; resumedAt: string } {
    if (!this.pausedFlag) {
      return { alreadyRunning: true, resumedAt: this.resumedAt ?? nowIso() };
    }
    this.pausedFlag = false;
    this.resumedAt = nowIso();
    this.resumeCount += 1;
    this.phase = this.running ? "waiting" : "idle";
    const waiters = this.resumeWaiters.splice(0);
    for (const wake of waiters) wake();
    return { alreadyRunning: false, resumedAt: this.resumedAt };
  }

  notePauseAck(ms: number): void {
    this.lastPauseAckMs = round2(ms);
  }

  private async waitWhilePaused(): Promise<void> {
    while (this.pausedFlag) {
      await new Promise<void>((resolve) => this.resumeWaiters.push(resolve));
    }
  }
}

function catalogToValue(c: CatalogEntry): ReplicaValue {
  return {
    version: c.version,
    token: c.token,
    writtenAt: c.writtenAt,
    body: c.body,
  };
}

function statusOf(r: ReplicaReadResult, target: ReplicaValue | null): ReplicaStatus {
  if (!r.exists) return { health: "missing", version: null, token: null, writtenAt: null };
  if (r.corrupt || !r.parsed)
    return { health: "unreadable", version: null, token: null, writtenAt: null };
  if (target && r.parsed.token !== target.token)
    return {
      health: "differs",
      version: r.parsed.version,
      token: r.parsed.token,
      writtenAt: r.parsed.writtenAt,
    };
  return {
    health: "match",
    version: r.parsed.version,
    token: r.parsed.token,
    writtenAt: r.parsed.writtenAt,
  };
}
