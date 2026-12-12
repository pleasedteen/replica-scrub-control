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
  | "cleaning"
  | "pending-review"
  | "waiting"
  | "paused";

/**
 * A key the patrol left alone because replica A has a file but no valid body.
 * Its secondary copy is deliberately kept for a human to review.
 */
export interface PendingReviewEntry {
  key: string;
  since: string;
  /** Health of the secondary copy as last observed (unknown until confirmed). */
  secondaryHealth: ReplicaStatus["health"];
}

export interface RoundState {
  id: number;
  startedAt: string;
  completedAt: string | null;
  /** Whether the round enumerates A and B when it starts. */
  discover: boolean;
  keys: string[];
  checked: number;
  verified: number;
  repaired: number;
  cleaned: number;
  failed: number;
  /** Keys settled by a repair in this round (each counted once). */
  repairedKeys: string[];
  /** Keys whose verification a pause interrupted and that were re-run. */
  resumedKeys: string[];
  /** Keys whose secondary copy was removed because the primary lacks them. */
  cleanedKeys: string[];
  /** Keys with an unreadable primary file, kept in B and awaiting review. */
  pendingKeys: Set<string>;
  pendingInfo: Map<string, PendingReviewEntry>;
}

interface VerifyOutcome {
  kind: "ok" | "paused" | "pending";
  secondaryHealth?: ReplicaStatus["health"];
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
    cleaned: number;
    pending: number;
    failed: number;
    remaining: number;
    currentKey: string | null;
    repairedKeys: string[];
    resumedKeys: string[];
    cleanedKeys: string[];
    /** Keys kept in B for manual review because A's file has no valid body. */
    pendingReviewKeys: string[];
    pendingReview: PendingReviewEntry[];
  } | null;
  lastPauseAckMs: number | null;
  lastError: string | null;
}

/**
 * Online patrol (巡检): reconcile the secondary replica against the primary.
 *
 * For every key the round:
 *  - fills a secondary gap or updates a stale secondary value from the latest
 *    acknowledged write (or, for keys this process never acknowledged, from A);
 *  - removes a secondary-only leftover when A has no file for it (an old
 *    backup's extra key);
 *  - leaves the secondary untouched and reports the key as pending review when
 *    A has a file that yields no valid body.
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
            cleaned: r.cleaned,
            pending: r.pendingKeys.size,
            failed: r.failed,
            remaining: r.keys.length - r.checked,
            currentKey: this.currentKey,
            repairedKeys: [...r.repairedKeys],
            resumedKeys: [...r.resumedKeys],
            cleanedKeys: [...r.cleanedKeys],
            // Listed as soon as each key is classified. `remaining` keeps
            // counting them, so a public view with `remaining === 2` together
            // with two review keys is exactly "only these keys are left".
            pendingReviewKeys: [...r.pendingKeys].sort(),
            pendingReview: [...r.pendingInfo.values()].sort((x, y) =>
              x.key.localeCompare(y.key),
            ),
          }
        : null,
      lastPauseAckMs: this.lastPauseAckMs,
      lastError: this.lastError,
    };
  }

  /**
   * Start a round. Returns immediately; progress is polled via `progress()`.
   *
   * Without an explicit key list the round discovers its work from both
   * replicas plus the catalog, so a secondary restored from an old backup is
   * fully reconciled against primary A (missing keys filled, stale values
   * updated, secondary-only leftovers removed).
   */
  run(keys?: string[]): { accepted: true; roundId: number } {
    if (this.running) throw new Error("a patrol round is already running");
    if (this.pausedFlag) {
      throw new Error("patrol is paused; resume before starting a new round");
    }
    const discover = keys === undefined;
    const list = keys ?? this.store.keys();
    this.roundSeq += 1;
    const round: RoundState = {
      id: this.roundSeq,
      startedAt: nowIso(),
      completedAt: null,
      discover,
      keys: [...list],
      checked: 0,
      verified: 0,
      repaired: 0,
      cleaned: 0,
      failed: 0,
      repairedKeys: [],
      resumedKeys: [],
      cleanedKeys: [],
      pendingKeys: new Set(),
      pendingInfo: new Map(),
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
    if (round.discover) {
      await this.waitWhilePaused();
      const [primaryKeys, secondaryKeys] = await Promise.all([
        this.primary.listKeys(),
        this.secondary.listKeys(),
      ]);
      round.keys = [
        ...new Set([...round.keys, ...primaryKeys, ...secondaryKeys]),
      ].sort();
    }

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
          const outcome = await this.verifyKey(key);
          if (outcome.kind === "paused") {
            interrupted = true;
            await this.waitWhilePaused();
            continue;
          }
          if (outcome.kind === "pending") {
            // Classified late (e.g. the file became unreadable mid-round).
            this.notePending(key, outcome.secondaryHealth ?? "unknown");
            settled = true;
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
      // A pending-review key stays "remaining" until the review phase confirms
      // it, so the public view keeps showing it alongside the keys still to be
      // scanned. It is listed for review as soon as it is classified.
      if (!round.pendingKeys.has(key)) round.checked += 1;
    }

    if (round.pendingKeys.size > 0) {
      // Every other key is settled, so these keys are now all that `remaining`
      // reports. From this point the patrol performs only one confirmation read
      // per replica per key, so the reads spent after the public view first
      // shows "only these keys remain" is 2 per key (<= 12 for the two-key
      // case) — no rescanning of the round.
      this.phase = "pending-review";
      const deferred = round.keys.filter((k) => round.pendingKeys.has(k));
      for (const key of deferred) {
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
            if ((await this.confirmPending(key)) === "paused") {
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
    }

    this.currentKey = null;
    round.completedAt = nowIso();
    this.running = false;
    this.phase = "idle";
  }

  /**
   * Verify and, if needed, repair one key. Keys whose primary file exists but
   * yields no value are returned as "pending" and left for the review phase.
   * Returns "paused" if the pause flag was observed before the key settled;
   * the caller re-runs the same key after resume.
   */
  private async verifyKey(key: string): Promise<VerifyOutcome> {
    if (this.pausedFlag) return { kind: "paused" };
    this.phase = "reading-primary";
    const primaryRead = await this.primary.read(key, { origin: "patrol" });
    if (primaryRead.skipped || this.pausedFlag) return { kind: "paused" };

    this.phase = "reading-secondary";
    const secondaryRead = await this.secondary.read(key, { origin: "patrol" });
    if (secondaryRead.skipped || this.pausedFlag) return { kind: "paused" };

    this.phase = "verifying";
    return this.store.withKey(key, async (): Promise<VerifyOutcome> => {
      // A client write may have completed while the slow reads were on the
      // medium. Re-read both replicas under the key lock (where no client
      // write can be half done) and let the catalog decide the reference.
      if (this.pausedFlag) return { kind: "paused" };
      const freshA = await this.primary.readDirect(key, "patrol");
      if (freshA.skipped || this.pausedFlag) return { kind: "paused" };
      const freshB = await this.secondary.readDirect(key, "patrol");
      if (freshB.skipped || this.pausedFlag) return { kind: "paused" };

      // A has a file but no valid body: keep B exactly as it is and report the
      // key for manual review. Never overwrite B from a catalog entry here —
      // the operator must decide which copy is real.
      if (freshA.exists && !freshA.parsed) {
        const bStatus = statusOf(freshB, null);
        this.store.cacheStatus(key, statusOf(freshA, null), bStatus);
        this.phase = "pending-review";
        return { kind: "pending", secondaryHealth: bStatus.health };
      }

      const catalog = this.store.latest(key);

      // A has no file and this process never acknowledged the key: it is an
      // old-backup leftover that exists only in B. Remove it from B.
      if (!catalog && !freshA.exists && freshB.exists) {
        this.phase = "cleaning";
        if (this.pausedFlag) return { kind: "paused" };
        try {
          await this.secondary.remove(key, "patrol");
        } catch (err) {
          if (err instanceof PatrolHaltedError) return { kind: "paused" };
          throw err;
        }
        this.recordClean(key);
        this.store.forget(key);
        this.store.cacheStatus(key, missingStatus(key), missingStatus(key));
        return { kind: "ok" };
      }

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
        return { kind: "ok" };
      }

      const aOk = freshA.parsed?.token === target.token;
      const bOk = freshB.parsed?.token === target.token;

      if (aOk && bOk) {
        this.store.cacheStatus(key, statusOf(freshA, target), statusOf(freshB, target));
        const round = this.round;
        if (round) round.verified += 1;
        this.phase = "verifying";
        return { kind: "ok" };
      }

      // Repair. Replica writes consult the patrol guard synchronously, so a
      // write is either registered before a pause ack (and drained first) or
      // refused. A refusal means: re-run this key after resume.
      this.phase = "repairing";
      if (this.pausedFlag) return { kind: "paused" };
      let wrote = false;
      try {
        if (!aOk) {
          await this.primary.write(key, target, "patrol");
          wrote = true;
        }
        if (this.pausedFlag) return { kind: "paused" };
        if (!bOk) {
          await this.secondary.write(key, target, "patrol");
          wrote = true;
        }
      } catch (err) {
        if (err instanceof PatrolHaltedError) return { kind: "paused" };
        throw err;
      }
      if (wrote) this.recordRepair(key);

      if (this.pausedFlag) return { kind: "paused" };
      const finalA = aOk ? freshA : await this.primary.readDirect(key, "patrol");
      if (finalA.skipped || this.pausedFlag) return { kind: "paused" };
      const finalB = bOk ? freshB : await this.secondary.readDirect(key, "patrol");
      if (finalB.skipped || this.pausedFlag) return { kind: "paused" };
      this.store.cacheStatus(key, statusOf(finalA, target), statusOf(finalB, target));

      this.phase = "verifying";
      return { kind: "ok" };
    });
  }

  /**
   * Deferred review check: one read per replica. If A is still unreadable the
   * secondary is left in place and the key stays in the review list. If an
   * acknowledged overwrite (or a fixed A) made A readable again, the key is
   * settled like any other — the latest acknowledged value wins.
   */
  private async confirmPending(key: string): Promise<"ok" | "paused"> {
    if (this.pausedFlag) return "paused";
    this.phase = "pending-review";
    return this.store.withKey(key, async (): Promise<"ok" | "paused"> => {
      if (this.pausedFlag) return "paused";
      const a = await this.primary.readDirect(key, "patrol");
      if (a.skipped || this.pausedFlag) return "paused";
      const b = await this.secondary.readDirect(key, "patrol");
      if (b.skipped || this.pausedFlag) return "paused";

      if (a.exists && !a.parsed) {
        const bStatus = statusOf(b, null);
        this.store.cacheStatus(key, statusOf(a, null), bStatus);
        this.notePending(key, bStatus.health);
        return "ok"; // B kept as-is; still awaiting review.
      }

      const catalog = this.store.latest(key);

      if (!catalog && !a.exists && b.exists) {
        this.phase = "cleaning";
        if (this.pausedFlag) return "paused";
        try {
          await this.secondary.remove(key, "patrol");
        } catch (err) {
          if (err instanceof PatrolHaltedError) return "paused";
          throw err;
        }
        this.recordClean(key);
        this.store.forget(key);
        this.store.cacheStatus(key, missingStatus(key), missingStatus(key));
        this.resolvePending(key);
        return "ok";
      }

      let target: ReplicaValue | null;
      if (catalog) target = catalogToValue(catalog);
      else {
        target = a.parsed ?? b.parsed;
        if (target) this.store.setLatest(key, target);
      }
      if (target === null) {
        this.store.cacheStatus(key, statusOf(a, null), statusOf(b, null));
        this.resolvePending(key);
        return "ok";
      }

      const aOk = a.parsed?.token === target.token;
      const bOk = b.parsed?.token === target.token;
      if (aOk && bOk) {
        this.store.cacheStatus(key, statusOf(a, target), statusOf(b, target));
        this.resolvePending(key);
        return "ok";
      }

      this.phase = "repairing";
      if (this.pausedFlag) return "paused";
      try {
        if (!aOk) await this.primary.write(key, target, "patrol");
        if (this.pausedFlag) return "paused";
        if (!bOk) await this.secondary.write(key, target, "patrol");
      } catch (err) {
        if (err instanceof PatrolHaltedError) return "paused";
        throw err;
      }
      this.recordRepair(key);
      this.store.cacheStatus(
        key,
        matchStatus(target),
        matchStatus(target),
      );
      this.resolvePending(key);
      return "ok";
    });
  }

  private notePending(key: string, secondaryHealth: ReplicaStatus["health"]): void {
    const round = this.round;
    if (!round) return;
    round.pendingKeys.add(key);
    const existing = round.pendingInfo.get(key);
    if (existing) {
      if (secondaryHealth !== "unknown") existing.secondaryHealth = secondaryHealth;
      return;
    }
    round.pendingInfo.set(key, {
      key,
      since: nowIso(),
      secondaryHealth,
    });
  }

  private resolvePending(key: string): void {
    this.round?.pendingKeys.delete(key);
    this.round?.pendingInfo.delete(key);
  }

  /** Count a key as repaired once per round, even if the round re-runs it. */
  private recordRepair(key: string): void {
    const round = this.round;
    if (!round || round.repairedKeys.includes(key)) return;
    round.repairedKeys.push(key);
    round.repaired += 1;
  }

  /** Count a secondary-only leftover removed from B once per round. */
  private recordClean(key: string): void {
    const round = this.round;
    if (!round || round.cleanedKeys.includes(key)) return;
    round.cleanedKeys.push(key);
    round.cleaned += 1;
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

function matchStatus(v: ReplicaValue): ReplicaStatus {
  return { health: "match", version: v.version, token: v.token, writtenAt: v.writtenAt };
}

function missingStatus(_key: string): ReplicaStatus {
  return { health: "missing", version: null, token: null, writtenAt: null };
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
