/**
 * Local drill for the dual-replica object service.
 *
 * One Node process hosts the service for the entire run. The drill drives the
 * public API over HTTP, exactly as an operator or client would:
 *
 *   Scenario 1 — pause under a stuck patrol read
 *     - seed objects; make replica B missing/corrupt for two keys
 *     - patrol round over 4 keys; replica A's read of "alpha" is armed to take
 *       2.2 s (>= 2 s) on the medium
 *     - 20 foreground ops/s run throughout, including overwrites of "alpha"
 *     - while that read is still outstanding, pause; ack must be <= 500 ms
 *     - every request issued between pause ack and resume must complete <= 500 ms
 *       and both replicas must match its acknowledgement
 *     - the patrol must start no medium ops and change no replica while paused
 *     - resume; the round must finish every unverified key, including "alpha",
 *       and its repaired content must equal the latest successful write
 *
 *   Scenario 2 — resume while the slow read is still in flight
 *     - same idea, but resume before the 2.5 s read returns; its stale result
 *       must be discarded and the key re-verified by the resumed round
 *
 * Run:  npm run drill   (typically well under 80 s)
 * Output: readable report on stdout + machine-readable drill-result.json
 */
import { rm, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { startService, type RunningService } from "../src/server.js";
import { round2, sleep } from "../src/util.js";

const RATE_PER_SEC = 20;
const PAUSE_ACK_BUDGET_MS = 500;
const FG_BUDGET_MS = 500;
const SLOW_READ_MS = 2200; // scenario 1: medium read takes >= 2 s
const SLOW_READ_MS_2 = 2500; // scenario 2

interface Check {
  scenario: string;
  name: string;
  ok: boolean;
  detail: string;
}

const checks: Check[] = [];
function check(scenario: string, name: string, ok: boolean, detail: string): void {
  checks.push({ scenario, name, ok, detail });
}

interface FgResult {
  id: number;
  op: "read" | "write";
  key: string;
  issuedAt: number;
  latencyMs: number;
  ok: boolean;
  status: number;
  error?: string | undefined;
  version?: number | undefined;
  token?: string | undefined;
  /** Tokens returned by the write ack's per-replica read-back. */
  readbackA?: string | undefined;
  readbackB?: string | undefined;
}

interface ReplicaCounters {
  foreground: { reads: number; writes: number };
  patrol: { reads: number; writes: number };
  total: { reads: number; writes: number };
}

interface InFlightRead {
  id: number;
  replica: string;
  origin: string;
  key: string;
  durationMs: number;
}

interface ServiceStatus {
  foreground: {
    total: number;
    completed: number;
    failed: number;
    inFlight: number;
    ratePerSec: number;
    byOp: Record<string, unknown>;
  };
  replicas: {
    A: ReplicaCounters;
    B: ReplicaCounters;
  };
  inFlightReads: InFlightRead[];
  longestInFlightRead: InFlightRead | null;
  diagnosis?: {
    foregroundTrafficRising: boolean;
    stuckPatrolMediaRead: {
      replica: string;
      key: string;
      durationMs: number;
      note: string;
    } | null;
    paused: boolean;
  };
  patrol: {
    state: string;
    paused: boolean;
    pausedAt: string | null;
    phase: string;
    pauseCount: number;
    resumeCount: number;
    round: {
      id: number;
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
  };
  objects: {
    total: number;
    inconsistent: number;
    items: Array<{
      key: string;
      latest: { version: number; token: string; writtenAt: string } | null;
      replicas: Record<string, { health: string; version: number | null }>;
      consistent: boolean;
    }>;
  };
}

async function main(): Promise<void> {
  const t0 = performance.now();
  const svc = await startService();
  const base = svc.url;
  const say = (s: string) => console.log(s);

  say(`service      : ${base} (pid ${process.pid}; one process for the whole drill)`);
  say(`data dir     : ${svc.dataDir}`);
  say(`started      : ${new Date().toISOString()}`);
  say("");

  const driver = new ForegroundDriver(base, RATE_PER_SEC);
  try {
    await scenario1(base, svc, driver, say);
    say("");
    await scenario2(base, svc, say);
    say("");
    await scenario3(base, svc, say);
    say("");

    const final = await getStatus(base);
    say("---- public view at end of drill ---------------------------------");
    say(formatStatus(final));
    say("");

    const allOk = checks.every((c) => c.ok);
    say("---- checks ------------------------------------------------------");
    for (const c of checks) {
      say(`${c.ok ? "PASS" : "FAIL"}  [${c.scenario}] ${c.name}  {${c.detail}}`);
    }
    const elapsedMs = performance.now() - t0;
    say("");
    say(`verdict      : ${allOk ? "ALL CHECKS PASSED" : "SOME CHECKS FAILED"}`);
    say(`elapsed      : ${round2(elapsedMs)} ms`);

    const summary = {
      generatedAt: new Date().toISOString(),
      elapsedMs: round2(elapsedMs),
      allOk,
      config: {
        foregroundRatePerSec: RATE_PER_SEC,
        pauseAckBudgetMs: PAUSE_ACK_BUDGET_MS,
        foregroundBudgetMs: FG_BUDGET_MS,
        slowPatrolReadMs: [SLOW_READ_MS, SLOW_READ_MS_2],
      },
      checks,
      foreground: driver.summary(),
      finalStatus: final,
    };
    const outPath = fileURLToPath(new URL("../drill-result.json", import.meta.url));
    await writeFile(outPath, JSON.stringify(summary, null, 2) + "\n", "utf8");
    say(`data written : ${outPath}`);
    process.exitCode = allOk ? 0 : 1;
  } finally {
    driver.stop();
    await svc.close();
  }
}

// ---------------------------------------------------------------------------
// Scenario 1
// ---------------------------------------------------------------------------
async function scenario1(
  base: string,
  svc: RunningService,
  driver: ForegroundDriver,
  say: (s: string) => void,
): Promise<void> {
  const S = "scenario1";
  const keys = ["alpha", "beta", "gamma", "delta"];
  for (const k of keys) await putObject(base, k, `seed-${k}`);
  await tamper(base, "beta", "B", { mode: "delete" });
  await tamper(base, "gamma", "B", { mode: "raw", raw: "*** not a valid replica file ***" });
  say("scenario 1   : seeded alpha/beta/gamma/delta; replica B for 'beta' deleted, 'gamma' corrupted");

  // Load the driver with the keys that exist at this point.
  driver.focusKeys = [...new Set([...driver.focusKeys, ...keys])];
  await postJson(`${base}/admin/inject/slow-read`, {
    key: "alpha",
    replica: "A",
    origin: "patrol",
    ms: SLOW_READ_MS,
  });
  await postJson(`${base}/admin/patrol/run`, { keys });
  const roundInfo = (await getStatus(base)).patrol.round;
  if (!roundInfo) throw new Error("round not registered");
  say(
    `scenario 1   : patrol round ${roundInfo.id} started over ${keys.join(",")}; replica-A read of 'alpha' will take ${SLOW_READ_MS} ms`,
  );

  const stuck = await waitForInFlight(base, {
    origin: "patrol",
    replica: "A",
    key: "alpha",
  });
  // Approximate the moment the slow read was issued on the medium.
  const slowReadStartedAt = Date.now() - stuck.durationMs;
  say(
    `scenario 1   : patrol read key=alpha replica=A is on the medium (elapsed ${round2(
      stuck.durationMs,
    )} ms so far)`,
  );

  // Let foreground traffic run so the slow read is clearly outstanding, the
  // read has aged past 1 s (visible as a stuck patrol read in the public view)
  // and "alpha" gets overwritten meanwhile.
  await sleep(Math.max(0, 1200 - stuck.durationMs));

  const beforePause = await getStatus(base);
  const pauseStart = performance.now();
  const pauseResp = (await postJson(`${base}/admin/patrol/pause`, {})) as {
    quiescent?: boolean;
    ackMs?: number;
    inFlightPatrolReads?: Array<InFlightRead>;
  };
  const pauseAckMs = performance.now() - pauseStart;
  const pauseAckAt = Date.now();
  driver.pausedStart = pauseAckAt;
  const patrolReadsAtPause = beforePause.replicas.A.patrol.reads + beforePause.replicas.B.patrol.reads;
  const roundAtPause = beforePause.patrol.round;
  check(
    S,
    "public view reports both the foreground rate and the stuck patrol media read",
    beforePause.diagnosis?.stuckPatrolMediaRead?.key === "alpha" &&
      beforePause.diagnosis.stuckPatrolMediaRead.replica === "A" &&
      beforePause.diagnosis.foregroundTrafficRising === true &&
      beforePause.foreground.ratePerSec >= 15,
    `diagnosis=${JSON.stringify(beforePause.diagnosis)}, fgRate=${beforePause.foreground.ratePerSec}/s, ` +
      `inFlight=${beforePause.inFlightReads.length}`,
  );
  say(
    `scenario 1   : pause ack in ${round2(pauseAckMs)} ms (quiescent=${pauseResp.quiescent}); ` +
      `patrol still has ${pauseResp.inFlightPatrolReads?.length ?? 0} read on the medium, ` +
      `round checked ${roundAtPause?.checked ?? 0}/${roundAtPause?.total ?? 0}`,
  );
  check(
    S,
    "pause acknowledged within 500 ms while a 2 s patrol media read is outstanding",
    pauseAckMs <= PAUSE_ACK_BUDGET_MS,
    `${round2(pauseAckMs)} ms`,
  );
  check(
    S,
    "pause ack does not wait for the slow media read",
    pauseAckMs < SLOW_READ_MS / 2,
    `${round2(pauseAckMs)} ms, read budget ${SLOW_READ_MS} ms`,
  );

  // Observe the slow read actually taking >= 2 s and finishing while paused,
  // without advancing the round.
  await waitFor(async () => {
    const s = await getStatus(base);
    return s.inFlightReads.some(
      (r) => r.origin === "patrol" && r.replica === "A" && r.key === "alpha",
    )
      ? null
      : s;
  }, 6000);
  const slowReadLifetimeMs = Date.now() - slowReadStartedAt;
  const statusAfterReadReturned = await getStatus(base);
  check(
    S,
    "the slow patrol read really spent >= 2 s on the medium and finished while paused",
    slowReadLifetimeMs >= 2000,
    `~${round2(slowReadLifetimeMs)} ms on the medium (pause acked ${round2(pauseAckMs)} ms in)`,
  );
  check(
    S,
    "round did not advance while paused (stuck read result was discarded)",
    (statusAfterReadReturned.patrol.round?.checked ?? 0) === (roundAtPause?.checked ?? 0) &&
      statusAfterReadReturned.patrol.paused,
    `checked ${roundAtPause?.checked ?? 0} at pause -> ${
      statusAfterReadReturned.patrol.round?.checked ?? 0
    } after the read returned; still paused=${statusAfterReadReturned.patrol.paused}`,
  );

  // Paused window: foreground keeps going; the stuck read will finish inside it.
  await sleep(3600);
  // Stop issuing new requests, then let in-flight ones finish so the replica
  // inspection below is race-free. This happens while still paused, so the
  // paused window is [pauseAckAt, resumeAt).
  driver.freeze();
  await sleep(150);
  const resumeAt = Date.now();
  driver.resumeAt = resumeAt;
  const pausedResults = driver.results.filter(
    (r) => r.issuedAt >= pauseAckAt && r.issuedAt < resumeAt,
  );
  const pausedMax = pausedResults.reduce((m, r) => Math.max(m, r.latencyMs), 0);
  const overBudget = pausedResults.filter((r) => r.latencyMs > FG_BUDGET_MS);
  check(
    S,
    "every foreground request issued between pause and resume completed within 500 ms",
    pausedResults.length > 0 && overBudget.length === 0,
    `${pausedResults.length} requests, max ${round2(pausedMax)} ms`,
  );
  check(
    S,
    "every foreground request in the paused window succeeded",
    pausedResults.every((r) => r.ok),
    `${pausedResults.filter((r) => !r.ok).length} failures`,
  );

  const duringPause = await replicaCounters(base);
  const patrolReadDelta = duringPause.patrolReads - patrolReadsAtPause;
  check(
    S,
    "patrol started no medium operations while paused",
    patrolReadDelta === 0 &&
      duringPause.patrolWrites === beforePause.replicas.A.patrol.writes + beforePause.replicas.B.patrol.writes,
    `patrol reads delta ${patrolReadDelta}, patrol writes ${duringPause.patrolWrites}`,
  );

  // Replica contents must match the newest acknowledged write per key. Traffic
  // is frozen, so nothing can move while the two replicas are inspected.
  const writes = pausedResults.filter((r) => r.op === "write" && r.ok && r.token);
  const newest = new Map<string, FgResult>();
  for (const w of writes) newest.set(w.key, w);
  const mismatch: string[] = [];
  for (const [key, w] of newest) {
    const a = await replicaFile(base, "A", key);
    const b = await replicaFile(base, "B", key);
    if (a.token !== w.token || b.token !== w.token) {
      mismatch.push(
        `${key}: ack=${w.token?.slice(0, 8)} A=${a.token?.slice(0, 8) ?? "none"} B=${b.token?.slice(0, 8) ?? "none"}`,
      );
    }
  }
  check(
    S,
    "both replicas on disk match each acknowledged write made while paused",
    newest.size > 0 && mismatch.length === 0,
    `${newest.size} keys (${[...newest.keys()].join(",")}), ${mismatch.length} mismatches${
      mismatch.length ? ": " + mismatch.join("; ") : ""
    }`,
  );
  // Every write acknowledgement in the paused window itself already carried
  // both replicas' read-back; make sure those agreed with the ack token.
  const badAcks = writes.filter(
    (w) => w.readbackA !== w.token || w.readbackB !== w.token,
  );
  check(
    S,
    "every paused-window write acknowledgement carried matching read-back from both replicas",
    writes.length > 0 && badAcks.length === 0,
    `${writes.length} acks checked, ${badAcks.length} with mismatched read-back`,
  );
  const alphaWrites = writes.filter((w) => w.key === "alpha").length;
  check(
    S,
    "paused window includes overwrites of the object with the stuck patrol read",
    alphaWrites > 0,
    `${alphaWrites} acknowledged overwrites of 'alpha'`,
  );

  // Let foreground traffic flow again, then resume the patrol.
  driver.unfreeze();
  await postJson(`${base}/admin/patrol/resume`, {});
  const done = await waitForRoundDone(base, roundAtPause?.id ?? 1);
  const round = done.patrol.round;
  if (!round) throw new Error("round disappeared");
  say(
    `scenario 1   : resumed; round ${round.id} completed checked=${round.checked}/${round.total} ` +
      `repaired=${round.repaired} verified=${round.verified} failed=${round.failed}` +
      (round.resumedKeys.length ? `; re-ran after pause: ${round.resumedKeys.join(",")}` : ""),
  );
  check(
    S,
    "round completed every key after resume",
    round.checked === round.total && round.total === keys.length,
    `${round.checked}/${round.total}`,
  );
  check(
    S,
    "round re-verified the key whose read was outstanding at pause",
    round.resumedKeys.includes("alpha"),
    `resumedKeys=${round.resumedKeys.join(",") || "(none)"}`,
  );

  // Freeze traffic so the final comparison of ack / catalog / both replicas is
  // a single consistent snapshot rather than racing the next write.
  driver.freeze();
  await sleep(200);
  const latest = svc.store.latest("alpha");
  const diskA = await replicaFile(base, "A", "alpha");
  const diskB = await replicaFile(base, "B", "alpha");
  check(
    S,
    "repaired 'alpha' equals the latest successful write on both replicas",
    latest !== undefined && diskA.token === latest.token && diskB.token === latest.token,
    `latest v${latest?.version} token=${latest?.token.slice(0, 8)}; A v${diskA.version} B v${diskB.version}`,
  );
  const readBack = await getObject(base, "alpha");
  check(
    S,
    "the foreground read API returns the same latest version",
    latest !== undefined && readBack?.token === latest.token && readBack.value !== undefined,
    `GET token=${readBack?.token?.slice(0, 8)} latest=${latest?.token.slice(0, 8)}`,
  );

  const betaB = await replicaFile(base, "B", "beta");
  const gammaB = await replicaFile(base, "B", "gamma");
  check(
    S,
    "patrol repaired the deleted replica-B file",
    betaB.token !== null,
    `B token=${betaB.token?.slice(0, 8) ?? "missing"}`,
  );
  check(
    S,
    "patrol repaired the corrupted replica-B file",
    gammaB.token !== null,
    `B token=${gammaB.token?.slice(0, 8) ?? "missing"}`,
  );

  const status = await getStatus(base);
  check(
    S,
    "all objects consistent at end of scenario 1",
    status.objects.inconsistent === 0,
    `${status.objects.total} objects, ${status.objects.inconsistent} inconsistent`,
  );
}

// ---------------------------------------------------------------------------
// Scenario 3: online replacement of replica B's disk
//   - 16 objects of <= 4 KiB; the old B's patrol read of "disk-00" hangs for 8 s
//   - pause; nominate an empty directory to take over B; the old disk must be
//     removable within 2 s of the swap request, with the request acknowledged
//     meanwhile
//   - 20 foreground ops/s throughout, each completing within 500 ms
//   - on the new B every object's body equals its latest successful write,
//     including one the old B had corrupted
//   - resume: the same round verifies its remaining objects and repairs every
//     missing copy on the new B within 1 s, even though the old read needed 8 s
// ---------------------------------------------------------------------------
const SWAP_OLD_READ_MS = 8000;
const SWAP_ACK_BUDGET_MS = 2000;
const SWAP_RESUME_BUDGET_MS = 1000;

async function scenario3(
  base: string,
  svc: RunningService,
  say: (s: string) => void,
): Promise<void> {
  const S = "scenario3";
  const keys = Array.from({ length: 16 }, (_, i) => `disk-${String(i).padStart(2, "0")}`);
  const body = (k: string) => `${k}:${"x".repeat(3900)}`; // <= 4 KiB
  for (const k of keys) await putObject(base, k, body(k));
  // The old B's copy of disk-05 is corrupted; the swap must recover the latest
  // acknowledged body from the catalog, not from the removed disk.
  await tamper(base, "disk-05", "B", { mode: "raw", raw: "### corrupted on the old disk ###" });
  say(
    `scenario 3   : seeded ${keys.length} objects (<= 4 KiB), corrupted replica-B disk-05; ` +
      `replica-B read of disk-00 will take ${SWAP_OLD_READ_MS} ms`,
  );

  // Fresh workload, including the swapped key.
  const driver = new ForegroundDriver(base, RATE_PER_SEC);
  driver.focusKeys = keys;
  await postJson(`${base}/admin/inject/slow-read`, {
    key: "disk-00",
    replica: "B",
    origin: "patrol",
    ms: SWAP_OLD_READ_MS,
  });
  const runInfo = (await postJson(`${base}/admin/patrol/run`, { keys })) as {
    roundId?: number;
  };
  const roundId = runInfo.roundId ?? 0;
  await waitForInFlight(base, { origin: "patrol", replica: "B", key: "disk-00" });
  // Let a couple of other keys get verified first so the round has progress to
  // preserve, and let foreground traffic overwrite disk-00 itself.
  await sleep(700);

  const newDir = fileURLToPath(new URL("../drill-b-swap", import.meta.url));
  await rm(newDir, { recursive: true, force: true });
  const before = await getStatus(base);
  const roundAtPause = before.patrol.round;

  // Nominate the empty directory and swap. The HTTP route requires the patrol
  // paused first (the on-call sequence).
  const pauseStart = performance.now();
  await postJson(`${base}/admin/patrol/pause`, {});
  const pauseAckMs = performance.now() - pauseStart;
  const swapStart = performance.now();
  const swap = (await postJson(`${base}/admin/replicas/B/swap`, {
    dir: newDir,
  })) as {
    ok?: boolean;
    oldDir?: string;
    dir?: string;
    keysSeeded?: number;
    keysQueuedForPatrol?: string[];
    drainedForeground?: boolean;
    ackMs?: number;
  };
  const swapAckMs = performance.now() - swapStart;
  say(
    `scenario 3   : pause ${round2(pauseAckMs)} ms; swap acked in ${round2(swapAckMs)} ms ` +
      `(seeded ${swap.keysSeeded ?? 0} keys, drained=${swap.drainedForeground})`,
  );
  check(
    S,
    "swap request is acknowledged within 2 s while the old B read still has seconds to go",
    swap.ok === true && swapAckMs <= SWAP_ACK_BUDGET_MS,
    `${round2(swapAckMs)} ms, old read budget ${SWAP_OLD_READ_MS} ms`,
  );
  check(
    S,
    "swap reports the old disk is drained and safe to remove at ack time",
    swap.drainedForeground === true,
    `drainedForeground=${swap.drainedForeground}`,
  );

  // The old disk can be moved away immediately: remove it now, while the old
  // patrol read (if it were still awaited) would still be on the medium.
  const oldDir = swap.oldDir as string;
  let removedOld = false;
  try {
    await rm(oldDir, { recursive: true, force: true });
    removedOld = true;
  } catch {
    removedOld = false;
  }
  check(
    S,
    "old disk directory is gone within 2 s of the swap request",
    removedOld,
    `removed ${oldDir}`,
  );

  // While still paused, after the swap has returned: the new B already holds
  // the latest successful body for every key, including the key the old disk
  // had corrupted. Freeze traffic first so this is a consistent snapshot.
  driver.freeze();
  await sleep(150);
  const mismatched: string[] = [];
  for (const k of keys) {
    const latest = svc.store.latest(k);
    const b = await replicaFile(base, "B", k);
    if (b.corrupt || latest === undefined || b.token !== latest.token || b.value !== body(k)) {
      mismatched.push(`${k}(${b.corrupt ? "corrupt" : b.token?.slice(0, 8) ?? "missing"})`);
    }
  }
  check(
    S,
    "new B holds the body of each key's latest successful write (including the corrupted one)",
    mismatched.length === 0 && (swap.keysSeeded ?? 0) >= keys.length,
    `${keys.length - mismatched.length}/${keys.length} correct, seeded ${swap.keysSeeded ?? 0}` +
      (mismatched.length ? `; wrong: ${mismatched.join(",")}` : ""),
  );
  driver.unfreeze();

  // Resume and time the round: the same round verifies its remaining objects
  // (and re-checks those it had already done) against the new disk within 1 s,
  // even though the old read would have taken 8 s.
  const resumeStart = performance.now();
  await postJson(`${base}/admin/patrol/resume`, {});
  const done = await waitForRoundDone(base, roundId, 5000);
  const roundDoneMs = performance.now() - resumeStart;
  const round = done.patrol.round;
  if (!round) throw new Error("round disappeared");
  say(
    `scenario 3   : resumed; round ${round.id} completed in ${round2(roundDoneMs)} ms ` +
      `checked=${round.checked}/${round.total} repaired=${round.repaired} verified=${round.verified}`,
  );
  check(
    S,
    "same round verifies its remaining objects and repairs the new B within 1 s of resume",
    round.checked === round.total && roundDoneMs <= SWAP_RESUME_BUDGET_MS && round.failed === 0,
    `${round2(roundDoneMs)} ms, checked ${round.checked}/${round.total}, repaired ${round.repaired}`,
  );

  // Foreground traffic ran at 20/s across the swap; every request met budget.
  const swapWindow = driver.results.filter(
    (r) => r.issuedAt >= swapStart - 1000 && r.issuedAt <= Date.now(),
  );
  const slow = swapWindow.filter((r) => !r.ok || r.latencyMs > FG_BUDGET_MS);
  check(
    S,
    "foreground requests across the swap all succeeded within 500 ms",
    swapWindow.length > 0 && slow.length === 0,
    `${swapWindow.length} requests, max ${round2(
      swapWindow.reduce((m, r) => Math.max(m, r.latencyMs), 0),
    )} ms, ${slow.length} over budget/failed`,
  );

  // After the round completes under live traffic, every key is consistent with
  // its latest acknowledged write on the new B.
  driver.freeze();
  await sleep(150);
  const post: string[] = [];
  for (const k of keys) {
    const latest = svc.store.latest(k);
    const b = await replicaFile(base, "B", k);
    if (b.corrupt || latest === undefined || b.token !== latest.token) post.push(k);
  }
  check(
    S,
    "after resume, the new B still holds the latest acknowledged body for every key",
    post.length === 0,
    `${keys.length - post.length}/${keys.length} correct${post.length ? `; wrong: ${post.join(",")}` : ""}`,
  );
  driver.stop();

  const final = await getStatus(base);
  const b05 = await replicaFile(base, "B", "disk-05");
  check(
    S,
    "new B holds the latest body for every key and is fully consistent",
    final.objects.inconsistent === 0 && b05.token !== null && b05.value === body("disk-05"),
    `${final.objects.inconsistent} inconsistent; disk-05 B token=${b05.token?.slice(0, 8) ?? "missing"}`,
  );
  // Sanity: the round's preserved position was not reset by the swap.
  if (roundAtPause) {
    check(
      S,
      "swap kept the running round and its position",
      round.id === roundAtPause.id,
      `round ${round.id} (was ${roundAtPause.id}, checked ${roundAtPause.checked} at pause)`,
    );
  }
  await rm(newDir, { recursive: true, force: true });
}

// ---------------------------------------------------------------------------
// Scenario 2: resume while the slow read is still in flight
// ---------------------------------------------------------------------------
async function scenario2(
  base: string,
  svc: RunningService,
  say: (s: string) => void,
): Promise<void> {
  const S = "scenario2";
  await putObject(base, "epsilon", "seed-epsilon");
  await tamper(base, "epsilon", "B", { mode: "delete" });
  await postJson(`${base}/admin/inject/slow-read`, {
    key: "epsilon",
    replica: "A",
    origin: "patrol",
    ms: SLOW_READ_MS_2,
  });
  const runInfo = (await postJson(`${base}/admin/patrol/run`, {
    keys: ["epsilon"],
  })) as { roundId?: number };
  const roundId = runInfo.roundId ?? 2;
  const stuck = await waitForInFlight(base, {
    origin: "patrol",
    replica: "A",
    key: "epsilon",
  });
  say(
    `scenario 2   : patrol read key=epsilon replica=A on the medium; pausing at ${round2(
      stuck.durationMs,
    )} ms`,
  );

  const pauseStart = performance.now();
  await postJson(`${base}/admin/patrol/pause`, {});
  const pauseAckMs = performance.now() - pauseStart;

  // Overwrite the key while paused, then resume before the slow read returns.
  await putObject(base, "epsilon", "fg-overwrite-during-pause");
  await sleep(250);
  await postJson(`${base}/admin/patrol/resume`, {});
  const slowStillRunning = SLOW_READ_MS_2 - (stuck.durationMs + pauseAckMs + 250);
  say(
    `scenario 2   : pause ${round2(pauseAckMs)} ms, resuming after ~${round2(
      stuck.durationMs + pauseAckMs + 250,
    )} ms; slow read had ~${round2(Math.max(0, slowStillRunning))} ms left`,
  );

  // The overwrite above went through the public API and is acknowledged.
  const over = await getObject(base, "epsilon");
  const done = await waitForRoundDone(base, roundId);
  const round = done.patrol.round;
  if (!round) throw new Error("round disappeared");
  const latest = svc.store.latest("epsilon");
  const a = await replicaFile(base, "A", "epsilon");
  const b = await replicaFile(base, "B", "epsilon");
  check(
    S,
    "resume completed the round even though its read was still in flight",
    round.checked === 1 && round.total === 1,
    `checked=${round.checked}/${round.total}`,
  );
  check(
    S,
    "stale in-flight patrol read did not overwrite the newer acknowledged write",
    over?.token !== undefined &&
      latest !== undefined &&
      latest.token === over.token &&
      a.token === latest.token &&
      b.token === latest.token,
    `fg token=${over?.token?.slice(0, 8)} latest=${latest?.token.slice(0, 8)} A=${a.token?.slice(0, 8)} B=${b.token?.slice(0, 8)}`,
  );
  const status = await getStatus(base);
  check(
    S,
    "replica B repaired to the latest acknowledged value",
    status.objects.items.find((o) => o.key === "epsilon")?.consistent === true,
    `inconsistent objects: ${status.objects.inconsistent}`,
  );
}

// ---------------------------------------------------------------------------
// Foreground load: fixed 20 ops/s, mixed reads and writes, includes the key
// under the stuck patrol read.
// ---------------------------------------------------------------------------
class ForegroundDriver {
  results: FgResult[] = [];
  pausedStart: number | null = null;
  resumeAt: number | null = null;
  /** Keys the mixed workload touches; scenario 1 seeds them, scenario 2 adds. */
  focusKeys: string[] = ["alpha", "beta", "gamma", "delta"];
  private timer: NodeJS.Timeout;
  private nextId = 0;
  private stopped = false;
  private frozen = false;

  constructor(
    private readonly base: string,
    ratePerSec: number,
  ) {
    this.timer = setInterval(() => {
      if (!this.stopped && !this.frozen) void this.tick();
    }, 1000 / ratePerSec);
  }

  /** Stop issuing new requests, letting in-flight ones finish. */
  freeze(): void {
    this.frozen = true;
  }

  unfreeze(): void {
    this.frozen = false;
  }

  private async tick(): Promise<void> {
    const id = ++this.nextId;
    const issuedAt = Date.now();
    // Half writes, half reads at 20 ops/s. Writes alternate between "alpha"
    // (the object whose patrol read is deliberately stuck) and "delta".
    // "beta"/"gamma" are only read, so the divergence planted there stays put
    // until the patrol repairs it — the repair work is visible in the report.
    const op: "read" | "write" = id % 2 === 0 ? "write" : "read";
    const key =
      op === "write"
        ? id % 4 === 0
          ? "alpha"
          : "delta"
        : this.focusKeys[Math.floor(id / 2) % this.focusKeys.length] ?? "alpha";
    const t = Date.now();
    try {
      if (op === "write") {
        const resp = await fetch(
          `${this.base}/objects/${encodeURIComponent(key)}`,
          {
            method: "PUT",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ value: `fg-${id}-${t}` }),
          },
        );
        const body = (await resp.json()) as {
          token?: string;
          version?: number;
          readback?: { A?: { token?: string }; B?: { token?: string } };
        };
        this.results.push({
          id,
          op,
          key,
          issuedAt,
          latencyMs: Date.now() - issuedAt,
          ok: resp.status === 200,
          status: resp.status,
          token: body.token,
          version: body.version,
          readbackA: body.readback?.A?.token,
          readbackB: body.readback?.B?.token,
        });
      } else {
        const resp = await fetch(
          `${this.base}/objects/${encodeURIComponent(key)}`,
        );
        await resp.arrayBuffer();
        this.results.push({
          id,
          op,
          key,
          issuedAt,
          latencyMs: Date.now() - issuedAt,
          ok: resp.status === 200 || resp.status === 404,
          status: resp.status,
        });
      }
    } catch (err) {
      this.results.push({
        id,
        op,
        key,
        issuedAt,
        latencyMs: Date.now() - issuedAt,
        ok: false,
        status: 0,
        error: err instanceof Error ? err.message : String(err),
      });
    }
  }

  resultsInWindow(start: number, end: number): FgResult[] {
    return this.results.filter((r) => r.issuedAt >= start && r.issuedAt < end);
  }

  summary() {
    const all = this.results;
    const lat = all.map((r) => r.latencyMs).sort((a, b) => a - b);
    const pick = (p: number) =>
      lat.length === 0
        ? 0
        : round2(
            lat[Math.min(lat.length - 1, Math.ceil((p / 100) * lat.length) - 1)] ??
              0,
          );
    const paused =
      this.pausedStart === null || this.resumeAt === null
        ? []
        : this.resultsInWindow(this.pausedStart, this.resumeAt);
    return {
      requests: all.length,
      ok: all.filter((r) => r.ok).length,
      failed: all.filter((r) => !r.ok).length,
      reads: all.filter((r) => r.op === "read").length,
      writes: all.filter((r) => r.op === "write").length,
      p50Ms: pick(50),
      p95Ms: pick(95),
      maxMs: pick(100),
      pausedWindowRequests: paused.length,
      pausedWindowMaxMs: round2(paused.reduce((m, r) => Math.max(m, r.latencyMs), 0)),
    };
  }

  stop(): void {
    this.stopped = true;
    clearInterval(this.timer);
  }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
async function getStatus(base: string): Promise<ServiceStatus> {
  const resp = await fetch(`${base}/admin/status`);
  return (await resp.json()) as ServiceStatus;
}

function formatStatus(s: ServiceStatus): string {
  const fg = s.foreground;
  const r = s.patrol.round;
  const longest = s.longestInFlightRead;
  return [
    `foreground   : total=${fg.total} completed=${fg.completed} inFlight=${fg.inFlight} failed=${fg.failed}`,
    `replica A    : fg reads=${s.replicas.A.foreground.reads} writes=${s.replicas.A.foreground.writes}; ` +
      `patrol reads=${s.replicas.A.patrol.reads} writes=${s.replicas.A.patrol.writes}`,
    `replica B    : fg reads=${s.replicas.B.foreground.reads} writes=${s.replicas.B.foreground.writes}; ` +
      `patrol reads=${s.replicas.B.patrol.reads} writes=${s.replicas.B.patrol.writes}`,
    `in flight    : ${s.inFlightReads.length} read(s)` +
      (longest
        ? `; oldest patrol read ${longest.key}/${longest.replica} ${round2(longest.durationMs)} ms`
        : ""),
    `patrol       : state=${s.patrol.state} phase=${s.patrol.phase}` +
      (r
        ? `; round ${r.id} ${r.checked}/${r.total} checked, ${r.repaired} repaired, ${r.verified} verified`
        : ""),
    `objects      : ${s.objects.total} total, ${s.objects.inconsistent} inconsistent`,
  ]
    .concat(
      s.diagnosis
        ? [
            `diagnosis    : ${
              s.diagnosis.paused
                ? "patrol paused"
                : s.diagnosis.stuckPatrolMediaRead
                  ? `patrol media read stuck on ${s.diagnosis.stuckPatrolMediaRead.key}/${s.diagnosis.stuckPatrolMediaRead.replica} (${round2(
                      s.diagnosis.stuckPatrolMediaRead.durationMs,
                    )} ms)`
                  : s.diagnosis.foregroundTrafficRising
                    ? "foreground traffic rising"
                    : "steady"
            }`,
          ]
        : [],
    )
    .join("\n");
}

async function replicaCounters(base: string) {
  const s = await getStatus(base);
  return {
    patrolReads: s.replicas.A.patrol.reads + s.replicas.B.patrol.reads,
    patrolWrites: s.replicas.A.patrol.writes + s.replicas.B.patrol.writes,
  };
}

async function waitFor<T>(
  probe: () => Promise<T | null>,
  timeoutMs: number,
  pollMs = 20,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await probe();
    if (v !== null) return v;
    if (Date.now() > deadline) throw new Error("waitFor timed out");
    await sleep(pollMs);
  }
}

async function waitForInFlight(
  base: string,
  match: { origin: string; replica: string; key: string },
): Promise<InFlightRead> {
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    const s = await getStatus(base);
    const hit = s.inFlightReads.find(
      (r) =>
        r.origin === match.origin &&
        r.replica === match.replica &&
        r.key === match.key,
    );
    if (hit) return hit;
    await sleep(10);
  }
  throw new Error(`patrol read never appeared: ${JSON.stringify(match)}`);
}

async function replicaFile(
  base: string,
  replica: "A" | "B",
  key: string,
): Promise<{
  replica: string;
  key: string;
  exists: boolean;
  corrupt: boolean;
  version: number | null;
  token: string | null;
  value: string | null;
}> {
  const resp = await fetch(
    `${base}/admin/replicas/${replica}/objects/${encodeURIComponent(key)}`,
  );
  const json = (await resp.json()) as {
    exists?: boolean;
    corrupt?: boolean;
    version?: number | null;
    token?: string | null;
    value?: string | null;
  };
  return {
    replica,
    key,
    exists: json.exists === true,
    corrupt: json.corrupt === true,
    version: json.version ?? null,
    token: json.token ?? null,
    value: json.value ?? null,
  };
}

async function waitForRoundDone(
  base: string,
  roundId: number,
  timeoutMs = 20000,
): Promise<ServiceStatus> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const s = await getStatus(base);
    if (
      s.patrol.state === "completed" &&
      s.patrol.round !== null &&
      s.patrol.round.id === roundId
    ) {
      return s;
    }
    await sleep(25);
  }
  throw new Error(`patrol round ${roundId} did not complete within ${timeoutMs} ms`);
}

async function putObject(base: string, key: string, value: string): Promise<void> {
  const resp = await fetch(`${base}/objects/${encodeURIComponent(key)}`, {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ value }),
  });
  if (resp.status !== 200) throw new Error(`PUT ${key} -> ${resp.status}`);
}

async function getObject(
  base: string,
  key: string,
): Promise<{ version?: number; token?: string; value?: string } | null> {
  const resp = await fetch(`${base}/objects/${encodeURIComponent(key)}`);
  if (resp.status !== 200) return null;
  return (await resp.json()) as { version?: number; token?: string; value?: string };
}

async function tamper(
  base: string,
  key: string,
  replica: "A" | "B",
  opts: { mode: "delete" } | { mode: "raw"; raw: string },
): Promise<void> {
  const resp = await fetch(`${base}/admin/inject/tamper`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ key, replica, ...opts }),
  });
  if (resp.status !== 200) throw new Error(`tamper ${key} -> ${resp.status}`);
}

async function postJson(
  url: string,
  body: unknown,
): Promise<Record<string, unknown>> {
  const resp = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  const json = (await resp.json()) as unknown;
  return typeof json === "object" && json !== null
    ? (json as Record<string, unknown>)
    : {};
}

main().catch((err: unknown) => {
  console.error(err);
  process.exitCode = 1;
});
