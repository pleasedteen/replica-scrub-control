/**
 * Deterministic in-process unit/integration checks for the service internals.
 * These complement the operational drill by covering replay/restart-ish and
 * concurrency corner cases that the drill does not exercise.
 *
 * Run: npm run test
 */
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ReplicaMetrics } from "../src/metrics.js";
import { Replica } from "../src/replica.js";
import { ObjectStore } from "../src/store.js";
import { Patrol } from "../src/patrol.js";
import { sleep } from "../src/util.js";

let passed = 0;
const failures: string[] = [];

async function test(name: string, fn: () => Promise<void>): Promise<void> {
  try {
    await fn();
    passed += 1;
    console.log(`PASS  ${name}`);
  } catch (err) {
    failures.push(name);
    console.log(`FAIL  ${name}`);
    console.log(`      ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  }
}

interface Rig {
  dir: string;
  store: ObjectStore;
  patrol: Patrol;
  metrics: ReplicaMetrics;
  a: Replica;
  b: Replica;
  close: () => Promise<void>;
}

async function rig(): Promise<Rig> {
  const dir = await mkdtemp(join(tmpdir(), "dr-subtest-"));
  const metrics = new ReplicaMetrics();
  const a = new Replica("A", join(dir, "a"), metrics);
  const b = new Replica("B", join(dir, "b"), metrics);
  await Promise.all([a.init(), b.init()]);
  const store = new ObjectStore(a, b);
  const patrol = new Patrol(a, b, store);
  return {
    dir,
    store,
    patrol,
    metrics,
    a,
    b,
    close: async () => {
      await rm(dir, { recursive: true, force: true });
    },
  };
}

async function write(r: Rig, key: string, value: string) {
  return r.store.withKey(key, () => r.store.writeBothLocked(key, value));
}

async function waitRound(r: Rig, id: number, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const p = r.patrol.progress();
    if (p.state === "completed" && p.round?.id === id) return;
    await sleep(5);
  }
  throw new Error(`round ${id} did not complete`);
}

async function main(): Promise<void> {
  await test("write is acknowledged only with both replicas holding the token", async () => {
    const r = await rig();
    try {
      const ack = await write(r, "k", "v1");
      assert.equal(ack.readback.A.token, ack.token);
      assert.equal(ack.readback.B.token, ack.token);
      const a = await r.a.readDirect("k", "foreground");
      const b = await r.b.readDirect("k", "foreground");
      assert.equal(a.parsed?.token, ack.token);
      assert.equal(b.parsed?.token, ack.token);
      assert.equal(a.parsed?.body, "v1");
    } finally {
      await r.close();
    }
  });

  await test("concurrent overwrites are serialized; last ack wins on both replicas", async () => {
    const r = await rig();
    try {
      const acks = await Promise.all(
        Array.from({ length: 32 }, (_, i) => write(r, "hot", `v${i}`)),
      );
      const latest = acks.reduce((x, y) => (y.version > x.version ? y : x));
      assert.equal(r.store.latest("hot")?.token, latest.token);
      const a = await r.a.readDirect("hot", "foreground");
      const b = await r.b.readDirect("hot", "foreground");
      assert.equal(a.parsed?.token, latest.token);
      assert.equal(b.parsed?.token, latest.token);
      assert.equal(new Set(acks.map((x) => x.version)).size, acks.length);
    } finally {
      await r.close();
    }
  });

  await test("patrol repairs a missing secondary and a corrupt secondary", async () => {
    const r = await rig();
    try {
      const k1 = await write(r, "missing-b", "m");
      const k2 = await write(r, "corrupt-b", "c");
      await r.b.remove("missing-b");
      await r.b.writeRaw("corrupt-b", "not json at all");
      const { roundId } = r.patrol.run(["missing-b", "corrupt-b"]);
      await waitRound(r, roundId);
      const b1 = await r.b.readDirect("missing-b", "foreground");
      const b2 = await r.b.readDirect("corrupt-b", "foreground");
      assert.equal(b1.parsed?.token, k1.token);
      assert.equal(b2.parsed?.token, k2.token);
      const p = r.patrol.progress();
      assert.equal(p.round?.repaired, 2);
    } finally {
      await r.close();
    }
  });

  await test("stale patrol read never reverts a newer acknowledged write", async () => {
    const r = await rig();
    try {
      const first = await write(r, "race", "old");
      // Make the patrol's primary read slow; write a newer value while it is
      // on the medium; then let the patrol finish.
      r.a.injectReadDelay({ key: "race", origin: "patrol", ms: 150 });
      const { roundId } = r.patrol.run(["race"]);
      await sleep(20);
      const newer = await write(r, "race", "new");
      assert.notEqual(newer.token, first.token);
      await waitRound(r, roundId);
      const a = await r.a.readDirect("race", "foreground");
      const b = await r.b.readDirect("race", "foreground");
      assert.equal(a.parsed?.token, newer.token);
      assert.equal(b.parsed?.token, newer.token);
      assert.equal(a.parsed?.body, "new");
    } finally {
      await r.close();
    }
  });

  await test("pause during a slow read: no new patrol medium ops, no replica writes", async () => {
    const r = await rig();
    try {
      await write(r, "p", "v");
      r.a.injectReadDelay({ key: "p", origin: "patrol", ms: 200 });
      const { roundId } = r.patrol.run(["p"]);
      await sleep(30);
      const readsBefore = r.metrics.snapshot().A.patrol.reads;
      const writesBefore =
        r.metrics.snapshot().A.patrol.writes + r.metrics.snapshot().B.patrol.writes;
      r.patrol.requestPause();
      const drain = await r.patrol.awaitQuiescent(400);
      assert.equal(drain.quiescent, true);
      await sleep(300); // let the in-flight slow read return
      const mid = r.metrics.snapshot();
      assert.equal(mid.A.patrol.reads, readsBefore);
      assert.equal(mid.A.patrol.writes + mid.B.patrol.writes, writesBefore);
      assert.equal(r.patrol.progress().round?.checked, 0);
      r.patrol.resume();
      await waitRound(r, roundId);
      assert.equal(r.patrol.progress().round?.checked, 1);
      assert.deepEqual(r.patrol.progress().round?.resumedKeys, ["p"]);
    } finally {
      await r.close();
    }
  });

  await test("resume mid-read: result discarded and key re-verified to latest write", async () => {
    const r = await rig();
    try {
      const seed = await write(r, "q", "seed");
      r.a.injectReadDelay({ key: "q", origin: "patrol", ms: 250 });
      const { roundId } = r.patrol.run(["q"]);
      await sleep(30);
      r.patrol.requestPause();
      await r.patrol.awaitQuiescent(200);
      const newer = await write(r, "q", "newer"); // client overwrite while paused
      r.patrol.resume(); // still before the slow read returns
      assert.notEqual(newer.token, seed.token);
      await waitRound(r, roundId);
      const a = await r.a.readDirect("q", "foreground");
      const b = await r.b.readDirect("q", "foreground");
      assert.equal(a.parsed?.token, newer.token);
      assert.equal(b.parsed?.token, newer.token);
    } finally {
      await r.close();
    }
  });

  await test("pause is idempotent and resume resumes an in-progress round", async () => {
    const r = await rig();
    try {
      for (const k of ["x", "y", "z"]) await write(r, k, k);
      const { roundId } = r.patrol.run();
      r.patrol.requestPause();
      const again = r.patrol.requestPause();
      assert.equal(again.alreadyPaused, true);
      assert.equal(r.patrol.progress().pauseCount, 1);
      await r.patrol.awaitQuiescent(100);
      await sleep(20);
      const stillPaused = r.patrol.progress();
      assert.equal(stillPaused.state, "paused");
      r.patrol.resume();
      const againResume = r.patrol.resume();
      assert.equal(againResume.alreadyRunning, true);
      assert.equal(r.patrol.progress().resumeCount, 1);
      await waitRound(r, roundId);
      const p = r.patrol.progress();
      assert.equal(p.round?.checked, 3);
      assert.equal(p.state, "completed");
    } finally {
      await r.close();
    }
  });

  await test("unacknowledged write failure leaves no catalog entry", async () => {
    const r = await rig();
    try {
      // Make replica B's directory unwritable-ish by pointing a fresh store at
      // a path that cannot be created (a file pretending to be a directory).
      const broken = new Replica("B", join(r.dir, "a", "k"), r.metrics);
      const store = new ObjectStore(r.a, broken);
      await assert.rejects(
        store.withKey("k", () => store.writeBothLocked("k", "v")),
      );
      assert.equal(store.latest("k"), undefined);
    } finally {
      await r.close();
    }
  });

  await test("repair chooses the catalog's latest acknowledged value", async () => {
    const r = await rig();
    try {
      const v1 = await write(r, "hist", "one");
      const v2 = await write(r, "hist", "two");
      assert.ok(v2.version > v1.version);
      // Replica B is stale at v1 (simulate a write that only reached A).
      await r.b.writeRaw(
        "hist",
        JSON.stringify({
          version: v1.version,
          token: v1.token,
          writtenAt: v1.writtenAt,
          body: "one",
        }),
      );
      const { roundId } = r.patrol.run(["hist"]);
      await waitRound(r, roundId);
      const b = await r.b.readDirect("hist", "foreground");
      assert.equal(b.parsed?.token, v2.token);
      assert.equal(b.parsed?.body, "two");
    } finally {
      await r.close();
    }
  });

  await test("pause before a round starts blocks run()", async () => {
    const r = await rig();
    try {
      await write(r, "s", "v");
      r.patrol.requestPause();
      assert.throws(() => r.patrol.run(), /paused/);
      r.patrol.resume();
      const { roundId } = r.patrol.run();
      await waitRound(r, roundId);
    } finally {
      await r.close();
    }
  });

  // -------------------------------------------------------------------
  // Restoring the secondary from an old backup, then a full round.
  // -------------------------------------------------------------------

  await test("discovered round fills B's gaps, updates stale B, drops B-only leftovers", async () => {
    const r = await rig();
    try {
      // A has keep/stale; the old backup B has stale (older), orphan-only,
      // and lacks "missing".
      const keep = await write(r, "keep", "k");
      const staleV1 = await write(r, "stale", "one");
      await r.b.writeRaw(
        "stale",
        JSON.stringify({ ...staleV1, body: "old-backup" }),
      );
      // A newer acknowledged write for "stale"; simulate it only ever reached
      // A by writing directly through the store-less replica path.
      await r.a.writeRaw(
        "stale",
        JSON.stringify({
          version: 2,
          token: "newer-token",
          writtenAt: new Date().toISOString(),
          body: "two",
        }),
      );
      await r.b.writeRaw(
        "orphan-only",
        JSON.stringify({
          version: 1,
          token: "ghost",
          writtenAt: new Date().toISOString(),
          body: "ghost",
        }),
      );
      // "missing" exists in A but not B, and is unknown to the catalog.
      await r.a.writeRaw(
        "missing",
        JSON.stringify({
          version: 1,
          token: "a-only",
          writtenAt: new Date().toISOString(),
          body: "a-only",
        }),
      );

      const { roundId } = r.patrol.run(); // discovery mode
      await waitRound(r, roundId);

      const bKeep = await r.b.readDirect("keep", "foreground");
      const bMissing = await r.b.readDirect("missing", "foreground");
      const bOrphan = await r.b.readDirect("orphan-only", "foreground");
      const bStale = await r.b.readDirect("stale", "foreground");
      assert.equal(bKeep.parsed?.token, keep.token);
      assert.equal(bMissing.parsed?.token, "a-only");
      assert.equal(bOrphan.exists, false, "B-only leftover must be removed");
      // The catalog wins over a stale/out-of-band newer file on A.
      assert.equal(bStale.parsed?.token, staleV1.token);

      const p = r.patrol.progress();
      assert.ok(p.round?.cleanedKeys.includes("orphan-only"));
      assert.equal(p.round?.cleaned, 1);
      assert.equal(p.round?.failed, 0);
    } finally {
      await r.close();
    }
  });

  await test("unreadable primary body: B is kept and the key is listed for review", async () => {
    const r = await rig();
    try {
      const good = await write(r, "good", "g");
      const reviewed = await write(r, "review", "b-value");
      // A's file for "review" is present but not a valid value.
      await r.a.writeRaw("review", "*** unreadable primary ***");
      const { roundId } = r.patrol.run(["good", "review"]);
      await waitRound(r, roundId);

      // B keeps its previous acknowledged copy; the key is listed.
      const b = await r.b.readDirect("review", "foreground");
      assert.equal(b.exists, true);
      assert.equal(b.parsed?.token, reviewed.token);
      assert.equal(b.parsed?.body, "b-value");
      const p = r.patrol.progress();
      assert.deepEqual(p.round?.pendingReviewKeys, ["review"]);
      assert.equal(p.round?.pendingReview?.[0]?.key, "review");
      assert.equal(p.round?.failed, 0);
      // Other keys still processed normally.
      assert.equal(p.state, "completed");
      assert.equal(p.round?.verified, 1);
      const bGood = await r.b.readDirect("good", "foreground");
      assert.equal(bGood.parsed?.token, good.token);
    } finally {
      await r.close();
    }
  });

  await test("an acknowledged overwrite resolves a pending-review key on the next round", async () => {
    const r = await rig();
    try {
      await write(r, "fixme", "b-value");
      await r.a.writeRaw("fixme", "garbage");
      const first = r.patrol.run(["fixme"]);
      await waitRound(r, first.roundId);
      assert.deepEqual(r.patrol.progress().round?.pendingReviewKeys, ["fixme"]);

      // The client repairs A through the public write path; the replacement
      // lands on both replicas before the next round.
      const newer = await write(r, "fixme", "client-fix");
      const second = r.patrol.run(["fixme"]);
      await waitRound(r, second.roundId);
      const a = await r.a.readDirect("fixme", "foreground");
      const b = await r.b.readDirect("fixme", "foreground");
      assert.equal(a.parsed?.token, newer.token);
      assert.equal(b.parsed?.token, newer.token);
      const p = r.patrol.progress();
      assert.deepEqual(p.round?.pendingReviewKeys, []);
    } finally {
      await r.close();
    }
  });

  await test(
    "256 keys, 2 pending: reads after the public 'only these remain' view are <= 12",
    async () => {
      const r = await rig();
      try {
        const total = 256;
        for (let i = 0; i < total; i++) {
          await write(r, `k${String(i).padStart(3, "0")}`, `v${i}`);
        }
        const pendingKeys = ["k010", "k200"];
        for (const k of pendingKeys) await r.a.writeRaw(k, "unreadable");

        const { roundId } = r.patrol.run();
        let firstSeen: { reads: number } | null = null;
        const deadline = Date.now() + 30000;
        while (Date.now() < deadline) {
          const p = r.patrol.progress();
          // First public view in which those two keys are the only ones left.
          if (
            p.round &&
            p.round.remaining === 2 &&
            p.round.pendingReviewKeys.length === 2
          ) {
            const m = r.metrics.snapshot();
            firstSeen = {
              reads:
                m.A.patrol.reads +
                m.A.patrol.readFailures +
                m.B.patrol.reads +
                m.B.patrol.readFailures,
            };
            break;
          }
          if (p.state === "completed") break;
          // setImmediate polls faster than a 1 ms timer and catches the short
          // window between the last scan and the two confirmation reads.
          await new Promise<void>((resolve) => setImmediate(resolve));
        }
        assert.ok(firstSeen, "the public progress never showed only the 2 keys");
        await waitRound(r, roundId, 30000);
        const m = r.metrics.snapshot();
        const after =
          m.A.patrol.reads +
          m.A.patrol.readFailures +
          m.B.patrol.reads +
          m.B.patrol.readFailures;
        assert.ok(
          after - firstSeen.reads <= 12,
          `patrol reads after first display: ${after - firstSeen.reads}`,
        );
        const p = r.patrol.progress();
        assert.deepEqual(p.round?.pendingReviewKeys.sort(), pendingKeys);
        assert.equal(p.round?.failed, 0);
      } finally {
        await r.close();
      }
    },
  );

  await test(
    "during pending review, foreground small reads/writes keep succeeding at 20/s",
    async () => {
      const r = await rig();
      try {
        const pending = await write(r, "pending", "keep-me");
        await r.a.writeRaw("pending", "unreadable");
        // Make the confirmation read slow so the review window is observable.
        r.a.injectReadDelay({ key: "pending", origin: "patrol", ms: 400 });
        const { roundId } = r.patrol.run(["pending"]);

        let ok = 0;
        let failed = 0;
        const ops: Promise<void>[] = [];
        const until = Date.now() + 1000;
        while (Date.now() < until) {
          const issued = Date.now();
          const key = `fg-${Math.floor((issued - until) / 50)}`;
          ops.push(
            (async () => {
              try {
                const ack = await write(r, key, "fg");
                const a = await r.a.readDirect(key, "foreground");
                const b = await r.b.readDirect(key, "foreground");
                if (
                  ack.readback.A.token === ack.token &&
                  ack.readback.B.token === ack.token &&
                  a.parsed?.token === ack.token &&
                  b.parsed?.token === ack.token
                ) {
                  ok += 1;
                } else {
                  failed += 1;
                }
              } catch {
                failed += 1;
              }
            })(),
          );
          await sleep(50);
        }
        await Promise.all(ops);
        assert.equal(failed, 0, `${failed} foreground ops failed`);
        assert.ok(ok >= 15, `only ${ok} foreground ops completed`);
        await waitRound(r, roundId);
        const b = await r.b.readDirect("pending", "foreground");
        assert.equal(b.parsed?.token, pending.token);
      } finally {
        await r.close();
      }
    },
  );

  console.log("");
  console.log(`tests: ${passed} passed, ${failures.length} failed`);
  if (failures.length > 0) process.exitCode = 1;
}

main().catch((err: unknown) => {
  console.error(err);
  process.exitCode = 1;
});
