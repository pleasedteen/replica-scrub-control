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

  await test("disk swap: stale run is abandoned and old disk becomes unreferenced fast", async () => {
    const r = await rig();
    try {
      const keys = Array.from({ length: 16 }, (_, i) => `obj${String(i).padStart(2, "0")}`);
      for (const k of keys) await write(r, k, `body-${k}`);
      // Corrupt one secondary file so the swap must recover it from the catalog.
      await r.b.writeRaw("obj03", "%%% corrupt %%%");
      // A patrol read parked on B for 8 s models a hung old disk.
      r.b.injectReadDelay({ key: "obj00", origin: "patrol", ms: 8000 });
      const { roundId } = r.patrol.run(keys);
      await sleep(30);
      r.patrol.requestPause();
      await r.patrol.awaitQuiescent(200);

      const newDir = join(r.dir, "b-new");
      const genBefore = r.b.currentGeneration;
      const t0 = performance.now();
      const retarget = await r.b.retarget(newDir, 400);
      const swapMs = performance.now() - t0;
      assert.equal(retarget.drained, true);
      assert.ok(swapMs < 2000, `swap took ${swapMs} ms`);
      assert.equal(r.b.dir, newDir);
      assert.equal(retarget.generation, genBefore + 1);
      assert.equal(r.b.currentGeneration, genBefore + 1);

      r.patrol.noteStorageSwap();
      const resumeAt = performance.now();
      r.patrol.resume();
      await waitRound(r, roundId, 2000);
      const roundDoneMs = performance.now() - resumeAt;
      assert.ok(roundDoneMs < 1000, `round finished ${roundDoneMs} ms after resume`);
      // Every object is present on the new B with the latest acknowledged body.
      for (const k of keys) {
        const latest = r.store.latest(k);
        const b = await r.b.readDirect(k, "foreground");
        assert.equal(b.parsed?.token, latest?.token, `${k} on new B`);
        assert.equal(b.parsed?.body, `body-${k}`);
      }
      // The corrupted object was restored from the catalog, not the old disk.
      const repaired = await r.b.readDirect("obj03", "foreground");
      assert.equal(repaired.parsed?.body, "body-obj03");
      assert.equal(r.patrol.progress().round?.checked, keys.length);
    } finally {
      await r.close();
    }
  });

  await test("disk swap: foreground writes never split across old and new disk", async () => {
    const r = await rig();
    try {
      await write(r, "hot", "seed");
      const newDir = join(r.dir, "b-new-2");
      const writes = Array.from({ length: 40 }, (_, i) =>
        r.store.runForegroundMutation(() => write(r, "hot", `w${i}`)),
      );
      const swap = r.store.runStorageSwap(() => r.b.retarget(newDir, 400));
      const [acks] = await Promise.all([Promise.all(writes), swap]);
      const latest = acks.reduce((x, y) => (y.version > x.version ? y : x));
      // Every acknowledged write landed fully on replica A; the new B starts
      // empty, but A never lost a write and the catalog names the newest one.
      assert.equal(r.store.latest("hot")?.token, latest.token);
      const a = await r.a.readDirect("hot", "foreground");
      assert.equal(a.parsed?.token, latest.token);
      assert.equal(a.parsed?.body, latest.readback.A.body);
      const bBefore = await r.b.readDirect("hot", "foreground");
      assert.equal(bBefore.exists, false, "new B starts empty");
      // The patrol rebuilds B from the catalog.
      const { roundId } = r.patrol.run(["hot"]);
      await waitRound(r, roundId);
      const b = await r.b.readDirect("hot", "foreground");
      assert.equal(b.parsed?.token, latest.token);
      assert.equal(b.parsed?.body, latest.readback.A.body);
    } finally {
      await r.close();
    }
  });

  console.log("");
  console.log(`tests: ${passed} passed, ${failures.length} failed`);
  if (failures.length > 0) process.exitCode = 1;
}

main().catch((err: unknown) => {
  console.error(err);
  process.exitCode = 1;
});
