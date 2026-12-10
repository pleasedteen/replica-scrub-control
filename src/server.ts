import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { mkdir, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { ForegroundMetrics, ReplicaMetrics } from "./metrics.js";
import { Mutex } from "./locks.js";
import { Replica } from "./replica.js";
import { ObjectStore } from "./store.js";
import { Patrol } from "./patrol.js";
import { nowIso, round2 } from "./util.js";

export interface ServiceOptions {
  host?: string;
  port?: number;
  dataDir?: string;
}

export interface SwapResult {
  ok: true;
  replica: "B";
  swapped: true;
  oldDir: string;
  dir: string;
  generation: number;
  keysSeeded: number;
  keysQueuedForPatrol: string[];
  patrolEpoch: number;
  drainedForeground: boolean;
  cancelledSlowReads: number;
  ackMs: number;
  safeToRemoveOldDir: boolean;
}

export interface SwapOptions {
  /** Empty directory to take over as replica B. Omitted: mint a fresh one. */
  dir?: string;
  /**
   * Pause the patrol automatically if it is not already paused. Defaults to
   * true: the operator's intent is "stop patrol work on the old disk and take
   * it away", so requiring a separate pause call first would add a failure
   * mode. Set false to demand an explicit pause.
   */
  pausePatrol?: boolean;
}

export interface RunningService {
  url: string;
  port: number;
  dataDir: string;
  store: ObjectStore;
  patrol: Patrol;
  replicaMetrics: ReplicaMetrics;
  fgMetrics: ForegroundMetrics;
  replicaA: Replica;
  replicaB: Replica;
  /** Online replacement of replica B's disk; shared by the HTTP route. */
  swapReplicaBDisk: (opts?: SwapOptions) => Promise<SwapResult>;
  close: () => Promise<void>;
}

interface JsonBody {
  [k: string]: unknown;
}

interface SwapRecord {
  swappedAt: string;
  previousDir: string;
  dir: string;
  generation: number;
  drained: boolean;
  keysSeeded: number;
  patrolEpoch: number;
}

/** Upper bound on how long a swap waits for in-flight foreground writes. */
const SWAP_DRAIN_BUDGET_MS = 400;

/** An error carrying the HTTP status the route should report. */
function httpError(code: number, message: string): Error {
  const err = new Error(message) as Error & { code: number };
  err.code = code;
  return err;
}

/**
 * Pick the first of `names` present in the body. Reports whether any was
 * present and, if so, the string value (undefined when a non-string was given,
 * which the caller treats as a bad request).
 */
function firstString(
  body: JsonBody,
  names: string[],
): { present: boolean; value: string | undefined } {
  for (const name of names) {
    if (body[name] !== undefined) {
      const raw = body[name];
      if (typeof raw !== "string" || raw.trim() === "") {
        return { present: true, value: undefined };
      }
      return { present: true, value: raw };
    }
  }
  return { present: false, value: undefined };
}

export async function startService(opts: ServiceOptions = {}): Promise<RunningService> {
  const host = opts.host ?? "127.0.0.1";
  const dataDir = opts.dataDir ?? (await mkdtemp(join(tmpdir(), "dual-replica-")));
  const replicaMetrics = new ReplicaMetrics();
  const fgMetrics = new ForegroundMetrics();
  const replicaA = new Replica("A", join(dataDir, "replica-a"), replicaMetrics);
  const replicaB = new Replica("B", join(dataDir, "replica-b"), replicaMetrics);
  await Promise.all([replicaA.init(), replicaB.init()]);
  const store = new ObjectStore(replicaA, replicaB);
  const patrol = new Patrol(replicaA, replicaB, store);
  let swapCount = 0;
  let lastSwap: SwapRecord | null = null;
  /** Serializes swap requests so two operators cannot interleave cutovers. */
  const swapGate = new Mutex();

  const server = createServer((req, res) => {
    handle(req, res).catch((err: unknown) => {
      const message = err instanceof Error ? err.message : String(err);
      if (!res.headersSent) {
        res.writeHead(500, { "content-type": "application/json" });
      }
      res.end(JSON.stringify({ error: message }));
    });
  });

  const port = await listen(server, host, opts.port ?? 0);

  async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? "/", `http://${host}:${port}`);
    const path = url.pathname;
    const method = req.method ?? "GET";

    // ---- Foreground object API -------------------------------------------
    if (path.startsWith("/objects/") && path.length > "/objects/".length) {
      const key = decodeURIComponent(path.slice("/objects/".length));
      if (method === "GET") return readObject(key, res);
      if (method === "PUT") return writeObject(key, req, res);
      if (method === "DELETE") return deleteObject(key, res);
      return sendJson(res, 405, { error: "method not allowed" });
    }

    // ---- Admin: patrol control ------------------------------------------
    if (path === "/admin/patrol/run" && method === "POST") {
      const body = await readJson(req);
      const keys = Array.isArray(body.keys) ? body.keys.map(String) : undefined;
      try {
        const out = patrol.run(keys);
        return sendJson(res, 202, out);
      } catch (err) {
        return sendJson(res, 409, {
          error: err instanceof Error ? err.message : String(err),
        });
      }
    }
    if (path === "/admin/patrol/pause" && method === "POST") {
      const body = await readJson(req);
      const ackBudgetMs =
        typeof body.ackBudgetMs === "number" ? body.ackBudgetMs : 500;
      const t0 = performance.now();
      const info = patrol.requestPause();
      // Patrol replica mutations are local file writes; this waits for any
      // already-started one to drain and is bounded regardless.
      const drain = await patrol.awaitQuiescent(Math.max(0, ackBudgetMs - 25));
      const ackMs = performance.now() - t0;
      patrol.notePauseAck(ackMs);
      return sendJson(res, 200, {
        ok: true,
        paused: true,
        alreadyPaused: info.alreadyPaused,
        pausedAt: patrol.progress().pausedAt,
        quiescent: drain.quiescent,
        ackMs: round2(ackMs),
        // Reads still on the medium at ack time are reported, not waited for:
        // a slow medium read is exactly what the operator is pausing past.
        inFlightPatrolReads: replicaMetrics
          .inFlightReads()
          .filter((r) => r.origin === "patrol")
          .map((r) => ({
            id: r.id,
            replica: r.replica,
            key: r.key,
            durationMs: r.durationMs,
          })),
      });
    }
    if (path === "/admin/patrol/resume" && method === "POST") {
      const info = patrol.resume();
      return sendJson(res, 200, {
        ok: true,
        paused: false,
        alreadyRunning: info.alreadyRunning,
        resumedAt: info.resumedAt,
      });
    }

    // ---- Admin: online replacement of replica B's disk ------------------
    // The on-call path: the old B's patrol read never comes back, so the
    // operator pauses the patrol (which skips any read on the stuck medium)
    // and nominates an empty directory to take over B. The catalog holds the
    // latest acknowledged write per key, so it is the source of truth used to
    // seed the new disk -- including objects the old disk had corrupted.
    //
    // Accepted spellings: POST /admin/replicas/B/swap, /admin/replica-b/swap,
    // /admin/disk/swap. Body: { dir } (aliases: directory, path, newDir).
    // A `pausePatrol: false` field demands an explicit earlier pause.
    if (
      (path === "/admin/replicas/B/swap" ||
        path === "/admin/replica-b/swap" ||
        path === "/admin/disk/swap") &&
      method === "POST"
    ) {
      const body = await readJson(req);
      const dirField = firstString(body, ["dir", "directory", "path", "newDir"]);
      if (dirField.present && dirField.value === undefined) {
        return sendJson(res, 400, { error: "dir must be a string" });
      }
      try {
        const out = await swapReplicaBDisk({
          ...(dirField.value !== undefined ? { dir: dirField.value } : {}),
          ...(body.pausePatrol === false ? { pausePatrol: false } : {}),
        });
        return sendJson(res, 200, out);
      } catch (err) {
        const raw = (err as { code?: unknown }).code;
        const code = typeof raw === "number" && raw >= 400 && raw <= 599 ? raw : 500;
        return sendJson(res, code, {
          error: err instanceof Error ? err.message : String(err),
        });
      }
    }

    // ---- Admin: public operational view ---------------------------------
    if (path === "/admin/status" && method === "GET") {
      const progress = patrol.progress();
      const fg = fgMetrics.snapshot();
      const inFlight = replicaMetrics.inFlightReads();
      const longest = replicaMetrics.longestInFlightRead();
      const objects = store.keys().map((key) => {
        const [a, b] = store.cachedStatus(key);
        const meta = store.latest(key);
        return {
          key,
          latest: meta
            ? { version: meta.version, token: meta.token, writtenAt: meta.writtenAt }
            : null,
          replicas: { A: a, B: b },
          consistent: a.health === "match" && b.health === "match",
        };
      });
      const inconsistent = objects.filter((o) => !o.consistent).length;

      // The two situations an on-call operator must tell apart:
      //  - foreground traffic went up: many requests, high rate, short live
      //    latencies, any in-flight reads are young;
      //  - the patrol has one media read that never returns: a single old
      //    in-flight patrol read while the foreground is otherwise quiet.
      const stuckPatrolRead =
        longest !== null && longest.origin === "patrol" && longest.durationMs >= 1000;
      const diagnosis = {
        foregroundTrafficRising: fg.ratePerSec >= 15,
        stuckPatrolMediaRead: stuckPatrolRead
          ? {
              replica: longest.replica,
              key: longest.key,
              durationMs: longest.durationMs,
              note: "a patrol media read has been outstanding >= 1 s; pause the patrol if it blocks the medium",
            }
          : null,
        paused: patrol.paused,
      };

      return sendJson(res, 200, {
        foreground: fg,
        replicas: replicaMetrics.snapshot(),
        inFlightReads: inFlight,
        longestInFlightRead: longest,
        diagnosis,
        patrol: progress,
        storage: {
          replicaB: {
            dir: replicaB.dir,
            generation: replicaB.currentGeneration,
            swapCount,
            lastSwap,
          },
        },
        objects: {
          total: objects.length,
          inconsistent,
          items: objects,
        },
      });
    }

    // ---- Admin: per-replica inspection (independent verification) --------
    if (path.startsWith("/admin/replicas/") && method === "GET") {
      const rest = path.slice("/admin/replicas/".length);
      const slash = rest.indexOf("/objects/");
      if (slash > 0) {
        const id = rest.slice(0, slash);
        const key = decodeURIComponent(rest.slice(slash + "/objects/".length));
        if (id !== "A" && id !== "B") {
          return sendJson(res, 404, { error: "replica must be A or B" });
        }
        const replica = id === "A" ? replicaA : replicaB;
        const read = await replica.readDirect(key, "foreground");
        return sendJson(res, read.exists ? 200 : 404, {
          replica: id,
          key,
          exists: read.exists,
          corrupt: read.corrupt,
          version: read.parsed?.version ?? null,
          token: read.parsed?.token ?? null,
          writtenAt: read.parsed?.writtenAt ?? null,
          value: read.parsed?.body ?? null,
        });
      }
    }

    // ---- Admin: drill hooks ---------------------------------------------
    if (path === "/admin/inject/slow-read" && method === "POST") {
      const body = await readJson(req);
      const replica = body.replica === "B" ? "B" : "A";
      const target = replica === "B" ? replicaB : replicaA;
      const key = String(body.key ?? "");
      const ms = Number(body.ms ?? 0);
      const origin = body.origin === "foreground" ? "foreground" : "patrol";
      const remaining =
        typeof body.remaining === "number" && body.remaining > 0
          ? Math.floor(body.remaining)
          : 1;
      if (!key || !(ms > 0)) {
        return sendJson(res, 400, { error: "key and positive ms are required" });
      }
      target.injectReadDelay({ key, origin, ms, remaining });
      return sendJson(res, 200, { ok: true, replica, key, ms, origin, remaining });
    }
    if (path === "/admin/inject/tamper" && method === "POST") {
      const body = await readJson(req);
      const replica = body.replica === "A" ? "A" : "B";
      const target = replica === "A" ? replicaA : replicaB;
      const key = String(body.key ?? "");
      if (!key) return sendJson(res, 400, { error: "key is required" });
      const mode = body.mode === "delete" ? "delete" : "raw";
      await store.withKey(key, async () => {
        if (mode === "delete") {
          await target.remove(key);
        } else {
          const raw = String(body.raw ?? "corrupted");
          await target.writeRaw(key, raw);
        }
        // The catalog still holds the latest ack; only the health view is stale.
        store.invalidateStatus(key);
      });
      return sendJson(res, 200, { ok: true, replica, key, mode });
    }
    if (path === "/admin/inject/clear" && method === "POST") {
      replicaA.clearInjected();
      replicaB.clearInjected();
      return sendJson(res, 200, { ok: true });
    }

    if (path === "/admin/health" && method === "GET") {
      return sendJson(res, 200, {
        ok: true,
        pid: process.pid,
        dataDir,
        uptimeMs: Math.round(process.uptime() * 1000),
      });
    }

    return sendJson(res, 404, { error: "not found" });
  }

  /**
   * Online replacement of replica B's disk. Shared by the HTTP route and by
   * programmatic callers (the drill).
   *
   * Contract:
   *  - Requires the patrol paused (or `pausePatrol: false` to demand an
   *    explicit earlier pause). A paused patrol issues no medium operation, so
   *    a patrol read stuck on the old disk cannot interfere and the cutover is
   *    fast.
   *  - The new directory must be empty. It is seeded from the catalog -- the
   *    latest acknowledged write per key -- so it immediately holds the latest
   *    successful body for every key, including objects the old disk had
   *    corrupted. Nothing is read off the old disk (which may be hung), so the
   *    old disk is unreferenced and safe to remove as soon as the swap
   *    returns.
   *  - Seeding happens before the cutover so foreground traffic is not held
   *    up. The cutover then runs under the storage gate: a foreground write
   *    already in flight finishes first, and no new one starts until B points
   *    at the new disk, so no acknowledged write is split across the two.
   *    Anything that changed during seeding is reconciled before the switch.
   *  - After the swap the running patrol round re-verifies every object of the
   *    round against the catalog on the new disk, so the same round finishes
   *    the verification work on the replacement disk.
   *  - On return, the service no longer references the old directory and every
   *    foreground op issued on it has drained; it is safe to remove.
   */
  async function swapReplicaBDisk(opts: SwapOptions = {}): Promise<SwapResult> {
    return swapGate.runExclusive(() => doSwapReplicaBDisk(opts));
  }

  async function doSwapReplicaBDisk(opts: SwapOptions = {}): Promise<SwapResult> {
    const t0 = performance.now();
    if (opts.dir !== undefined && (typeof opts.dir !== "string" || opts.dir.trim() === "")) {
      throw httpError(400, "dir must be a non-empty string");
    }
    if (!patrol.paused) {
      if (opts.pausePatrol !== false) {
        patrol.requestPause();
        await patrol.awaitQuiescent(200);
      } else {
        throw httpError(409, "pause the patrol before swapping replica B's disk");
      }
    }
    const newDir =
      opts.dir !== undefined
        ? resolve(opts.dir)
        : await mkdtemp(join(dataDir, "replica-b-swap-"));
    if (opts.dir !== undefined) {
      const existing = await safeReadDir(newDir);
      if (existing === null) {
        throw httpError(400, `cannot read directory ${newDir}`);
      }
      if (existing.length > 0) {
        throw httpError(
          409,
          `replacement directory is not empty (${existing.length} entries): ${newDir}`,
        );
      }
    }
    await mkdir(newDir, { recursive: true });

    let seeded = 0;
    let result;
    try {
      // 1) Carry every acknowledged write onto the new disk up front, without
      //    holding the storage gate so foreground traffic keeps flowing. The
      //    catalog is the reference, so an object the old disk had corrupted
      //    comes back with its latest successful body, not the bad copy.
      const seededTokens = new Map<string, string>();
      for (const key of store.keys()) {
        const entry = store.latest(key);
        if (!entry) continue;
        await replicaB.seedInto(newDir, key, {
          version: entry.version,
          token: entry.token,
          writtenAt: entry.writtenAt,
          body: entry.body,
        });
        seededTokens.set(key, entry.token);
        seeded += 1;
      }
      // 2) Cut over under the storage gate: an in-flight foreground write
      //    finishes first, then anything that changed, appeared or was deleted
      //    while copying is reconciled, so the new disk holds exactly the latest
      //    acknowledged state the moment it becomes replica B.
      result = await store.runStorageSwap(async () => {
        const keys = new Set<string>([...seededTokens.keys(), ...store.keys()]);
        for (const key of keys) {
          const entry = store.latest(key);
          if (!entry) {
            if (seededTokens.has(key)) await replicaB.removeFrom(newDir, key);
            continue;
          }
          if (entry.token === seededTokens.get(key)) continue;
          await replicaB.seedInto(newDir, key, {
            version: entry.version,
            token: entry.token,
            writtenAt: entry.writtenAt,
            body: entry.body,
          });
        }
        return replicaB.retarget(newDir, SWAP_DRAIN_BUDGET_MS);
      });
    } catch (err) {
      throw httpError(
        500,
        `could not swap replica B's disk: ${err instanceof Error ? err.message : String(err)}`,
      );
    }

    const swapInfo = patrol.noteStorageSwap();
    // B now holds exactly the catalog value for every key, so publish that in
    // the health view; the patrol will re-verify the whole running round on the
    // new disk and confirm or correct each entry.
    for (const key of store.keys()) {
      const entry = store.latest(key);
      if (!entry) continue;
      const [a] = store.cachedStatus(key);
      store.cacheStatus(key, a, {
        health: "match",
        version: entry.version,
        token: entry.token,
        writtenAt: entry.writtenAt,
      });
    }
    swapCount += 1;
    lastSwap = {
      swappedAt: nowIso(),
      previousDir: result.previousDir,
      dir: result.dir,
      generation: result.generation,
      drained: result.drained,
      keysSeeded: seeded,
      patrolEpoch: swapInfo.epoch,
    };
    return {
      ok: true,
      replica: "B",
      swapped: true,
      oldDir: result.previousDir,
      dir: result.dir,
      generation: result.generation,
      keysSeeded: seeded,
      keysQueuedForPatrol: swapInfo.queued,
      patrolEpoch: swapInfo.epoch,
      drainedForeground: result.drained,
      cancelledSlowReads: result.cancelledDelays,
      ackMs: round2(performance.now() - t0),
      // The old directory is unreferenced and every foreground op on it has
      // drained (or the swap says otherwise), so it can be moved away now.
      safeToRemoveOldDir: result.drained,
    };
  }

  async function readObject(key: string, res: ServerResponse): Promise<void> {
    const started = fgMetrics.begin("read");
    let ok = false;
    try {
      // The catalog holds exactly the value of the latest acknowledged write:
      // a write is recorded only after both replicas confirmed it. Serving a
      // read from the catalog therefore returns the acknowledged latest value
      // without depending on a replica repair having caught up.
      const meta = store.latest(key);
      if (!meta) {
        // Unknown to this process (e.g. after a restart): adopt the primary's
        // content, which is the patrol's reference ("以主副本为准").
        const adopted = await store.withKey(key, async () => {
          const primary = await replicaA.readDirect(key, "foreground");
          if (primary.parsed) {
            store.setLatest(key, primary.parsed);
            const secondary = await replicaB.readDirect(key, "foreground");
            store.cacheStatus(
              key,
              {
                health: "match",
                version: primary.parsed.version,
                token: primary.parsed.token,
                writtenAt: primary.parsed.writtenAt,
              },
              secondary.parsed?.token === primary.parsed.token
                ? {
                    health: "match",
                    version: secondary.parsed.version,
                    token: secondary.parsed.token,
                    writtenAt: secondary.parsed.writtenAt,
                  }
                : { health: "differs", version: null, token: null, writtenAt: null },
            );
            return store.latest(key) ?? null;
          }
          return null;
        });
        if (!adopted) {
          ok = true;
          return sendJson(res, 404, { error: "not found", key });
        }
        ok = true;
        return sendJson(res, 200, {
          key,
          version: adopted.version,
          token: adopted.token,
          writtenAt: adopted.writtenAt,
          value: adopted.body,
        });
      }
      ok = true;
      return sendJson(res, 200, {
        key,
        version: meta.version,
        token: meta.token,
        writtenAt: meta.writtenAt,
        value: meta.body,
      });
    } finally {
      fgMetrics.end("read", started, ok);
    }
  }

  async function writeObject(
    key: string,
    req: IncomingMessage,
    res: ServerResponse,
  ): Promise<void> {
    const started = fgMetrics.begin("write");
    let ok = false;
    try {
      const body = await readJson(req);
      const value = typeof body.value === "string" ? body.value : "";
      // The storage gate lets an online disk swap wait for this write to
      // finish, so its two replica writes can never straddle the swap.
      const ack = await store.runForegroundMutation(() =>
        store.withKey(key, () => store.writeBothLocked(key, value)),
      );
      ok = true;
      return sendJson(res, 200, {
        key,
        version: ack.version,
        token: ack.token,
        writtenAt: ack.writtenAt,
        // Proof that each replica would return the new content right now.
        readback: {
          A: {
            version: ack.readback.A.version,
            token: ack.readback.A.token,
            body: ack.readback.A.body,
          },
          B: {
            version: ack.readback.B.version,
            token: ack.readback.B.token,
            body: ack.readback.B.body,
          },
        },
      });
    } finally {
      fgMetrics.end("write", started, ok);
    }
  }

  async function deleteObject(key: string, res: ServerResponse): Promise<void> {
    const started = fgMetrics.begin("write");
    let ok = false;
    try {
      await store.runForegroundMutation(() =>
        store.withKey(key, async () => {
          await Promise.all([replicaA.remove(key), replicaB.remove(key)]);
          store.forget(key);
        }),
      );
      ok = true;
      return sendJson(res, 200, { ok: true, key });
    } finally {
      fgMetrics.end("write", started, ok);
    }
  }

  return {
    url: `http://${host}:${port}`,
    port,
    dataDir,
    store,
    patrol,
    replicaMetrics,
    fgMetrics,
    replicaA,
    replicaB,
    swapReplicaBDisk,
    close: async () => {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      if (!opts.dataDir) await rm(dataDir, { recursive: true, force: true });
    },
  };
}

function listen(
  server: ReturnType<typeof createServer>,
  host: string,
  port: number,
): Promise<number> {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => {
      const addr = server.address();
      if (addr && typeof addr === "object") resolve(addr.port);
      else reject(new Error("could not determine listening port"));
    });
  });
}

/** Read a directory's entries, or null if it cannot be read. */
async function safeReadDir(dir: string): Promise<string[] | null> {
  try {
    return await readdir(dir);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return [];
    return null;
  }
}

async function readJson(req: IncomingMessage): Promise<JsonBody> {  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(Buffer.from(chunk));
  if (chunks.length === 0) return {};
  const text = Buffer.concat(chunks).toString("utf8").trim();
  if (text === "") return {};
  try {
    const parsed = JSON.parse(text) as unknown;
    if (typeof parsed === "object" && parsed !== null) return parsed as JsonBody;
    throw new Error("body must be a JSON object");
  } catch (err) {
    throw new Error(`invalid JSON body: ${err instanceof Error ? err.message : err}`);
  }
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const text = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(text),
  });
  res.end(text);
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const port = Number(process.env.PORT ?? 8787);
  const dataDir = process.env.DATA_DIR ?? join(process.cwd(), "data");
  startService({ port, dataDir })
    .then((svc) => {
      console.log(`dual-replica object service listening on ${svc.url}`);
      console.log(`data dir: ${svc.dataDir}`);
      const shutdown = () => {
        svc.close().finally(() => process.exit(0));
      };
      process.on("SIGINT", shutdown);
      process.on("SIGTERM", shutdown);
    })
    .catch((err: unknown) => {
      console.error(err);
      process.exit(1);
    });
}
