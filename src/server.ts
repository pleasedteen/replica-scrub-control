import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ForegroundMetrics, ReplicaMetrics } from "./metrics.js";
import { Replica } from "./replica.js";
import { ObjectStore } from "./store.js";
import { Patrol } from "./patrol.js";
import { round2 } from "./util.js";

export interface ServiceOptions {
  host?: string;
  port?: number;
  dataDir?: string;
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
  close: () => Promise<void>;
}

interface JsonBody {
  [k: string]: unknown;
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
      // Primary files with no valid body are held for manual review, not
      // counted as an inconsistency the patrol is able to fix.
      const pendingReview = progress.round?.pendingReview ?? [];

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
        objects: {
          total: objects.length,
          inconsistent,
          pendingReview,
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
      const ack = await store.withKey(key, () => store.writeBothLocked(key, value));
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
      await store.withKey(key, async () => {
        await Promise.all([replicaA.remove(key), replicaB.remove(key)]);
        store.forget(key);
      });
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

async function readJson(req: IncomingMessage): Promise<JsonBody> {
  const chunks: Buffer[] = [];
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
