import { round2 } from "./util.js";

export type Origin = "foreground" | "patrol";
export type ReplicaId = "A" | "B";
export type ForegroundOp = "read" | "write";

/** Bounded reservoir; exact percentiles while small, stable shape after. */
class Reservoir {
  private values: number[] = [];
  private readonly cap: number;
  private total = 0;
  private sum = 0;

  constructor(cap = 4000) {
    this.cap = cap;
  }

  add(v: number): void {
    this.total += 1;
    this.sum += v;
    if (this.values.length < this.cap) {
      this.values.push(v);
      return;
    }
    const idx = Math.floor(Math.random() * this.total);
    if (idx < this.cap) this.values[idx] = v;
  }

  snapshot() {
    const sorted = [...this.values].sort((a, b) => a - b);
    const pick = (p: number) => {
      if (sorted.length === 0) return 0;
      const i = Math.min(
        sorted.length - 1,
        Math.max(0, Math.ceil((p / 100) * sorted.length) - 1),
      );
      return round2(sorted[i] ?? 0);
    };
    return {
      count: this.total,
      avgMs: this.total === 0 ? 0 : round2(this.sum / this.total),
      maxMs: sorted.length === 0 ? 0 : round2(sorted[sorted.length - 1] ?? 0),
      p50Ms: pick(50),
      p95Ms: pick(95),
      p99Ms: pick(99),
    };
  }
}

interface OpAccumulator {
  count: number;
  ok: number;
  failed: number;
  inFlight: number;
  latency: Reservoir;
}

function emptyOp(): OpAccumulator {
  return { count: 0, ok: 0, failed: 0, inFlight: 0, latency: new Reservoir() };
}

function opSnapshot(s: OpAccumulator) {
  return {
    count: s.count,
    ok: s.ok,
    failed: s.failed,
    inFlight: s.inFlight,
    latencyMs: s.latency.snapshot(),
  };
}

export class ForegroundMetrics {
  private readonly ops: Record<ForegroundOp, OpAccumulator> = {
    read: emptyOp(),
    write: emptyOp(),
  };
  /** Request start timestamps (ms) for a rolling rate window. */
  private readonly starts: number[] = [];

  begin(op: ForegroundOp): number {
    const s = this.ops[op];
    s.count += 1;
    s.inFlight += 1;
    const t = Date.now();
    this.starts.push(t);
    this.trim(Date.now() - 10_000);
    return performance.now();
  }

  end(op: ForegroundOp, startedAt: number, ok: boolean): void {
    const s = this.ops[op];
    s.inFlight = Math.max(0, s.inFlight - 1);
    if (ok) s.ok += 1;
    else s.failed += 1;
    s.latency.add(performance.now() - startedAt);
  }

  private trim(cutoff: number): void {
    let i = 0;
    while (i < this.starts.length && (this.starts[i] ?? 0) < cutoff) i += 1;
    if (i > 0) this.starts.splice(0, i);
  }

  /** Requests issued per second over the last `windowMs` (or since startup). */
  ratePerSec(windowMs = 5000): number {
    const now = Date.now();
    this.trim(now - 10_000);
    if (this.starts.length === 0) return 0;
    const first = this.starts[0] ?? now;
    const effectiveWindow = Math.max(1000, Math.min(windowMs, now - first));
    const from = now - effectiveWindow;
    const n = this.starts.filter((t) => t >= from).length;
    return round2((n * 1000) / effectiveWindow);
  }

  snapshot() {
    const read = opSnapshot(this.ops.read);
    const write = opSnapshot(this.ops.write);
    const total = read.count + write.count;
    const inFlight = read.inFlight + write.inFlight;
    return {
      total,
      completed: total - inFlight,
      failed: read.failed + write.failed,
      inFlight,
      ratePerSec: this.ratePerSec(),
      byOp: { read, write },
    };
  }
}

interface ReplicaAccumulator {
  reads: number;
  readBytes: number;
  readFailures: number;
  writes: number;
  writeBytes: number;
  writeFailures: number;
  readsInFlight: number;
}

function emptyReplicaAcc(): ReplicaAccumulator {
  return {
    reads: 0,
    readBytes: 0,
    readFailures: 0,
    writes: 0,
    writeBytes: 0,
    writeFailures: 0,
    readsInFlight: 0,
  };
}

export interface InFlightRead {
  id: number;
  replica: ReplicaId;
  origin: Origin;
  key: string;
  startedAt: number;
}

export class ReplicaMetrics {
  private readonly data: Record<ReplicaId, Record<Origin, ReplicaAccumulator>> = {
    A: { foreground: emptyReplicaAcc(), patrol: emptyReplicaAcc() },
    B: { foreground: emptyReplicaAcc(), patrol: emptyReplicaAcc() },
  };
  private readonly inFlight = new Map<number, InFlightRead>();
  private nextReadId = 1;

  onReadStart(replica: ReplicaId, origin: Origin, key: string): number {
    const acc = this.get(replica, origin);
    acc.reads += 1;
    acc.readsInFlight += 1;
    const id = this.nextReadId++;
    this.inFlight.set(id, { id, replica, origin, key, startedAt: Date.now() });
    return id;
  }

  onReadEnd(id: number, replica: ReplicaId, origin: Origin, ok: boolean, bytes: number): void {
    const acc = this.get(replica, origin);
    acc.readsInFlight = Math.max(0, acc.readsInFlight - 1);
    if (ok) acc.readBytes += bytes;
    else acc.readFailures += 1;
    this.inFlight.delete(id);
  }

  onWrite(replica: ReplicaId, origin: Origin, ok: boolean, bytes: number): void {
    const acc = this.get(replica, origin);
    if (ok) {
      acc.writes += 1;
      acc.writeBytes += bytes;
    } else {
      acc.writeFailures += 1;
    }
  }

  inFlightReads(): (InFlightRead & { durationMs: number })[] {
    const now = Date.now();
    return [...this.inFlight.values()]
      .map((r) => ({ ...r, durationMs: now - r.startedAt }))
      .sort((a, b) => a.startedAt - b.startedAt);
  }

  /** Oldest in-flight read, which is what an operator must look at first. */
  longestInFlightRead(): (InFlightRead & { durationMs: number }) | null {
    const list = this.inFlightReads();
    return list[0] ?? null;
  }

  snapshot() {
    const build = (id: ReplicaId) => {
      const fg = this.data[id].foreground;
      const patrol = this.data[id].patrol;
      return {
        foreground: { ...fg },
        patrol: { ...patrol },
        total: {
          reads: fg.reads + patrol.reads,
          readBytes: fg.readBytes + patrol.readBytes,
          readFailures: fg.readFailures + patrol.readFailures,
          writes: fg.writes + patrol.writes,
          writeBytes: fg.writeBytes + patrol.writeBytes,
          writeFailures: fg.writeFailures + patrol.writeFailures,
          readsInFlight: fg.readsInFlight + patrol.readsInFlight,
        },
      };
    };
    return { A: build("A"), B: build("B") };
  }

  private get(replica: ReplicaId, origin: Origin): ReplicaAccumulator {
    return this.data[replica][origin];
  }
}
