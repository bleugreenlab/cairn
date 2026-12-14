#!/usr/bin/env bun
/**
 * Owns a single bounded, approximate in-place census. See docs/database.md.
 * The independent watchdog uses only the run's private journal, never glob
 * deletion or stale-lease reclamation. A stale lease requires human diagnosis.
 */
import { closeSync, existsSync, fstatSync, lstatSync, mkdirSync, openSync, readFileSync, readSync, readdirSync, realpathSync, renameSync, rmSync, statfsSync, statSync, writeFileSync } from "node:fs";
import { rm, rmdir } from "node:fs/promises";
import { loadavg, platform, tmpdir } from "node:os";
import { basename, dirname, isAbsolute, join, resolve, sep } from "node:path";
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";

const MODULE_PATH = fileURLToPath(import.meta.url);
const BUN = process.versions.bun ? process.execPath : "bun";

export const LIMITS = { windowMs: 900_000, reserveMs: 60_000, watchdogMs: 870_000, heartbeatMs: 3_000, passMs: 30_000, totalMs: 60_000, freeBytes: 60 * 1024 ** 3, writeHeadroomBytes: 1024 ** 3 };
const FILES = ["cairn.db", "cairn.db-log", "cairn.db-wal"] as const;
const PREFIX = "checkpoint_lifecycle ";
const TEST = "channels::router::tests::review_load_timing_on_a_database_clone";
const PROJECTION_TEST = "jobs::queries::tests::projection_cost_on_a_database_clone";
/** The prebuilt `cairn_core` measurement test each such kind admits, and nothing else. */
const CORE_TESTS: Record<string, string> = {
  "issue-projection": PROJECTION_TEST,
  // Blended search ranked on the clone's turn vectors (cairn/9033): reads only.
  "search-eval": "search::eval::live_ranking_report",
};
type Event = { version: number; event: string; owner_id: string; unix_ms: number; phase: string; pass_id: string | null; started_unix_ms: number | null; elapsed_ms: number; log_bytes: number; outcome: string; in_engine: boolean };
type Pass = { id: string; startedUtc: string; durationMs: number; logBytes: number; outcome: string; overlappingStart: boolean; lastMono: number };
function requireThat(ok: unknown, reason: string): asserts ok { if (!ok) throw new Error(reason); }

/** The full pass cost is charged even when a pass began before capture. */
export class CheckpointMonitor {
  owner?: string;
  lastMono = -Infinity;
  lastUtc = -Infinity;
  active?: Pass;
  passes: Pass[] = [];
  engineInFlight = false;
  engineClearUtc?: string;
  engineAtCallEnd: string[] = [];
  private windowEndUtc = Infinity;
  beginWindow() { this.passes = []; if (this.active) this.active.overlappingStart = true; }
  endWindow(unixMs: number) { this.windowEndUtc = unixMs; }
  constructor(private readonly now: () => number, private readonly utc: () => number) {}
  accept(value: unknown, historical = false) {
    const e = value as Event;
    requireThat(e && e.version === 1 && ["ready", "heartbeat", "start", "end", "stopped"].includes(e.event), "invalid lifecycle event");
    requireThat(typeof e.owner_id === "string" && e.owner_id.length > 0 && Number.isFinite(e.unix_ms) && Number.isFinite(e.elapsed_ms) && e.elapsed_ms >= 0 && Number.isFinite(e.log_bytes) && e.log_bytes >= 0 && typeof e.in_engine === "boolean", "invalid lifecycle fields");
    requireThat(e.unix_ms <= this.utc() + 1000 && (historical || this.utc() - e.unix_ms <= LIMITS.heartbeatMs), "stale lifecycle event");
    requireThat(!this.owner || e.owner_id === this.owner, "checkpoint owner changed");
    requireThat(e.unix_ms >= this.lastUtc, "lifecycle time regressed");
    requireThat(e.event !== "stopped", "checkpoint monitor stopped");
    if (e.pass_id !== null && Number(e.started_unix_ms) > this.windowEndUtc && !this.active && !this.engineInFlight) {
      this.lastMono = this.now(); this.lastUtc = e.unix_ms; this.owner = e.owner_id;
      return; // A later pass does not overlap the clone lifetime.
    }
    if (this.engineInFlight && !e.in_engine) this.engineClearUtc = new Date(e.unix_ms).toISOString();
    this.engineInFlight = e.in_engine;
    this.owner = e.owner_id;
    this.lastMono = this.now() - Math.max(0, this.utc() - e.unix_ms);
    this.lastUtc = e.unix_ms;
    if (e.pass_id !== null) {
      requireThat(typeof e.pass_id === "string" && e.pass_id.length > 0 && Number.isFinite(e.started_unix_ms), "invalid pass identity");
      requireThat(!this.active || this.active.id === e.pass_id, "missing checkpoint end");
      if (!this.active) {
        requireThat(!this.passes.some(p => p.id === e.pass_id), "duplicate checkpoint");
        this.active = { id: e.pass_id, startedUtc: new Date(e.started_unix_ms!).toISOString(), durationMs: 0, logBytes: 0, outcome: "running", overlappingStart: e.event !== "start", lastMono: this.now() };
      }
      requireThat(new Date(e.started_unix_ms!).toISOString() === this.active.startedUtc, "checkpoint start identity changed");
      requireThat(e.elapsed_ms >= this.active.durationMs, "checkpoint elapsed regressed");
      this.active.durationMs = e.elapsed_ms;
      this.active.lastMono = this.now() - Math.max(0, this.utc() - e.unix_ms);
      this.active.logBytes = e.log_bytes;
      this.active.outcome = e.outcome;
      if (e.event === "end") {
        this.passes.push(this.active);
        this.active = undefined;
        if (e.in_engine) this.engineAtCallEnd.push(e.pass_id);
        requireThat(["succeeded", "skipped"].includes(e.outcome), "checkpoint failed");
        requireThat(!e.in_engine, "checkpoint call ended with unresolved engine work");
      } else requireThat(e.outcome === "running", "invalid running checkpoint");
    } else {
      requireThat(!this.active, "checkpoint disappeared without end");
      requireThat(e.outcome === "idle" && !e.in_engine && ["ready", "heartbeat"].includes(e.event), "invalid idle lifecycle or engine still in flight");
    }
    this.check(historical);
  }
  check(historical = false) {
    requireThat(this.owner && (historical || this.now() - this.lastMono <= LIMITS.heartbeatMs), "checkpoint monitor lost");
    const elapsed = this.active ? this.active.durationMs + (historical ? 0 : this.now() - this.active.lastMono) : 0;
    requireThat(elapsed <= LIMITS.passMs && this.passes.every(p => p.durationMs <= LIMITS.passMs), "checkpoint over 30 seconds");
    const total = this.passes.reduce((n, p) => n + p.durationMs, 0) + elapsed;
    requireThat(total < LIMITS.totalMs, "checkpoint total budget exhausted");
  }
  evidence() {
    const passes = this.passes.map(p => ({ ...p }));
    if (this.active) passes.push({ ...this.active, durationMs: this.active.durationMs + this.now() - this.active.lastMono, outcome: "running-at-deletion" });
    const values = passes.map(p => p.durationMs).sort((a, b) => a - b);
    return { engineInFlight: this.engineInFlight, engineClearUtc: this.engineClearUtc, engineAtCallEnd: this.engineAtCallEnd, passes, sampleCount: passes.length, completedCount: this.passes.length, distributionMs: values.length ? { min: values[0], max: values.at(-1), median: values[Math.floor(values.length / 2)], total: values.reduce((a, b) => a + b, 0) } : null, interpretation: values.length ? "overlapping passes; running-at-deletion is not a completed cost and may overshoot after deletion" : "zero passes observed" };
  }
}

/** A bounded tail followed by loss-detecting incremental reads, not repeated log scans. */
export class LifecycleTail {
  private fd: number;
  private offset: number;
  private inode: number;
  private device: number;
  private pending = "";
  constructor(private path: string, private monitor: CheckpointMonitor) {
    this.fd = openSync(path, "r");
    const s = fstatSync(this.fd);
    this.inode = s.ino; this.device = s.dev;
    this.offset = Math.max(0, s.size - 65536);
    const initial = this.readBytes(s.size);
    const lines = initial.split("\n").slice(s.size > 65536 ? 1 : 0);
    // Only the newest complete lifecycle sample establishes attachment.
    const samples = lines.slice(0, -1).filter(l => l.includes(PREFIX));
    requireThat(samples.length > 0, "no lifecycle heartbeat in log tail");
    this.parse(samples.at(-1)!);
    this.pending = lines.at(-1) ?? "";
  }
  private readBytes(size: number) {
    const length = size - this.offset;
    requireThat(length >= 0 && length <= 1024 * 1024, "checkpoint log truncated or unreadable backlog");
    const b = Buffer.alloc(length);
    let n = 0;
    while (n < length) {
      const count = readSync(this.fd, b, n, length - n, this.offset + n);
      requireThat(count > 0, "checkpoint log short read");
      n += count;
    }
    this.offset = size;
    return b.toString("utf8");
  }
  private parse(line: string, historical = false) {
    // Production tracing uses a JSONL envelope; fixtures may use raw text.
    const message = line.trimStart().startsWith("{")
      ? (JSON.parse(line) as { fields?: { message?: unknown } }).fields?.message
      : line;
    requireThat(typeof message === "string" && message.includes(PREFIX), "invalid lifecycle log envelope");
    this.monitor.accept(JSON.parse(message.slice(message.indexOf(PREFIX) + PREFIX.length)), historical);
  }
  poll() {
    const s = statSync(this.path);
    requireThat(s.ino === this.inode && s.dev === this.device, "checkpoint log rotated");
    const lines = (this.pending + this.readBytes(s.size)).split("\n");
    this.pending = lines.pop()!;
    requireThat(this.pending.length <= 65536, "checkpoint log incomplete oversized line");
    let failure: unknown;
    for (const line of lines) if (line.includes(PREFIX)) { try { this.parse(line, true); } catch (e) { failure ??= e; } }
    try { this.monitor.check(); } catch (e) { failure ??= e; }
    if (failure) throw failure;
  }
  close() { closeSync(this.fd); }
}

export type CpuClusters = {
  efficiencyUtilization: number; performanceUtilization: number;
  efficiencyLogicalCpus: number; performanceLogicalCpus: number;
};
type Hold = { value: number; bar: number };
type CpuPolicyInput = {
  utilization: unknown; clusters?: CpuClusters; cpuHold?: Hold; memoryHold?: Hold; unsupported?: boolean;
};
const CPU_BAR = 0.90;
const fraction = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value) && value >= 0 && value <= 1;
const cpuCount = (n: number) => Number.isSafeInteger(n) && n > 0;
function validClusters(clusters?: CpuClusters): clusters is CpuClusters {
  return !!clusters && fraction(clusters.efficiencyUtilization) && fraction(clusters.performanceUtilization)
    && cpuCount(clusters.efficiencyLogicalCpus) && cpuCount(clusters.performanceLogicalCpus);
}

// Keep policy in sync with cairn-core's pressure::load_admission; both use the shared cases.
export function cpuAdmission({ utilization, clusters, cpuHold, memoryHold, unsupported }: CpuPolicyInput) {
  if (cpuHold) return "cpu_hold";
  if (memoryHold) return "memory_hold";
  if (unsupported) return "cpu_unsupported";
  if (!fraction(utilization)) return "cpu_unavailable";
  if (utilization >= CPU_BAR) return "cpu_aggregate";
  if (validClusters(clusters) && clusters.performanceUtilization >= CPU_BAR) return "cpu_performance";
  return "admit";
}

type CpuAbortCode = "cpu_unavailable" | "cpu_aggregate" | "cpu_performance";
class CpuRefusal extends Error {
  constructor(readonly code: CpuAbortCode, message: string) { super(message); }
}

const CPU_SOURCE = "mach-ticks";
type CpuEvidence =
  | { source: typeof CPU_SOURCE; utilization: number; windowMs: number; clusters?: CpuClusters }
  | { source: typeof CPU_SOURCE; utilization: null; gap: string };
const cpuGap = (gap: string): CpuEvidence => ({ source: CPU_SOURCE, utilization: null, gap });
export type Sample = { load: number[]; freeBytes: number; cpu: CpuEvidence };

type Ticks = [user: number, system: number, idle: number, nice: number];
type CpuRow = { kind: "E" | "P"; ticks: Ticks };
type Snapshot = { version: 1; aggregate: Ticks; perCpu: CpuRow[] | null };
function validTicks(ticks: unknown): ticks is Ticks {
  return Array.isArray(ticks) && ticks.length === 4
    && ticks.every(n => Number.isSafeInteger(n) && n >= 0 && n <= 0xffff_ffff);
}

function parseSnapshot(stdout: string): Snapshot {
  const raw = JSON.parse(stdout) as Partial<Snapshot> | null;
  requireThat(raw?.version === 1 && validTicks(raw.aggregate), "invalid CPU counter snapshot");
  requireThat(raw.perCpu === null || (Array.isArray(raw.perCpu)
    && raw.perCpu.every(row => row && (row.kind === "E" || row.kind === "P") && validTicks(row.ticks))
    && raw.perCpu.some(row => row.kind === "E") && raw.perCpu.some(row => row.kind === "P")), "invalid CPU cluster snapshot");
  return { version: 1, aggregate: raw.aggregate, perCpu: raw.perCpu };
}

function delta(before: Ticks, after: Ticks) {
  const [user, system, idle, nice] = after.map((n, i) => n - before[i]);
  if (user < 0 || system < 0 || idle < 0 || nice < 0) return undefined;
  const busy = user + system + nice;
  return { busy, total: busy + idle };
}

const CPU_TIMING = { primeMs: 500, refreshMs: 1000, readTimeoutMs: 500, maxAgeMs: 2500 };

export function cpuBetween(before: Snapshot, after: Snapshot, windowMs: number): CpuEvidence {
  if (!(windowMs > 0 && windowMs <= CPU_TIMING.maxAgeMs)) return cpuGap("CPU counter window expired");
  const aggregate = delta(before.aggregate, after.aggregate);
  if (!aggregate?.total) return cpuGap("aggregate CPU counters reset or did not advance");
  const evidence: CpuEvidence = { source: CPU_SOURCE, utilization: aggregate.busy / aggregate.total, windowMs };
  const first = before.perCpu, last = after.perCpu;
  if (first === null && last === null) return evidence;
  if (!first || !last || first.length !== last.length) return cpuGap("CPU cluster maps do not match");
  const sums = { E: { busy: 0, total: 0, cpus: 0 }, P: { busy: 0, total: 0, cpus: 0 } };
  for (const [i, row] of last.entries()) {
    if (row.kind !== first[i].kind) return cpuGap("CPU cluster maps do not match");
    const change = delta(first[i].ticks, row.ticks);
    if (!change) return cpuGap("per-CPU counters reset");
    const sum = sums[row.kind];
    sum.busy += change.busy;
    sum.total += change.total;
    sum.cpus++;
  }
  if (!sums.E.total || !sums.P.total) return cpuGap("CPU cluster counters did not advance");
  return { ...evidence, clusters: {
    efficiencyUtilization: sums.E.busy / sums.E.total, efficiencyLogicalCpus: sums.E.cpus,
    performanceUtilization: sums.P.busy / sums.P.total, performanceLogicalCpus: sums.P.cpus,
  } };
}

// Spawn the read-only helper independently of the safety/heartbeat loop. A
// failed read breaks the consecutive baseline; stale evidence is not reused.
export function cpuSampler(helper: string) {
  const stop = new AbortController();
  let previous: { at: number; snapshot: Snapshot } | undefined;
  let latest = cpuGap("waiting for CPU counter baseline");
  let measuredAt = -Infinity;
  let pending = false;
  let timer: ReturnType<typeof setInterval> | undefined;
  const refresh = async () => {
    if (pending || stop.signal.aborted) return;
    pending = true;
    try {
      const at = performance.now();
      const snapshot = await new Promise<Snapshot>((resolve, reject) => {
        execFile(helper, ["--cpu-counters"], {
          signal: stop.signal, timeout: CPU_TIMING.readTimeoutMs, killSignal: "SIGKILL", maxBuffer: 64 * 1024,
        }, (error, stdout, stderr) => {
          if (error) { reject(new Error(stderr.trim() || (error.killed ? "CPU counter read timed out" : error.message))); return; }
          try { resolve(parseSnapshot(stdout)); } catch (e) { reject(e); }
        });
      });
      if (stop.signal.aborted) return;
      if (previous) latest = cpuBetween(previous.snapshot, snapshot, at - previous.at);
      previous = { at, snapshot };
      measuredAt = at;
    } catch (e) {
      previous = undefined;
      latest = cpuGap(e instanceof Error ? e.message : String(e));
    } finally {
      pending = false;
    }
  };
  return {
    async start() {
      await refresh();
      if (previous && !stop.signal.aborted) {
        await sleep(CPU_TIMING.primeMs);
        await refresh();
      }
      if (!stop.signal.aborted) timer = setInterval(() => void refresh(), CPU_TIMING.refreshMs);
    },
    read(): CpuEvidence {
      if (latest.utilization !== null && performance.now() - measuredAt > CPU_TIMING.maxAgeMs) return cpuGap("CPU sample expired");
      return latest;
    },
    stop() {
      if (timer) clearInterval(timer);
      stop.abort();
    },
  };
}

export type Kind = "review-load" | "issue-projection" | "execution-placement" | "census" | "retention-archive" | "preview-seed" | "search-eval";
/** A CPU spike can spoil a timing measurement, but only slows a preview copy
 * or a ranking evaluation, whose tables depend on the data and not the clock.
 * Free space and write headroom are checked throughout for every kind. */
export const CPU_GATE: Record<Kind, "admission" | "throughout"> = {
  "review-load": "throughout",
  "issue-projection": "throughout",
  "execution-placement": "throughout",
  census: "throughout",
  "retention-archive": "throughout",
  "preview-seed": "admission",
  "search-eval": "admission",
};
function cpuGate(kind: string) { return (CPU_GATE as Record<string, "admission" | "throughout" | undefined>)[kind] ?? "throughout"; }

export function checkSafety(sample: Sample, { writing = false, checkCpu = true }: { writing?: boolean; checkCpu?: boolean } = {}) {
  if (checkCpu) {
    const { cpu } = sample;
    const code = cpuAdmission(cpu);
    const bar = "90% aggregate and performance-cluster saturation bars";
    if (code === "cpu_unavailable") {
      throw new CpuRefusal(code, "CPU gate refused: current CPU utilization unavailable (" + ("gap" in cpu ? cpu.gap : "invalid sample") + "); " + bar);
    }
    if ((code === "cpu_aggregate" || code === "cpu_performance") && cpu.utilization !== null) {
      const pct = (value: number) => (100 * value).toFixed(1) + "%";
      const clusters = validClusters(cpu.clusters)
        ? ", efficiency " + pct(cpu.clusters.efficiencyUtilization) + ", performance " + pct(cpu.clusters.performanceUtilization)
        : "";
      throw new CpuRefusal(code, "CPU gate refused: " + (code === "cpu_aggregate" ? "aggregate" : "performance cluster")
        + " saturated (aggregate " + pct(cpu.utilization) + clusters + "); " + bar);
    }
  }
  requireThat(Number.isFinite(sample.freeBytes) && sample.freeBytes >= LIMITS.freeBytes + (writing ? LIMITS.writeHeadroomBytes : 0), "free-space gate refused (write headroom exhausted)");
}
export function acquireLease(path: string, token: string) {
  mkdirSync(path, { mode: 0o700 });
  try { writeFileSync(join(path, "owner"), token, { flag: "wx", mode: 0o600 }); }
  catch (e) { rmSync(path, { recursive: true }); throw e; }
}
function owned(path: string, token: string) {
  try { return !lstatSync(path).isSymbolicLink() && readFileSync(join(path, "owner"), "utf8") === token; } catch { return false; }
}
function releaseLease(path: string, token: string) {
  requireThat(owned(path, token), "lease ownership lost; manual diagnosis required");
  rmSync(path, { recursive: true });
  requireThat(!existsSync(path), "lease deletion not verified");
}
function inside(path: string, root: string) { return path === root || path.startsWith(root + sep); }

/** Resolve existing ancestors as well as a not-yet-created output suffix. */
function canonicalDestination(path: string): string {
  const absolute = resolve(path);
  try { return realpathSync(absolute); }
  catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    // A dangling symlink is not a missing directory we may safely create.
    try { lstatSync(absolute); throw new Error("dangling output symlink"); }
    catch (s) { if ((s as NodeJS.ErrnoException).code !== "ENOENT") throw s; }
    const parent = dirname(absolute);
    requireThat(parent !== absolute, "output ancestor cannot be resolved");
    return join(canonicalDestination(parent), basename(absolute));
  }
}

export type Config = { source: string; root: string; log: string; report: string; helper: string; kind: string; command: string[] };

export function validateConsumer(c: Config) {
  requireThat(c.command.length > 0, "explicit consumer required");
  if (c.kind === "review-load") {
    requireThat(c.command.length === 5 && isAbsolute(c.command[0]) && c.command.slice(1).join(" ") === `--exact ${TEST} --ignored --nocapture`, "review-load requires the exact prebuilt five-pass test");
  } else if (c.kind in CORE_TESTS) {
    const a = c.command;
    requireThat(a.length === 5 && isAbsolute(a[0]) && /^cairn_core-[0-9a-f]+$/.test(basename(a[0])) && a.slice(1).join(" ") === `--exact ${CORE_TESTS[c.kind]} --ignored --nocapture`, `${c.kind} requires the exact prebuilt cairn_core test and no additional arguments`);
    const binary = realpathSync(a[0]);
    const s = lstatSync(a[0]);
    requireThat(s.isFile() && !s.isSymbolicLink() && (s.mode & 0o111) !== 0 && !inside(binary, c.root) && !inside(binary, c.source), `${c.kind} binary must be executable and outside clone root and source`);
    // macOS capture admits a native 64-bit Mach-O, never a renamed shell script.
    const fd = openSync(binary, "r");
    try {
      const magic = Buffer.alloc(4);
      requireThat(readSync(fd, magic, 0, 4, 0) === 4 && magic.equals(Buffer.from([0xcf, 0xfa, 0xed, 0xfe])), `${c.kind} requires a prebuilt native macOS test binary`);
    } finally { closeSync(fd); }
  } else if (c.kind === "execution-placement") {
    const a = c.command;
    requireThat(a.length === 6 && isAbsolute(a[0]) && basename(a[0]) === "execution_placement" && a[1] === "extract" && a[2] === "--clone" && a[3] === "{clone}" && a[4] === "--out" && isAbsolute(a[5]), "execution-placement requires the exact prebuilt execution_placement extract --clone {clone} --out ABSOLUTE_DIR and no additional arguments");
    const binary = realpathSync(a[0]);
    const s = lstatSync(a[0]);
    requireThat(s.isFile() && !s.isSymbolicLink() && (s.mode & 0o111) !== 0 && !inside(binary, canonicalDestination(c.root)) && !inside(binary, canonicalDestination(c.source)), "execution-placement binary must be executable and outside clone root and source");
    const fd = openSync(binary, "r");
    try {
      const magic = Buffer.alloc(4);
      requireThat(readSync(fd, magic, 0, 4, 0) === 4 && magic.equals(Buffer.from([0xcf, 0xfa, 0xed, 0xfe])), "execution-placement requires a prebuilt native macOS binary");
    } finally { closeSync(fd); }
    const output = canonicalDestination(a[5]);
    const forbidden = ["/tmp", "/private/tmp", "/var/tmp", "/private/var/tmp", tmpdir(), ...[process.env.XDG_CACHE_HOME, process.env.CAIRN_TOOL_CACHE].filter((path): path is string => Boolean(path)), c.root, c.source, process.cwd(), resolve(dirname(MODULE_PATH), "..")];
    requireThat(!forbidden.some(root => inside(output, canonicalDestination(root))) && !output.split(sep).includes(".cache"), "execution-placement output must be outside temporary roots, cache, repository, clone root and source");
    // Use the checked canonical path rather than re-traversing an alias at launch.
    a[5] = output;
  } else if (c.kind === "census") {
    const a = c.command;
    requireThat(basename(a[0]) === "bun" && resolve(a[1] ?? "") === resolve("scripts/db-census.ts") && a[2] === "{clone}", "census requires bun scripts/db-census.ts {clone}");
    const flags = new Map<string, string>();
    for (let i = 3; i < a.length; i += 2) {
      requireThat(["--out", "--steps", "--bin", "--pages", "--cap-gb", "--fold-mib"].includes(a[i]) && a[i + 1] && !flags.has(a[i]), "unsupported census flag");
      flags.set(a[i], a[i + 1]);
    }
    requireThat(flags.has("--steps") && flags.get("--steps")!.split(",").every(s => ["fold", "tables", "history", "sample", "queries", "render"].includes(s)), "explicit bounded census steps required; no sibling or full-copy work");
    requireThat(flags.has("--bin") && isAbsolute(flags.get("--bin")!) && existsSync(flags.get("--bin")!), "prebuilt census binary required");
    requireThat(flags.has("--out") && isAbsolute(flags.get("--out")!) && !inside(resolve(flags.get("--out")!), c.root) && !inside(resolve(flags.get("--out")!), c.source), "census output must be outside clone root and source");
  } else if (c.kind === "retention-archive") {
    // retention_clone archive {clone} <archive> <now> <seconds> <report>: the
    // packed-history rehearsal. It reads the live archive through a read-only
    // store (no tmp/ sweep, every put refused) and writes only the clone and
    // its report. The seconds bound its passes inside the window's deadline.
    const a = c.command;
    requireThat(a.length === 7 && isAbsolute(a[0]) && basename(a[0]) === "retention_clone" && existsSync(a[0]) && a[1] === "archive" && a[2] === "{clone}", "retention-archive requires the prebuilt retention_clone archive {clone} ARCHIVE NOW SECONDS REPORT");
    requireThat(isAbsolute(a[3]) && existsSync(join(a[3], "CAIRN-ARCHIVE")) && !inside(resolve(a[3]), c.root), "retention-archive requires an existing archive outside the clone root");
    requireThat(/^[0-9]{10}$/.test(a[4]), "retention-archive clock must be unix seconds");
    requireThat(/^[0-9]+$/.test(a[5]) && Number(a[5]) >= 1 && Number(a[5]) <= RETENTION_ARCHIVE_MAX_S, `retention-archive seconds must be 1 to ${RETENTION_ARCHIVE_MAX_S}`);
    requireThat(isAbsolute(a[6]) && !inside(resolve(a[6]), c.root) && !inside(resolve(a[6]), c.source) && !inside(resolve(a[6]), resolve(a[3])), "retention-archive report must be outside the clone root, source and archive");
  } else if (c.kind === "migration") {
    // retention_clone migration-clone {clone} NAME: one named pending migration,
    // timed as at boot with the log's growth. It writes only the clone.
    const a = c.command;
    requireThat(a.length === 4 && isAbsolute(a[0]) && basename(a[0]) === "retention_clone" && existsSync(a[0]) && a[1] === "migration-clone" && a[2] === "{clone}" && /^[A-Za-z0-9_]+$/.test(a[3]), "migration requires the prebuilt retention_clone migration-clone {clone} NAME");
  } else if (c.kind === "preview-seed") {
    // cairn-orch preview-seed --source {clone} --out SEED: a branch preview's
    // sanitized seed (docs/previews.md), copied by main's own runner binary.
    // It writes only the new seed directory, never the clone root or source.
    const a = c.command;
    requireThat(a.length === 6 && isAbsolute(a[0]) && basename(a[0]) === "cairn-orch" && existsSync(a[0]) && a[1] === "preview-seed" && a[2] === "--source" && a[3] === "{clone}" && a[4] === "--out", "preview-seed requires the prebuilt cairn-orch preview-seed --source {clone} --out SEED");
    const out = resolve(a[5]);
    requireThat(isAbsolute(a[5]) && !existsSync(out) && !inside(out, c.root) && !inside(out, c.source), "preview-seed output must be a new directory outside the clone root and source");
  } else throw new Error("--kind must be review-load, issue-projection, search-eval, execution-placement, census, retention-archive, migration or preview-seed");
}

/** The longest packed-history rehearsal: the window's 900 s, less its 60 s
 * reserve, the clone capture, opening and folding a production-sized clone,
 * and the final fold. */
export const RETENTION_ARCHIVE_MAX_S = 540;

export type Journal = { deleted?: boolean; watchdogMs: number; token: string; parent: number; lease: string; clone: string; report: string; heartbeat: number; started: number; startedUtc: string; groups: number[]; armed: boolean; done: boolean };
type Evidence = { [key: string]: unknown };
function atomicJson(path: string, data: unknown) {
  const tmp = path + "." + process.pid + ".tmp";
  writeFileSync(tmp, JSON.stringify(data, null, 2) + "\n", { mode: 0o600 });
  renameSync(tmp, path);
}
function alive(pid: number) { try { process.kill(pid, 0); return true; } catch (e) { return (e as NodeJS.ErrnoException).code !== "ESRCH"; } }
type Kill = (pid: number, signal: NodeJS.Signals | 0) => void;
const systemKill: Kill = (pid, signal) => { process.kill(pid, signal); };
// Darwin answers EPERM, not ESRCH, while every remaining member of a group has
// exited but is not yet reaped: such a group can run nothing. A group none of
// whose members this user may signal is not one this run started.
const GROUP_GONE = new Set(["ESRCH", "EPERM"]);
/** Signals a process group; false when nothing in it can still run. */
export function signalGroup(pid: number, signal: NodeJS.Signals | 0, kill: Kill = systemKill) {
  try { kill(-pid, signal); return true; }
  catch (e) { if (GROUP_GONE.has((e as NodeJS.ErrnoException).code ?? "")) return false; throw e; }
}
export function groupAlive(pid: number, kill: Kill = systemKill) { return signalGroup(pid, 0, kill); }
const sleep = (ms: number) => new Promise<void>(r => setTimeout(r, ms));
async function stopGroups(groups: number[]) {
  for (const g of groups) signalGroup(g, "SIGTERM");
  const until = performance.now() + 1500;
  while (groups.some(g => groupAlive(g)) && performance.now() < until) await sleep(25);
  for (const g of groups) signalGroup(g, "SIGKILL");
  const reapUntil = performance.now() + 1500;
  while (groups.some(g => groupAlive(g)) && performance.now() < reapUntil) await sleep(25);
  requireThat(!groups.some(g => groupAlive(g)), "measurement descendants still present");
}
async function deleteOwned(j: Journal) {
  requireThat(owned(j.lease, j.token), "lease not owned; refusing cleanup");
  if (existsSync(j.clone)) {
    requireThat(!lstatSync(j.clone).isSymbolicLink() && dirname(j.clone) === dirname(j.lease) && basename(j.clone) === "cairn-snapshot-" + j.token, "unsafe clone path");
    // Clone directory identity is captured in the private lease before any work.
    if (!existsSync(join(j.lease, "clone-identity"))) {
      // A crash between mkdir and identity publication can only leave an empty
      // directory. Never recursively delete an unverified directory.
      await rmdir(j.clone);
      requireThat(!existsSync(j.clone), "empty clone deletion not verified");
      return;
    }
    const identity = JSON.parse(readFileSync(join(j.lease, "clone-identity"), "utf8")) as { dev: number; ino: number };
    const s = lstatSync(j.clone);
    requireThat(s.dev === identity.dev && s.ino === identity.ino, "clone ownership changed");
    await rm(j.clone, { recursive: true });
  }
  requireThat(!existsSync(j.clone), "clone deletion not verified");
}

export type WatchdogDependencies = { now?: () => number; sleep?: (ms: number) => Promise<void>; alive?: (pid: number) => boolean; killOwner?: (pid: number) => void; stopGroups?: (groups: number[]) => Promise<void> };

/** A detached process: no IPC or parent event loop is needed for cleanup. */
export async function watchdog(journalPath: string, fixture: WatchdogDependencies = {}) {
  const pause = fixture.sleep ?? sleep;
  const isAlive = fixture.alive ?? alive;
  const stop = fixture.stopGroups ?? stopGroups;
  let j = JSON.parse(readFileSync(journalPath, "utf8")) as Journal;
  // performance.now has a process-relative origin; journal heartbeat uses epoch
  // monotonic time (hrtime), not wall time, for cross-process supervision.
  const mono = fixture.now ?? (() => Number(process.hrtime.bigint() / 1_000_000n));
  writeFileSync(join(j.lease, "watchdog-ready"), String(process.pid), { flag: "wx" });
  // Startup may lag the owner: even an initially final journal must release
  // its lease through the same finalization path.
  while (true) {
    await pause(100);
    try { j = JSON.parse(readFileSync(journalPath, "utf8")) as Journal; }
    catch { /* Keep the last ownership record; a damaged journal fails closed. */ }
    if (j.done) {
      try {
        releaseLease(j.lease, j.token);
        const report = JSON.parse(readFileSync(j.report, "utf8")) as Evidence;
        atomicJson(j.report, { ...report, status: report.status === "finalizing" ? "completed" : report.status, leaseReleased: true });
      } catch (e) {
        atomicJson(j.report, { status: "cleanup-failed", abortReason: String(e), clone: j.clone, lease: j.lease });
        process.exitCode = 1;
      }
      return;
    }
    if (!isAlive(j.parent) || mono() - j.heartbeat > LIMITS.heartbeatMs || (j.armed && !j.deleted && mono() - j.started >= j.watchdogMs)) {
      let error: string | undefined;
      const previous = existsSync(j.report) ? JSON.parse(readFileSync(j.report, "utf8")) as Evidence : {};
      try {
        // Stop the owner first: it must not resume and create work after cleanup.
        if (isAlive(j.parent)) (fixture.killOwner ?? (pid => process.kill(pid, "SIGKILL")))(j.parent);
        let reapError: unknown;
        try { await stop(j.groups); } catch (e) { reapError = e; }
        await deleteOwned(j);
        // Keep the failed lease and independent reaper alive after unlink, not
        // the expensive clone. No stale ownership is reclaimed automatically.
        while (reapError) {
          atomicJson(j.report, { ...previous, status: "cleanup-failed", abortReason: "watchdog descendant reaping", error: String(reapError), cleanupVerified: true, descendantsStopped: false, lease: j.lease, clone: j.clone });
          await pause(1000);
          try { await stop(j.groups); reapError = undefined; } catch (e) { reapError = e; }
        }
        const processes = Array.isArray(previous.processes) ? previous.processes as Evidence[] : [];
        for (const record of processes) {
          const path = record.resultPath;
          if (typeof path === "string" && inside(path, j.lease) && existsSync(path)) record.consumer = JSON.parse(readFileSync(path, "utf8"));
          record.cleanupGroupGone = true;
          if (record.role === "consumer") previous.consumerTerminal = record;
        }
        atomicJson(j.report, { ...previous, processes, status: "aborted", abortCode: undefined, abortReason: "independent watchdog: owner lost, unresponsive, or deadline reserve reached", checkpointObservationStatus: "owner lost; last known observations retained, recovery interval unresolved", deletionEndUtc: previous.deletionEndUtc ?? new Date().toISOString(), cloneElapsedMs: previous.cloneElapsedMs ?? (j.armed ? mono() - j.started : null), cleanupVerified: true, descendantsStopped: true });
        releaseLease(j.lease, j.token);
        const final = JSON.parse(readFileSync(j.report, "utf8")) as Evidence;
        atomicJson(j.report, { ...final, leaseReleased: true });
      } catch (e) { error = String(e); }
      if (error) {
        atomicJson(j.report, { ...previous, status: "cleanup-failed", abortReason: "watchdog", error, lease: j.lease, clone: j.clone });
        await pause(1000);
        continue; // Retain supervision and retry owned unlink/reaping.
      }
      return;
    }
  }
}

async function worker(go: string, command: string[]) {
  // The owner durably journals this process group before allowing execution.
  const waitUntil = performance.now() + LIMITS.heartbeatMs;
  const lease = dirname(go);
  const owner = JSON.parse(readFileSync(join(lease, "journal.json"), "utf8")) as Journal;
  while (!existsSync(go)) {
    requireThat(performance.now() < waitUntil && alive(owner.parent) && owned(lease, owner.token), "worker launch abandoned");
    await sleep(10);
  }
  requireThat(alive(owner.parent) && owned(lease, owner.token), "worker owner lost");
  const started = performance.now();
  const child = spawn(command[0], command.slice(1), { stdio: "inherit", env: process.env });
  const result: Evidence = { pid: child.pid, startedUtc: new Date().toISOString(), state: "running" };
  atomicJson(go + ".result", result);
  // The group receives TERM together. Stay alive to reap and record the actual
  // consumer exit; if escalation kills us, the journal remains unresolved.
  const stopping = () => {};
  process.on("SIGTERM", stopping); process.on("SIGINT", stopping);
  const code = await new Promise<number>((resolve) => {
    child.once("error", e => { atomicJson(go + ".result", { ...result, state: "spawn-failed", error: String(e), elapsedMs: performance.now() - started }); resolve(1); });
    child.once("exit", (c, s) => { atomicJson(go + ".result", { ...result, state: "exited", exitCode: c, signal: s, endUtc: new Date().toISOString(), elapsedMs: performance.now() - started }); resolve(c ?? (s ? 1 : 0)); });
  });
  process.off("SIGTERM", stopping); process.off("SIGINT", stopping);
  process.exitCode = code;
}

/** Test-only dependencies are never accepted by the command-line parser. */
export type FixtureDependencies = { now?: () => number; spawn?: typeof spawn; groupAlive?: (pid: number) => boolean; platform?: () => string; sample?: () => Sample; validateConsumer?: (c: Config) => void; windowMs?: number; reserveMs?: number; watchdogMs?: number; root?: string; beforeDelete?: () => void; deleteClone?: (remove: () => Promise<void>) => Promise<void>; stopGroups?: (groups: number[]) => Promise<void> };
export async function runWindow(c: Config, fixture: FixtureDependencies = {}) {
  const windowMs = fixture.windowMs ?? LIMITS.windowMs;
  const reserveMs = fixture.reserveMs ?? LIMITS.reserveMs;
  requireThat((fixture.platform ?? platform)() === "darwin", "production census requires macOS strict clonefile");
  requireThat(c.root === (fixture.root ?? "/private/tmp"), "production clone root must be /private/tmp");
  c.source = realpathSync(c.source);
  c.root = realpathSync(c.root);
  c.report = join(realpathSync(dirname(resolve(c.report))), basename(c.report));
  c.helper = realpathSync(c.helper);
  (fixture.validateConsumer ?? validateConsumer)(c);
  requireThat(!inside(c.report, c.source) && !inside(c.report, c.root), "report must be outside clone volume temporary root and source");
  requireThat(existsSync(dirname(c.report)) && !existsSync(c.report), "report parent must exist and report must be new");
  const token = randomUUID();
  const lease = join(c.root, "cairn-census.lease");
  const clone = join(c.root, "cairn-snapshot-" + token);
  const mono = fixture.now ?? (() => Number(process.hrtime.bigint() / 1_000_000n));
  const startProcess = fixture.spawn ?? spawn;
  const isGroupAlive = fixture.groupAlive ?? (pid => groupAlive(pid));
  try { acquireLease(lease, token); }
  catch (e) {
    let previousOwner: unknown = "unreadable or unsafe; inspect ownership before recovery";
    try {
      if (lstatSync(lease).isDirectory() && !lstatSync(lease).isSymbolicLink() && statSync(join(lease, "journal.json")).size <= 65536) previousOwner = JSON.parse(readFileSync(join(lease, "journal.json"), "utf8"));
    } catch { /* Denial is evidence, never permission to reclaim a stale lease. */ }
    atomicJson(c.report, { status: "refused", cloneCreated: false, abortReason: "census lease unavailable; diagnose ownership, never delete another run's lease", error: String(e), lease, previousOwner });
    throw e;
  }
  const journalPath = join(lease, "journal.json");
  const j: Journal = { watchdogMs: fixture.watchdogMs ?? LIMITS.watchdogMs, token, parent: process.pid, lease, clone, report: c.report, heartbeat: mono(), started: mono(), startedUtc: new Date().toISOString(), groups: [], armed: false, done: false };
  const admissionOnly = cpuGate(c.kind) === "admission";
  const sampler = fixture.sample ? undefined : cpuSampler(c.helper);
  let cpuAdmitted = false;
  const report: Evidence = { version: 1, token, source: c.source, clone, approximate: true, transferThroughput: "not applicable (no transfer)", command: c.command, limits: LIMITS, cpuGate: cpuGate(c.kind), samples: [], status: "preflight" };
  let tail: LifecycleTail | undefined;
  let wd: ChildProcess | undefined;
  let timer: ReturnType<typeof setInterval> | undefined;
  let failure: Error | undefined;
  let signal: string | undefined;
  const monitor = new CheckpointMonitor(() => performance.now(), () => Date.now());
  const children: ChildProcess[] = [];
  const save = () => { j.heartbeat = mono(); report.checkpoints = monitor.evidence(); atomicJson(journalPath, j); atomicJson(c.report, report); };
  const sample = () => {
    const s = fixture.sample?.() ?? (() => {
      const fs = statfsSync(c.source);
      return { load: loadavg(), freeBytes: Number(fs.bavail) * Number(fs.bsize), cpu: sampler!.read() };
    })();
    (report.samples as unknown[]).push({ utc: new Date().toISOString(), elapsedMs: j.armed ? mono() - j.started : null, writing: j.armed && !j.deleted, ...s });
    checkSafety(s, { writing: j.armed && !j.deleted, checkCpu: !(admissionOnly && cpuAdmitted) });
  };
  const abort = (e: unknown) => { failure ??= e instanceof Error ? e : new Error(String(e)); };
  const throwIfFailed = () => { if (failure) throw failure; };
  const onInt = () => { signal = "SIGINT"; abort(new Error("signal SIGINT")); };
  const onTerm = () => { signal = "SIGTERM"; abort(new Error("signal SIGTERM")); };
  process.on("SIGINT", onInt); process.on("SIGTERM", onTerm);
  const launches: { record: Evidence; result: string }[] = [];
  async function launch(command: string[], env: NodeJS.ProcessEnv = process.env, consumer = false) {
    throwIfFailed();
    const go = join(lease, "go-" + randomUUID());
    const child = startProcess(BUN, [MODULE_PATH, "--worker", go, ...command], { detached: true, stdio: "inherit", env });
    requireThat(child.pid, "worker failed to spawn");
    children.push(child);
    const record: Evidence = { resultPath: go + ".result", command, workerPid: child.pid, role: consumer ? "consumer" : "clone-helper", startedUtc: new Date().toISOString(), state: "running" };
    launches.push({ record, result: go + ".result" });
    report.processes = launches.map(l => l.record);
    if (consumer) report.consumerTerminal = record;
    // Attach listeners before opening the gate; a fast process can exit at once.
    const done = new Promise<number>((resolve, reject) => { child.once("error", reject); child.once("exit", (code, signal) => { Object.assign(record, { workerExitCode: code, workerSignal: signal, workerEndUtc: new Date().toISOString(), state: "worker-reaped" }); resolve(code ?? 1); }); });
    j.groups.push(child.pid); save();
    writeFileSync(go, "go", { flag: "wx", mode: 0o600 });
    const result = await Promise.race([done, new Promise<never>((_, reject) => {
      const interval = setInterval(() => { if (failure) { clearInterval(interval); reject(failure); } }, 25);
      void done.finally(() => clearInterval(interval)).catch(() => {});
    })]);
    throwIfFailed();
    // A command leader exiting does not mean its descendants exited.
    if (isGroupAlive(child.pid)) { await (fixture.stopGroups ?? stopGroups)([child.pid]); throw new Error("consumer left descendants"); }
    j.groups = j.groups.filter(g => g !== child.pid); save();
    return result;
  }
  try {
    save();
    wd = startProcess(BUN, [MODULE_PATH, "--watchdog", journalPath], { detached: true, stdio: "ignore" });
    requireThat(wd.pid, "watchdog failed to start");
    wd.on("error", abort);
    wd.on("exit", () => { if (!j.done) abort(new Error("watchdog lost")); });
    const readyDeadline = performance.now() + 2000;
    while (!existsSync(join(lease, "watchdog-ready"))) {
      requireThat(!failure && performance.now() < readyDeadline, "watchdog not ready");
      await sleep(10);
    }
    if (sampler) {
      // Watchdog startup and counter priming each have their own time bound.
      save();
      await sampler.start();
    }
    throwIfFailed();
    sample();
    requireThat(!readdirSync(c.root).some(n => n.startsWith("cairn-snapshot-")), "another census clone exists");
    requireThat(statSync(c.source).dev === statSync(c.root).dev, "source and destination devices differ");
    const sizes: Record<string, number> = {};
    for (const name of FILES) { const s = lstatSync(join(c.source, name)); requireThat(s.isFile() && s.dev === statSync(c.root).dev, "missing or unsafe source sidecar"); sizes[name] = s.size; }
    report.sourceLogicalBytes = sizes;
    tail = new LifecycleTail(c.log, monitor);
    report.gates = { passed: true, utc: new Date().toISOString(), device: statSync(c.root).dev, lifecycleOwner: monitor.owner };
    // Prove strict clone support and write/delete permissions using tiny data.
    const fixture = join(lease, "fixture");
    writeFileSync(fixture, "fixture");
    requireThat(await launch([c.helper, fixture, fixture + ".clone"]) === 0, "strict clonefile preflight failed");
    requireThat(readFileSync(fixture + ".clone", "utf8") === "fixture", "clone helper failed fixture");
    writeFileSync(fixture + ".clone", "changed");
    requireThat(readFileSync(fixture, "utf8") === "fixture", "fixture clone alias");
    rmSync(fixture + ".clone"); rmSync(fixture);
    tail.poll(); sample();
    monitor.beginWindow();
    j.started = mono(); j.startedUtc = new Date().toISOString(); j.armed = true;
    report.cloneStartUtc = j.startedUtc;
    report.status = "capturing"; save();
    sample();
    cpuAdmitted = true;
    mkdirSync(clone, { mode: 0o700 });
    // Arming sets cloneStartUtc before its own sample; this marks the clone as made.
    report.cloneCreatedUtc = new Date().toISOString();
    const identity = lstatSync(clone);
    atomicJson(join(lease, "clone-identity"), { dev: identity.dev, ino: identity.ino });
    timer = setInterval(() => {
      try {
        requireThat(wd && wd.exitCode === null && wd.signalCode === null, "watchdog lost");
        tail!.poll();
        sample();
        requireThat(mono() - j.started < windowMs - reserveMs, "consumer deadline reserve reached");
        save();
      } catch (e) { abort(e); }
    }, 250);
    for (const name of FILES) {
      const code = await launch([c.helper, join(c.source, name), join(clone, name)]);
      requireThat(code === 0 && lstatSync(join(clone, name)).isFile(), "incomplete or failed clone capture");
    }
    const markerUtc = new Date().toISOString();
    writeFileSync(join(clone, "TAKEN_WHILE_RUNNING"), markerUtc + "\n", { flag: "wx" });
    report.marker = { name: "TAKEN_WHILE_RUNNING", utc: markerUtc };
    report.cloneEndUtc = markerUtc;
    report.cloneCaptureElapsedMs = mono() - j.started;
    tail.poll(); sample();
    report.status = "consumer"; report.consumerStartUtc = new Date().toISOString(); save();
    const command = c.command.map(a => a === "{clone}" ? clone : a);
    report.expandedCommand = command;
    const consumerStartedMono = mono();
    report.consumerStartedMonotonicMs = consumerStartedMono;
    const code = await launch(command, { ...process.env, CAIRN_CENSUS_DB: join(clone, "cairn.db"), CAIRN_REVIEW_CLONE_DB: join(clone, "cairn.db"), CAIRN_MEASURE_DB: join(clone, "cairn.db") }, true);
    report.consumerElapsedMs = mono() - consumerStartedMono;
    report.consumerExit = code;
    report.consumerEndUtc = new Date().toISOString();
    requireThat(code === 0, "consumer nonzero exit");
  } catch (e) { abort(e); }
  finally {
    if (timer) clearInterval(timer);
    try {
      // Keep watchdog heartbeats alive while stopping/reaping and deleting.
      timer = setInterval(() => {
        try { if (tail) tail.poll(); if (!j.deleted) sample(); }
        catch (e) { abort(e); }
        try { save(); } catch { /* watchdog owns recovery */ }
      }, 100);
      let reapFailure: unknown;
      try { await (fixture.stopGroups ?? stopGroups)(j.groups); }
      catch (e) { reapFailure = e; abort(e); report.reapError = String(e); }
      // Unlinking does not require successful reaping. Never pin a clone merely
      // because a descendant is uninterruptible or a signal failed.

      for (const l of launches) {
        if (existsSync(l.result)) l.record.consumer = JSON.parse(readFileSync(l.result, "utf8"));
        else l.record.consumer = { state: "not-observed" };
      }
      if (report.consumerStartedMonotonicMs !== undefined && report.consumerElapsedMs === undefined) report.consumerElapsedMs = mono() - Number(report.consumerStartedMonotonicMs);
      if (tail) { try { tail.poll(); sample(); } catch (e) { abort(e); } }
      fixture.beforeDelete?.();
      if (existsSync(clone)) await (fixture.deleteClone ?? (remove => remove()))(() => deleteOwned(j));
      const deletionUnixMs = Date.now();
      monitor.endWindow(deletionUnixMs);
      report.deletionEndUtc = new Date(deletionUnixMs).toISOString();
      report.cloneElapsedMs = j.armed ? mono() - j.started : null;
      report.cleanupVerified = !existsSync(clone);
      sampler?.stop();
      j.deleted = true; save();
      if (reapFailure) await (fixture.stopGroups ?? stopGroups)(j.groups);
      await Promise.all(children.map(child => child.exitCode !== null || child.signalCode !== null ? Promise.resolve() : new Promise<void>(r => child.once("exit", () => r()))));
      report.descendantsStopped = true;
      for (const l of launches) if (existsSync(l.result)) l.record.consumer = JSON.parse(readFileSync(l.result, "utf8"));
      if (report.consumerStartedMonotonicMs !== undefined && report.consumerExit === undefined) {
        report.consumerElapsedMs = mono() - Number(report.consumerStartedMonotonicMs);
        const terminal = report.consumerTerminal as Evidence | undefined;
        report.consumerEndUtc = (terminal?.consumer as Evidence | undefined)?.endUtc ?? terminal?.workerEndUtc;
      }
      if (tail) {
        try { tail.poll(); } catch (e) { abort(e); }
        const followUntil = performance.now() + LIMITS.passMs + LIMITS.heartbeatMs;
        // Deletion cannot cancel a production fold. Observe its real completion
        // without retaining the clone; loss or expiry remains an honest abort.
        while ((monitor.active || monitor.engineInFlight) && performance.now() < followUntil) {
          if (performance.now() - monitor.lastMono > LIMITS.heartbeatMs) break;
          await sleep(100);
          try { tail.poll(); } catch (e) { abort(e); }
        }
        if (monitor.active || monitor.engineInFlight) abort(new Error("overlapping checkpoint unresolved after deletion"));
        report.checkpointFollowupEndUtc = new Date().toISOString();
      }
      if (j.armed && Number(report.cloneElapsedMs) > windowMs) abort(new Error("900-second deletion deadline exceeded"));
      report.checkpoints = monitor.evidence();
      report.status = failure ? "aborted" : "finalizing";
      report.abortReason = failure?.message;
      report.abortCode = failure instanceof CpuRefusal ? failure.code : undefined;
      report.signal = signal;
      if (timer) { clearInterval(timer); timer = undefined; }
      j.done = true; save();
      if (wd) await new Promise<void>(r => { if (wd!.exitCode !== null || wd!.signalCode !== null) r(); else wd!.once("exit", () => r()); });
      if (existsSync(lease) && !existsSync(join(lease, "watchdog-ready")) && !j.armed) releaseLease(lease, token);
      requireThat(!existsSync(lease), "watchdog did not release owned lease");
      report.status = failure ? "aborted" : "completed";
      report.leaseReleased = true;
      atomicJson(c.report, report);
    } catch (e) {
      abort(e); report.status = "cleanup-failed"; report.abortReason = failure?.message;
      delete report.abortCode;
      atomicJson(c.report, report);
      // Do not disarm the independent watchdog after failed cleanup.
    } finally {
      if (timer) clearInterval(timer);
      sampler?.stop();
      tail?.close();
      process.off("SIGINT", onInt); process.off("SIGTERM", onTerm);
    }
  }
  if (j.done && wd) await new Promise<void>(r => { if (wd!.exitCode !== null || wd!.signalCode !== null) r(); else wd!.once("exit", () => r()); });
  requireThat(!failure, failure?.message ?? "census aborted");
  return report;
}

function parse(argv: string[]): Config {
  const split = argv.indexOf("--");
  requireThat(split >= 0, "usage: db-census-window --source DIR --log FILE --report FILE --clone-helper FILE --kind review-load|issue-projection|census|retention-archive -- COMMAND ARGS");
  const flags = new Map<string, string>();
  for (let i = 0; i < split; i += 2) { requireThat(["--source", "--log", "--report", "--clone-helper", "--kind"].includes(argv[i]) && argv[i + 1] && !flags.has(argv[i]), "invalid or duplicate flag"); flags.set(argv[i], argv[i + 1]); }
  for (const f of ["--source", "--log", "--report", "--clone-helper", "--kind"]) requireThat(flags.has(f), "missing " + f);
  return { source: resolve(flags.get("--source")!), root: "/private/tmp", log: resolve(flags.get("--log")!), report: resolve(flags.get("--report")!), helper: resolve(flags.get("--clone-helper")!), kind: flags.get("--kind")!, command: argv.slice(split + 1) };
}
if (import.meta.main) {
  const args = process.argv.slice(2);
  try {
    if (args[0] === "--watchdog") await watchdog(args[1]);
    else if (args[0] === "--worker") await worker(args[1], args.slice(2));
    else await runWindow(parse(args));
  } catch (e) { console.error(String(e)); process.exitCode = 1; }
}
