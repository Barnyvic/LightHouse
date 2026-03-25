/**
 * Language: TypeScript 5.x (Node.js 18+)
 * How to run: npx ts-node reconcile_events.ts <input_file> <conflict_window_seconds> <dedup_strategy>
 * Assumptions: To guarantee global ordering by workflow_id, per-workflow output may be spooled and emitted after the input stream completes.
 * Assumptions: If a timestamp has no timezone suffix, it is treated as UTC.
 */

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import * as readline from "node:readline";

type DedupStrategy = "sequence" | "timestamp";

const EVENT_ID_RE = /^evt_[A-Za-z0-9]+$/;

type JsonObject = Record<string, unknown>;

type Transition = { from: string; to: string };

type StatusTombstone = {
  event_id: string;
  workflow_id: string;
  status: "SUPERSEDED";
  superseded_by: string;
  original_transition: Transition;
};

type GapMarker = {
  type: "GAP";
  workflow_id: string;
  expected_from: string;
  actual_from: string;
  between_events: [string, string];
  timestamp: string;
};

type SummaryRecord = {
  type: "SUMMARY";
  workflow_id: string;
  no_ops_removed: number;
  total_events_processed: number;
  total_conflicts_resolved: number;
  total_duplicates_removed: number;
  total_malformed_skipped: number;
  transition_chain: string[];
  gaps_detected: number;
};

type ParsedEvent = {
  event_id: string;
  workflow_id: string;
  timestampMs: number;
  timestampIso: string;
  source_service: string;
  sequence: number;
  from: string;
  to: string;
  metadata: unknown;
  raw: JsonObject;
  duplicates_removed: number;
};

type WorkflowSummary = {
  workflow_id: string;
  no_ops_removed: number;
  total_events_processed: number;
  total_conflicts_resolved: number;
  total_duplicates_removed: number;
  total_malformed_skipped: number;
  gaps_detected: number;
  transition_chain_states: string[];
};

function parseIsoToUtcMs(value: unknown): { ms: number; iso: string } | null {
  if (typeof value !== "string" || value.trim() === "") return null;
  const s = value.trim();
  const hasTZ = /[zZ]$|[+\-]\d{2}:\d{2}$/.test(s);
  const normalized = hasTZ ? s : `${s}Z`;
  const ms = Date.parse(normalized);
  if (!Number.isFinite(ms)) return null;
  return { ms, iso: new Date(ms).toISOString() };
}

function isNonEmptyString(x: unknown): x is string {
  return typeof x === "string" && x.length > 0;
}

function asPositiveInt(x: unknown): number | null {
  if (typeof x !== "number" || !Number.isInteger(x) || x < 1) return null;
  return x;
}

function safeJsonParse(line: string): unknown | null {
  try {
    return JSON.parse(line);
  } catch {
    return null;
  }
}

function validateAndParseEvent(line: string): { evt: ParsedEvent | null; workflowIdForMalformed: string } {
  const parsed = safeJsonParse(line);
  if (parsed === null || typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return { evt: null, workflowIdForMalformed: "__global__" };
  }
  const obj = parsed as JsonObject;

  const workflow_id = obj["workflow_id"];
  const workflowIdForMalformed = isNonEmptyString(workflow_id) ? workflow_id : "__global__";

  const event_id = obj["event_id"];
  if (!isNonEmptyString(event_id) || !EVENT_ID_RE.test(event_id)) return { evt: null, workflowIdForMalformed };
  if (!isNonEmptyString(workflow_id)) return { evt: null, workflowIdForMalformed };

  const ts = parseIsoToUtcMs(obj["timestamp"]);
  if (ts === null) return { evt: null, workflowIdForMalformed };

  const source_service = obj["source_service"];
  if (!isNonEmptyString(source_service)) return { evt: null, workflowIdForMalformed };

  const sequence = asPositiveInt(obj["sequence"]);
  if (sequence === null) return { evt: null, workflowIdForMalformed };

  const transition = obj["transition"];
  if (typeof transition !== "object" || transition === null || Array.isArray(transition)) return { evt: null, workflowIdForMalformed };
  const tr = transition as JsonObject;
  const from = tr["from"];
  const to = tr["to"];
  if (!isNonEmptyString(from) || !isNonEmptyString(to)) return { evt: null, workflowIdForMalformed };

  const metadata = obj["metadata"] ?? null;

  return {
    evt: {
      event_id,
      workflow_id,
      timestampMs: ts.ms,
      timestampIso: ts.iso,
      source_service,
      sequence,
      from,
      to,
      metadata,
      raw: obj,
      duplicates_removed: 0,
    },
    workflowIdForMalformed,
  };
}

function jsonLine(obj: unknown): string {
  return JSON.stringify(obj);
}

function midpointMs(a: number, b: number): number {
  const lo = Math.min(a, b);
  const hi = Math.max(a, b);
  return lo + Math.floor((hi - lo) / 2);
}

function compareEventsForDedupKeep(a: ParsedEvent, b: ParsedEvent, strategy: DedupStrategy): ParsedEvent {
  if (strategy === "sequence") {
    return a.event_id <= b.event_id ? a : b;
  }
  if (a.timestampMs !== b.timestampMs) return a.timestampMs < b.timestampMs ? a : b;
  return a.event_id <= b.event_id ? a : b;
}

function conflictWinner(a: ParsedEvent, b: ParsedEvent): ParsedEvent {
  if (a.sequence !== b.sequence) return a.sequence > b.sequence ? a : b;
  if (a.timestampMs !== b.timestampMs) return a.timestampMs > b.timestampMs ? a : b;
  if (a.source_service !== b.source_service) return a.source_service < b.source_service ? a : b;
  return a.event_id <= b.event_id ? a : b;
}

class WorkflowBuffer {
  readonly workflow_id: string;
  private readonly conflictWindowMs: number;
  private readonly dedupStrategy: DedupStrategy;

  private readonly summary: WorkflowSummary;
  private readonly chainSeen = new Set<string>();
  private lastEmittedSurvivor: ParsedEvent | null = null;

  private readonly dedupMap = new Map<string, ParsedEvent>();

  private events: ParsedEvent[] = [];

  latestSeenMs: number = -Infinity;

  constructor(workflowId: string, conflictWindowSeconds: number, dedupStrategy: DedupStrategy) {
    this.workflow_id = workflowId;
    this.conflictWindowMs = Math.max(0, Math.floor(conflictWindowSeconds * 1000));
    this.dedupStrategy = dedupStrategy;
    this.summary = {
      workflow_id: workflowId,
      no_ops_removed: 0,
      total_events_processed: 0,
      total_conflicts_resolved: 0,
      total_duplicates_removed: 0,
      total_malformed_skipped: 0,
      gaps_detected: 0,
      transition_chain_states: [],
    };
  }

  incMalformedLine(): void {
    this.summary.total_events_processed += 1;
    this.summary.total_malformed_skipped += 1;
  }

  getSummaryRecord(): SummaryRecord {
    return {
      type: "SUMMARY",
      workflow_id: this.workflow_id,
      no_ops_removed: this.summary.no_ops_removed,
      total_events_processed: this.summary.total_events_processed,
      total_conflicts_resolved: this.summary.total_conflicts_resolved,
      total_duplicates_removed: this.summary.total_duplicates_removed,
      total_malformed_skipped: this.summary.total_malformed_skipped,
      transition_chain: this.summary.transition_chain_states,
      gaps_detected: this.summary.gaps_detected,
    };
  }

  ingestEvent(evt: ParsedEvent): void {
    this.summary.total_events_processed += 1;
    this.latestSeenMs = Math.max(this.latestSeenMs, evt.timestampMs);

    if (evt.from === evt.to) {
      this.summary.no_ops_removed += 1;
      return;
    }

    const dupKey = `${evt.source_service}|${evt.sequence}`;

    const existing = this.dedupMap.get(dupKey);
    if (!existing) {
      this.dedupMap.set(dupKey, evt);
      this.events.push(evt);
      return;
    }

    const keep = compareEventsForDedupKeep(existing, evt, this.dedupStrategy);
    if (keep === existing) {
      existing.duplicates_removed += 1;
    } else {
      keep.duplicates_removed += existing.duplicates_removed + 1;
      this.dedupMap.set(dupKey, keep);
      const idx = this.events.findIndex((e) => e === existing);
      if (idx >= 0) this.events[idx] = keep;
    }
    this.summary.total_duplicates_removed += 1;
  }

  /**
   * Flushes items with timestamp <= flushBeforeMs into a finalized, ordered timeline with tombstones + gaps.
   * Returns: JSON lines to write to the workflow's output spool.
   */
  flush(flushBeforeMs: number): string[] {  
    const flushable: ParsedEvent[] = [];
    const keep: ParsedEvent[] = [];
    for (const e of this.events) {
      if (e.timestampMs <= flushBeforeMs) flushable.push(e);
      else keep.push(e);
    }
    if (flushable.length === 0) {
      this.events = keep;
      return [];
    }

    flushable.sort((a, b) => (a.timestampMs - b.timestampMs) || a.event_id.localeCompare(b.event_id));

    const alive = new Map<string, ParsedEvent>();
    for (const e of flushable) alive.set(e.event_id, e);

    const tombstonesByWinner = new Map<string, StatusTombstone[]>();

    for (let i = 0; i < flushable.length; i++) {
      const a = flushable[i];
      if (!alive.has(a.event_id)) continue;
      for (let j = i + 1; j < flushable.length; j++) {
        const b = flushable[j];
        if (!alive.has(b.event_id)) continue;
        if (b.timestampMs - a.timestampMs > this.conflictWindowMs) break;
        if (a.source_service === b.source_service) continue;
        if (a.from !== b.from) continue;
        if (a.to === b.to) continue;

        const winner = conflictWinner(a, b);
        const loser = winner === a ? b : a;
        if (!alive.has(winner.event_id) || !alive.has(loser.event_id)) continue;

        alive.delete(loser.event_id);
        this.summary.total_conflicts_resolved += 1;

        const ts: StatusTombstone = {
          event_id: loser.event_id,
          workflow_id: loser.workflow_id,
          status: "SUPERSEDED",
          superseded_by: winner.event_id,
          original_transition: { from: loser.from, to: loser.to },
        };
        const arr = tombstonesByWinner.get(winner.event_id) ?? [];
        arr.push(ts);
        tombstonesByWinner.set(winner.event_id, arr);
      }
    }

    const survivors = flushable.filter((e) => alive.has(e.event_id));
    survivors.sort((a, b) => (a.timestampMs - b.timestampMs) || a.event_id.localeCompare(b.event_id));

    for (const e of flushable) {
      const dupKey = `${e.source_service}|${e.sequence}`;
      this.dedupMap.delete(dupKey);
    }

    const outputLines: string[] = [];
    let prevEvent: ParsedEvent | null = this.lastEmittedSurvivor;

    for (const e of survivors) {

      if (prevEvent && prevEvent.to !== e.from) {
        const gapTsMs = midpointMs(prevEvent.timestampMs, e.timestampMs);
        const gap: GapMarker = {
          type: "GAP",
          workflow_id: this.workflow_id,
          expected_from: prevEvent.to,
          actual_from: e.from,
          between_events: [prevEvent.event_id, e.event_id],
          timestamp: new Date(gapTsMs).toISOString(),
        };
        this.summary.gaps_detected += 1;
        outputLines.push(jsonLine(gap));
      }

      const outObj: JsonObject = { ...e.raw };
      if (e.duplicates_removed > 0) outObj["duplicates_removed"] = e.duplicates_removed;
      outObj["timestamp"] = e.timestampIso;
      outputLines.push(jsonLine(outObj));

      const tombs = tombstonesByWinner.get(e.event_id);
      if (tombs) {
        tombs.sort((x, y) => x.event_id.localeCompare(y.event_id));
        for (const t of tombs) outputLines.push(jsonLine(t));
      }

      this._chainAdd(e.from);
      this._chainAdd(e.to);

      prevEvent = e;
    }

    this.lastEmittedSurvivor = prevEvent;
    this.events = keep;
    return outputLines;
  }

  private _chainAdd(state: string): void {
    if (this.chainSeen.has(state)) return;
    this.chainSeen.add(state);
    this.summary.transition_chain_states.push(state);
  }
}

type SpoolInfo = { filePath: string; stream: fs.WriteStream };

function ensureDir(p: string): void {
  fs.mkdirSync(p, { recursive: true });
}

function spoolPathForWorkflow(spoolDir: string, workflowId: string): string {
  const safe = Buffer.from(workflowId, "utf8").toString("base64url");
  return path.join(spoolDir, `${safe}.ndjson`);
}

async function* readLines(filePath: string): AsyncGenerator<string> {
  const input = fs.createReadStream(filePath, { encoding: "utf8" });
  const rl = readline.createInterface({ input, crlfDelay: Infinity });
  for await (const line of rl) yield line;
}

/**
 * Returns an async generator of reconciled NDJSON lines (strings).
 */
export async function* reconcile_events(
  file_path: string,
  conflict_window_seconds: number,
  dedup_strategy: DedupStrategy,
): AsyncGenerator<string> {
  const conflictWindowMs = Math.max(0, Math.floor(conflict_window_seconds * 1000));
  const flushLagMs = conflictWindowMs * 2;

  const spoolDir = fs.mkdtempSync(path.join(os.tmpdir(), "event-reconciler-"));
  ensureDir(spoolDir);

  const buffers = new Map<string, WorkflowBuffer>();
  const spools = new Map<string, SpoolInfo>();

  function getBuffer(workflowId: string): WorkflowBuffer {
    let b = buffers.get(workflowId);
    if (!b) {
      b = new WorkflowBuffer(workflowId, conflict_window_seconds, dedup_strategy);
      buffers.set(workflowId, b);
    }
    return b;
  }

  function getSpool(workflowId: string): SpoolInfo {
    let s = spools.get(workflowId);
    if (!s) {
      const fp = spoolPathForWorkflow(spoolDir, workflowId);
      const stream = fs.createWriteStream(fp, { encoding: "utf8" });
      s = { filePath: fp, stream };
      spools.set(workflowId, s);
    }
    return s;
  }

  function writeLines(workflowId: string, lines: string[]): void {
    if (lines.length === 0) return;
    const spool = getSpool(workflowId);
    for (const ln of lines) spool.stream.write(ln + "\n");
  }

  let globalMaxTsMs = -Infinity;

  for await (const line of readLines(file_path)) {
    const { evt, workflowIdForMalformed } = validateAndParseEvent(line);
    if (!evt) {
      getBuffer(workflowIdForMalformed).incMalformedLine();
      continue;
    }

    globalMaxTsMs = Math.max(globalMaxTsMs, evt.timestampMs);
    getBuffer(evt.workflow_id).ingestEvent(evt);

    const flushBefore = globalMaxTsMs - flushLagMs;
    for (const [wid, buf] of buffers) {
      if (buf.latestSeenMs <= flushBefore) {
        const outLines = buf.flush(flushBefore);
        writeLines(wid, outLines);
      }
    }
  }

  for (const [wid, buf] of buffers) {
    const outLines = buf.flush(Number.POSITIVE_INFINITY);
    writeLines(wid, outLines);
  }

  await Promise.all(
    Array.from(spools.values()).map(
      (s) =>
        new Promise<void>((resolve) => {
          s.stream.end(() => resolve());
        }),
    ),
  );

  const workflowIds = Array.from(buffers.keys()).sort((a, b) => a.localeCompare(b));

  for (const wid of workflowIds) {
    const s = spools.get(wid);
    if (!s) continue;
    const rs = fs.createReadStream(s.filePath, { encoding: "utf8" });
    const rl = readline.createInterface({ input: rs, crlfDelay: Infinity });
    for await (const l of rl) {
      if (l.trim() !== "") yield l;
    }
  }

  for (const wid of workflowIds) {
    const buf = buffers.get(wid);
    if (!buf) continue;
    yield jsonLine(buf.getSummaryRecord());
  }

  try {
    for (const s of spools.values()) fs.unlinkSync(s.filePath);
    fs.rmdirSync(spoolDir);
  } catch {
    
  }
}

async function main(argv: string[]): Promise<void> {
  const [inputFile, conflictWindowStr, dedupStr] = argv.slice(2);
  if (!inputFile || !conflictWindowStr || !dedupStr) {
    process.stderr.write(
      "Usage: ts-node reconcile_events.ts <input_file> <conflict_window_seconds> <dedup_strategy>\n",
    );
    process.exitCode = 2;
    return;
  }
  const conflictWindow = Number(conflictWindowStr);
  const dedup = dedupStr === "sequence" || dedupStr === "timestamp" ? (dedupStr as DedupStrategy) : null;
  if (!Number.isFinite(conflictWindow) || conflictWindow < 0 || !dedup) {
    process.stderr.write("Invalid arguments.\n");
    process.exitCode = 2;
    return;
  }
  for await (const outLine of reconcile_events(inputFile, conflictWindow, dedup)) {
    process.stdout.write(outLine + "\n");
  }
}

if (require.main === module) {
  main(process.argv);
}

