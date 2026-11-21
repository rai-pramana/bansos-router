import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { ADAPTERS } from "../adapters";
import { effectiveBind, effectivePort, loadConfig, loadConfigWarnings } from "../daemon/state";
import { START_MARKER } from "../adapters/types";
import { expandHome, parseJsonc } from "./write";
import { checkUpdate, updateNotice } from "../update";
import { autostartStatus } from "./autostart";

export async function runDoctor(argv: string[] = []): Promise<number> {
  const base = `http://${effectiveBind()}:${effectivePort()}`;

  // `--lanes` answers one question only: is traffic working RIGHT NOW.
  //
  // The setup checks below are about how the daemon was installed, which is stable and
  // rarely the reason a request failed. Every real incident in this lane was a runtime
  // one - a spent model row, a dead tunnel, a walk that burned its clock - and the only
  // way to see it was to tail journald and reconstruct it by hand. A single command that
  // states the live picture is worth more than another install check.
  if (argv.includes("--lanes") || argv.includes("--live")) return laneReport(base);

  let failures = 0;

  // 1. daemon reachable?
  try {
    const res = await fetch(`${base}/healthz`, { signal: AbortSignal.timeout(2000) });
    const body = (await res.json()) as { modelCount?: number; relay?: { enabled: boolean; url: string } };
    console.log(`✓ daemon      ok at ${base} (${body.modelCount ?? "?"} models)`);
    if (body.relay?.enabled && body.relay.url) {
      console.log(`✓ relay       on (${body.relay.url})`);
    } else {
      console.log(`· relay       disabled (direct)`);
    }
  } catch {
    console.error(`✗ daemon      not reachable at ${base}`);
    console.error(`  fix: run "bansos start" (or "bansosd") in another terminal`);
    failures++;
  }

  // One line of the LIVE picture, so the default run is not blind to a spent row.
  //
  // A parked row is normal on a free tier and is reported with "·" (informational), not
  // as a failure: making it an error would leave doctor permanently red and train the
  // operator to ignore it. Only "every model parked" is a real failure.
  const parks = await getJson<{ count: number; models: number; usable: number }>(`${base}/bansos/parks`, 2000);
  if (parks) {
    if (parks.usable === 0) {
      console.error(`✗ lanes       every published model is parked (${parks.models}) - run "bansos doctor --lanes"`);
      failures++;
    } else if (parks.count > 0) {
      console.log(`· lanes       ${parks.count} of ${parks.models} models parked, ${parks.usable} usable (bansos doctor --lanes)`);
    } else {
      console.log(`· lanes       no model parked (bansos doctor --lanes)`);
    }
  }

  const warnings = loadConfigWarnings();
  if (warnings.length > 0) {
    for (const w of warnings) console.error(`✗ security    ${w}`);
    failures++;
  } else {
    const { mode, dlp } = loadConfig().security;
    console.log(`✓ security    ${mode} mode${mode === "strict" ? ` (dlp: ${dlp})` : ""}`);
  }

  const autostart = autostartStatus();
  if (autostart.broken) {
    console.error(`✗ autostart   points at a path that no longer exists (run: bansos autostart on)`);
    failures++;
  } else if (autostart.enabled) {
    console.log(`✓ autostart   on (${autostart.manager})`);
  } else {
    console.log(`· autostart   off${autostart.supported ? " (bansos autostart on)" : ""}`);
  }
  // zen models readiness
  const whichCmd = process.platform === "win32" ? "where" : "which";
  let hasOpenCode = false;
  try {
    hasOpenCode = spawnSync(whichCmd, ["opencode"], { encoding: "utf-8", timeout: 1000 }).status === 0;
  } catch {}
  const hasBun = "Bun" in globalThis || (() => {
    try {
      if (spawnSync(whichCmd, ["bun"], { encoding: "utf-8", timeout: 1000 }).status === 0) return true;
    } catch {}
    const binName = process.platform === "win32" ? "bun.exe" : "bun";
    const candidates = [
      path.join(os.homedir(), ".bun", "bin", binName),
      "/usr/local/bin/bun",
      "/usr/bin/bun",
    ];
    return candidates.some((c) => fs.existsSync(c));
  })();
  if (hasOpenCode) {
    console.log(`✓ opencode    installed (Zen free models ready)`);
  } else if (hasBun) {
    console.log(`✓ runtime     bun detected (Zen free models ready)`);
  } else {
    console.log(`· opencode    not installed (Zen models require opencode or bun; Kilo/LLM7/OVH work directly)`);
  }


  // 2. per-harness config files.
  for (const h of harnessStatuses()) {
    if (h.status === "missing") {
      console.log(`· ${h.id.padEnd(12)} not configured (bansos setup ${h.id})`);
    } else if (h.status === "configured") {
      console.log(`✓ ${h.id.padEnd(12)} configured (${h.path})`);
    } else {
      console.log(`· ${h.id.padEnd(12)} file exists but no bansos config (${h.path})`);
    }
  }

  // 3. update available?
  const notice = updateNotice(await checkUpdate());
  if (notice) console.log(`\n${notice}`);

  return failures > 0 ? 1 : 0;
}

export type HarnessStatus = { id: string; status: "configured" | "unconfigured" | "missing"; path?: string };

// adapter config paths can point at a binary store (9router keeps its registry in
// data.sqlite), and parseJsonc is a per-character scanner whose trailing-comma trim
// is O(n^2) — scanning a multi-megabyte blob as text wedges the event loop
const MAX_TEXT_CONFIG_BYTES = 1 << 20;

export function harnessStatuses(): HarnessStatus[] {
  return ADAPTERS.map((adapter) => {
    const found = adapter.configPaths.map(expandHome).find((p) => fs.existsSync(p));
    if (!found) return { id: adapter.id, status: "missing" };

    if (found.endsWith(".sqlite")) {
      const configured = adapter.undoKeys ? sqliteKeysExist(found, adapter.undoKeys) : false;
      return { id: adapter.id, status: configured ? "configured" : "unconfigured", path: found };
    }

    let content = "";
    try {
      if (fs.statSync(found).size > MAX_TEXT_CONFIG_BYTES) {
        return { id: adapter.id, status: "unconfigured", path: found };
      }
      content = fs.readFileSync(found, "utf8");
    } catch {
      return { id: adapter.id, status: "unconfigured", path: found };
    }
    if (content.includes("\u0000")) {
      return { id: adapter.id, status: "unconfigured", path: found };
    }
    const configured = adapter.undoKeys
      ? hasKeys(content, adapter.undoKeys)
      : (adapter.detect?.(content) ?? content.includes(START_MARKER));
    return { id: adapter.id, status: configured ? "configured" : "unconfigured", path: found };
  });
}

// undo keys are "<table>.<id>" pairs; a row hit means the harness was set up
function sqliteKeysExist(dbPath: string, keys: string[]): boolean {
  const valid = keys
    .map((k) => k.split("."))
    .filter(([table, id]) => Boolean(table && id && /^[A-Za-z_]\w*$/.test(table)));
  if (valid.length === 0) return false;

  try {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const sqliteMod = (globalThis as any).process?.getBuiltinModule?.("node:sqlite");
    if (sqliteMod?.DatabaseSync) {
      const db = new sqliteMod.DatabaseSync(dbPath, { readOnly: true });
      try {
        return valid.some(([table, id]) =>
          Boolean(db.prepare(`SELECT 1 FROM ${table} WHERE id = ?`).get(id)),
        );
      } finally {
        db.close();
      }
    }
  } catch {
    // not a readable database (or no sqlite support in this runtime): report unconfigured
  }
  return false;
}

function hasKeys(content: string, keys: string[]): boolean {
  try {
    const obj = parseJsonc(content);
    const first = keys[0];
    if (!first) return false;
    let cur: unknown = obj;
    for (const p of first.split(".")) {
      const match = p.endsWith("*")
        ? (k: unknown) => typeof k === "string" && k.startsWith(p.slice(0, -1))
        : (k: unknown) => k === p;
      if (Array.isArray(cur)) {
        cur = cur.find((item) => {
          const rec = item as Record<string, unknown> | null;
          return rec && typeof rec === "object" && match(rec.id ?? rec.title ?? rec.model);
        });
      } else if (cur && typeof cur === "object") {
        const k = Object.keys(cur).find(match);
        cur = k === undefined ? undefined : (cur as Record<string, unknown>)[k];
      } else {
        cur = undefined;
      }
      if (cur === undefined) return false;
    }
    return true;
  } catch {
    return false;
  }
}


// ---------------------------------------------------------------------------
// Live lane report
// ---------------------------------------------------------------------------

type ParkRow = {
  model: string;
  remainingMs: number;
  until: string;
  kind: string;
  status?: number;
  message?: string;
};

type EventRow = {
  model?: string;
  status?: string;
  durationMs?: number;
  relay?: string;
  upstream?: string;
  timestamp?: number;
};

// The egress that carried the request. `relay` is set to the literal "warp" or
// "proxy-free" by the relay layer, empty for the house IP, and a URL for the fleet.
function laneSource(e: EventRow): string {
  const r = e.relay ?? "";
  if (r === "warp") return "warp";
  if (r === "proxy-free") return "proxy-free";
  if (!r) return "house";
  return "relay";
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] ?? 0;
}

function humanMs(ms: number): string {
  if (ms >= 3_600_000) return `${(ms / 3_600_000).toFixed(1)}h`;
  if (ms >= 60_000) return `${Math.round(ms / 60_000)}m`;
  if (ms >= 1_000) return `${(ms / 1_000).toFixed(1)}s`;
  return `${Math.round(ms)}ms`;
}

// Local wall clock, because the operator compares it to "now", not to UTC.
function clockOf(iso: string): string {
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

async function getJson<T>(url: string, ms = 4000): Promise<T | null> {
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(ms) });
    if (!res.ok) return null;
    return (await res.json()) as T;
  } catch {
    return null;
  }
}

/**
 * Is the lane actually serving?
 *
 * Prints, in order: what is parked and until when, how the recent traffic split by
 * egress, and the worst of the recent failures. Ends with a single verdict line so it
 * can be read by a human or grepped by a script.
 *
 * Exit codes: 0 healthy or degraded-but-serving, 1 nothing usable, 2 daemon down.
 * Degraded is deliberately an exit 0: a parked row is normal operation on a free tier,
 * and a monitor that pages on it would train the operator to ignore the alarm.
 */
export async function laneReport(base: string): Promise<number> {
  const [health, parks, events] = await Promise.all([
    getJson<{ modelCount?: number; uptimeSeconds?: number; relay?: { enabled: boolean; url: string } }>(`${base}/healthz`, 2000),
    getJson<{ count: number; models: number; usable: number; parks: ParkRow[] }>(`${base}/bansos/parks`),
    getJson<{ events: EventRow[] }>(`${base}/bansos/events?limit=100`),
  ]);

  if (!health) {
    console.error(`✗ lanes       daemon not reachable at ${base}`);
    console.error(`  fix: run "bansos start" (or "bansosd") in another terminal`);
    return 2;
  }

  const published = parks?.models ?? health.modelCount ?? 0;
  const rows = parks?.parks ?? [];
  const usable = parks ? parks.usable : published;

  console.log(`lanes         ${published} models published, ${usable} usable, up ${humanMs((health.uptimeSeconds ?? 0) * 1000)}`);

  // Parks: the single most useful fact. A spent daily row is why a model "does not
  // exist" from the caller's side, and it is invisible without this.
  if (rows.length === 0) {
    console.log(`· parks       none`);
  } else {
    console.log(`· parks       ${rows.length} (kind "quota" = daily row, will refill)`);
    for (const p of rows.slice(0, 12)) {
      // Short enough for one terminal line, and never cut mid-word: the reason is the
      // whole point of the line, so a truncated "...pr" reads as a bug.
      const flat = (p.message ?? p.kind).replace(/\s+/g, " ").trim();
      const LIMIT = 58;
      let why = flat;
      if (flat.length > LIMIT) {
        const cut = flat.slice(0, LIMIT);
        const space = cut.lastIndexOf(" ");
        why = `${(space > 20 ? cut.slice(0, space) : cut).replace(/[\s,;:.-]+$/, "")}…`;
      }
      console.log(`    ${p.model.padEnd(40)} ${humanMs(p.remainingMs).padStart(6)} left (until ${clockOf(p.until)})  ${why}`);
    }
    if (rows.length > 12) console.log(`    ... and ${rows.length - 12} more`);
  }

  // Traffic: split by egress, because "which path is failing" is the next question and
  // an aggregate error rate cannot answer it.
  const list = events?.events ?? [];
  if (list.length === 0) {
    console.log(`· traffic     no events recorded yet`);
    const verdict = usable === 0 ? "DOWN" : "HEALTHY";
    console.log(`\nverdict       ${verdict}${usable === 0 ? " - every published model is parked" : ""}`);
    return usable === 0 ? 1 : 0;
  }

  const parkedSet = new Set(rows.map((p) => p.model));
  // A refusal on a PARKED model is not a failure of the lane - it is the park doing its
  // job. Counting it would leave this report permanently DEGRADED for as long as any
  // daily row is spent, which is the normal state of a free tier most days, and an
  // alarm that never clears is an alarm nobody reads.
  const isExpected = (e: EventRow): boolean => Boolean(e.model && parkedSet.has(e.model));

  const bySource = new Map<string, { ok: number; fail: number; ms: number[] }>();
  for (const e of list) {
    if (e.status !== "ok" && isExpected(e)) continue; // the park, not the egress
    const key = laneSource(e);
    const bucket = bySource.get(key) ?? { ok: 0, fail: 0, ms: [] };
    if (e.status === "ok") {
      bucket.ok++;
      if (typeof e.durationMs === "number") bucket.ms.push(e.durationMs);
    } else {
      bucket.fail++;
    }
    bySource.set(key, bucket);
  }
  const okTotal = list.filter((e) => e.status === "ok").length;
  const realFailures = list.filter((e) => e.status !== "ok" && !isExpected(e));
  const expected = list.length - okTotal - realFailures.length;
  const failTotal = realFailures.length;
  const rate = list.length > 0 ? (failTotal / list.length) * 100 : 0;
  const expectedNote = expected > 0 ? ` (+${expected} expected, parked model)` : "";
  console.log(`· traffic     ${list.length} recent: ${okTotal} ok, ${failTotal} failed (${rate.toFixed(0)}%)${expectedNote}`);
  for (const [name, b] of [...bySource.entries()].sort((a, c) => c[1].ok + c[1].fail - (a[1].ok + a[1].fail))) {
    b.ms.sort((x, y) => x - y);
    const timing = b.ms.length > 0 ? `p50 ${humanMs(percentile(b.ms, 0.5))} p95 ${humanMs(percentile(b.ms, 0.95))}` : "-";
    console.log(`    ${name.padEnd(12)} ${String(b.ok).padStart(3)} ok ${String(b.fail).padStart(3)} fail   ${timing}`);
  }

  // The worst failures, newest first: the operator needs the last thing that broke, not
  // the average of everything. Refusals on a parked model are excluded - they are the
  // park working, already summarised above.
  const failures = realFailures.slice(-5).reverse();
  if (failures.length > 0) {
    console.log(`· failures    last ${failures.length} (excluding parked models)`);
    for (const f of failures) {
      const when = f.timestamp ? clockOf(new Date(f.timestamp).toISOString()) : "--:--";
      console.log(`    ${when} ${(f.model ?? "?").padEnd(38)} ${humanMs(f.durationMs ?? 0).padStart(6)} via ${laneSource(f)}`);
    }
  }

  // Verdict. A parked row is normal on a free tier and must not read as DOWN or as a
  // failure: the rate above already excludes refusals that the park explains.
  let verdict: string;
  let code = 0;
  if (usable === 0) {
    verdict = "DOWN - every published model is parked";
    code = 1;
  } else if (rate >= 50) {
    verdict = `DEGRADED - ${rate.toFixed(0)}% of recent requests failed`;
  } else if (rate >= 10) {
    verdict = `DEGRADED - ${rate.toFixed(0)}% failed`;
  } else {
    verdict = rows.length > 0
      ? `HEALTHY - serving, ${rows.length} model${rows.length === 1 ? "" : "s"} parked until the refill`
      : "HEALTHY";
  }
  console.log(`\nverdict       ${verdict}`);
  return code;
}
