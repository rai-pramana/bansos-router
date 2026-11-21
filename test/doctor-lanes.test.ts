/**
 * `bansos doctor --lanes` must not cry wolf.
 *
 * The normal state of a free tier is that some daily row is spent. If a refusal on a
 * PARKED model counted as a lane failure, the verdict would read DEGRADED for most of
 * every day and the operator would learn to ignore it - which is worse than having no
 * report at all. These tests lock that separation, plus the exit codes a monitor reads.
 */
import test from "node:test";
import assert from "node:assert/strict";
import { laneReport } from "../src/cli/doctor";

type Canned = { status?: number; body: unknown };

function stubFetch(routes: Record<string, Canned>) {
  const real = globalThis.fetch;
  globalThis.fetch = (async (input: string | URL | Request) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const key = Object.keys(routes).find((k) => url.includes(k));
    if (!key) throw new Error(`unexpected fetch: ${url}`);
    const route = routes[key]!;
    return {
      ok: (route.status ?? 200) < 400,
      status: route.status ?? 200,
      json: async () => route.body,
    } as unknown as Response;
  }) as typeof fetch;
  return () => {
    globalThis.fetch = real;
  };
}

function capture(): { lines: string[]; restore: () => void } {
  const lines: string[] = [];
  const realLog = console.log;
  const realErr = console.error;
  console.log = (...a: unknown[]) => void lines.push(a.join(" "));
  console.error = (...a: unknown[]) => void lines.push(a.join(" "));
  return {
    lines,
    restore: () => {
      console.log = realLog;
      console.error = realErr;
    },
  };
}

const PARKS = (models: string[]) => ({
  status: "ok",
  count: models.length,
  models: 40,
  usable: 40 - models.length,
  parks: models.map((model) => ({
    model,
    remainingMs: 16 * 3_600_000,
    until: new Date(Date.now() + 16 * 3_600_000).toISOString(),
    kind: "quota",
    status: 429,
    message: "free pool exhausted; refills 00:00 UTC",
  })),
});

const EVENTS = (...rows: Array<{ model: string; status: string; relay?: string; durationMs?: number }>) => ({
  events: rows.map((r, i) => ({ ...r, timestamp: Date.now() - i * 1000 })),
});

test("a refusal on a parked model is not a lane failure", async () => {
  const restore = stubFetch({
    "/healthz": { body: { modelCount: 40, uptimeSeconds: 120, relay: { enabled: true, url: "x" } } },
    "/bansos/parks": { body: PARKS(["deepseek-v4.1-flash-free"]) },
    "/bansos/events": {
      body: EVENTS(
        { model: "big-pickle", status: "ok", relay: "warp", durationMs: 1800 },
        { model: "beam-free", status: "ok", relay: "warp", durationMs: 900 },
        { model: "deepseek-v4.1-flash-free", status: "error" },
        { model: "deepseek-v4.1-flash-free", status: "error" },
      ),
    },
  });
  const out = capture();
  try {
    const code = await laneReport("http://stub.invalid");
    const text = out.lines.join("\n");
    assert.equal(code, 0, "a spent row with other models serving is not a failure");
    assert.match(text, /2 ok, 0 failed \(0%\)/, "parked-model refusals are excluded from the rate");
    assert.match(text, /\+2 expected, parked model/, "and are still reported, so they are not hidden");
    assert.match(text, /HEALTHY - serving, 1 model parked/, "verdict stays HEALTHY");
    assert.doesNotMatch(text, /DEGRADED/, "a normal free-tier park must not read as degraded");
  } finally {
    out.restore();
    restore();
  }
});

test("a real failure on an open model is reported and degrades the verdict", async () => {
  const restore = stubFetch({
    "/healthz": { body: { modelCount: 40, uptimeSeconds: 120 } },
    "/bansos/parks": { body: PARKS([]) },
    "/bansos/events": {
      body: EVENTS(
        { model: "bansos/ernie", status: "error", relay: "", durationMs: 8800 },
        { model: "big-pickle", status: "ok", relay: "warp", durationMs: 1800 },
      ),
    },
  });
  const out = capture();
  try {
    const code = await laneReport("http://stub.invalid");
    const text = out.lines.join("\n");
    assert.equal(code, 0, "degraded but serving is exit 0 on purpose");
    assert.match(text, /2 recent: 1 ok, 1 failed \(50%\)/, "an open-model failure counts");
    assert.match(text, /DEGRADED - 50% of recent requests failed/);
    assert.match(text, /via house/, "the egress that carried the failure is named");
  } finally {
    out.restore();
    restore();
  }
});

test("every model parked is DOWN with a non-zero exit", async () => {
  const restore = stubFetch({
    "/healthz": { body: { modelCount: 2, uptimeSeconds: 120 } },
    "/bansos/parks": {
      body: {
        status: "ok",
        count: 2,
        models: 2,
        usable: 0,
        parks: ["a-free", "b-free"].map((model) => ({
          model,
          remainingMs: 16 * 3_600_000,
          until: new Date(Date.now() + 16 * 3_600_000).toISOString(),
          kind: "quota",
          status: 429,
          message: "free pool exhausted; refills 00:00 UTC",
        })),
      },
    },
    "/bansos/events": { body: EVENTS() },
  });
  const out = capture();
  try {
    const code = await laneReport("http://stub.invalid");
    assert.equal(code, 1, "nothing usable must fail the check");
    assert.match(out.lines.join("\n"), /DOWN - every published model is parked/);
  } finally {
    out.restore();
    restore();
  }
});

test("an unreachable daemon is reported, not guessed", async () => {
  const real = globalThis.fetch;
  globalThis.fetch = (async () => {
    throw new Error("ECONNREFUSED");
  }) as typeof fetch;
  const out = capture();
  try {
    const code = await laneReport("http://stub.invalid");
    assert.equal(code, 2, "a dead daemon is distinguishable from a dead lane");
    assert.match(out.lines.join("\n"), /daemon not reachable/);
  } finally {
    out.restore();
    globalThis.fetch = real;
  }
});
