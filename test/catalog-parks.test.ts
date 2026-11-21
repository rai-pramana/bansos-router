/**
 * "What is parked right now" must be answerable from outside the process.
 *
 * Measured 2026-11-21: the lane looked broken to a caller while EXACTLY ONE daily row
 * (`de*`) was spent - every other zen prefix answered 200. The parks lived in the
 * catalog and were readable only one id at a time, or reconstructable from journald
 * lines after the fact. `parkedModels()` is what `/bansos/parks` and
 * `bansos doctor --lanes` read.
 */
import test from "node:test";
import assert from "node:assert/strict";
import { RuntimeCatalog } from "../src/daemon/catalog";
import { createLogger } from "../src/logger";
import { modelDef, type Upstream } from "../src/upstreams/types";

function model(id: string) {
  return modelDef({
    id,
    name: id,
    source: "zen",
    reasoning: false,
    contextWindow: 4096,
    maxTokens: 1024,
    input: ["text"],
    compat: { supportsDeveloperRole: false, supportsReasoningEffort: false },
  });
}

function build(ids: string[]) {
  const upstream: Upstream = {
    id: "zen",
    kind: "remote-keyless",
    relayAllowed: false,
    chatUrl: "https://example.invalid/chat/completions",
    async fetchCatalog() {
      return null;
    },
    requestHeaders: () => ({}),
  };
  const catalog = new RuntimeCatalog([upstream], createLogger({ level: "error" }));
  catalog.seed(ids.map(model));
  return catalog;
}

test("an exhausted daily row is reported with its reason and deadline", () => {
  const catalog = build(["deepseek-v4.1-flash-free", "big-pickle"]);
  catalog.markQuotaExhausted("deepseek-v4.1-flash-free", 60_000, {
    status: 429,
    message: "free pool exhausted; refills 00:00 UTC",
  });

  const parks = catalog.parkedModels();
  assert.equal(parks.length, 1, "only the spent row is parked");
  assert.equal(parks[0]!.model, "deepseek-v4.1-flash-free");
  assert.equal(parks[0]!.kind, "quota", "a daily row is a quota park, not a burst cooldown");
  assert.equal(parks[0]!.status, 429);
  assert.match(parks[0]!.message ?? "", /refills 00:00 UTC/, "the upstream's own words survive");
  assert.ok(parks[0]!.remainingMs > 0 && parks[0]!.remainingMs <= 60_000);
  assert.ok(!Number.isNaN(Date.parse(parks[0]!.until)), "until is a parseable instant");
});

test("a burst cooldown and a daily row are distinguishable", () => {
  const catalog = build(["a-free", "b-free"]);
  catalog.markRefused("a-free", { status: 403, message: "region blocked" });
  catalog.markQuotaExhausted("b-free", 60_000, { status: 429, message: "refills 00:00 UTC" });

  const kinds = Object.fromEntries(catalog.parkedModels().map((p) => [p.model, p.kind]));
  assert.equal(kinds["a-free"], "cooldown", "a refusal is a short re-probe window");
  assert.equal(kinds["b-free"], "quota");
});

test("an expired park is not reported", () => {
  const catalog = build(["m-free"]);
  catalog.markQuotaExhausted("m-free", 5_000, { status: 429, message: "spent" });

  assert.equal(catalog.parkedModels().length, 1, "parked while the window is open");
  // 6s later the window has closed: reporting it would send the operator chasing a
  // bucket that already refilled.
  assert.deepEqual(catalog.parkedModels(Date.now() + 6_000), []);
});

test("clearing a park removes it from the report", () => {
  const catalog = build(["m-free"]);
  catalog.markQuotaExhausted("m-free", 60_000, { status: 429, message: "spent" });
  assert.equal(catalog.parkedModels().length, 1);
  catalog.clearPark("m-free");
  assert.deepEqual(catalog.parkedModels(), [], "a cleared park is not a park");
});

test("the list is ordered by the soonest to recover", () => {
  const catalog = build(["late-free", "soon-free"]);
  catalog.markQuotaExhausted("late-free", 600_000, { status: 429, message: "long" });
  catalog.markQuotaExhausted("soon-free", 60_000, { status: 429, message: "short" });

  const order = catalog.parkedModels().map((p) => p.model);
  assert.deepEqual(order, ["soon-free", "late-free"], "the next model to come back is first");
});

// A Retry-After longer than a day is a spent QUOTA, not a burst (measured 2026-11-21).
//
// OVH's free endpoint answers with x-ratelimit-limit-year: 1 and retry-after 3 512 942
// seconds (40.7 days). Capped at 15 minutes, the daemon re-probed a model that could not
// answer for the rest of the year every quarter hour, and `bansos doctor --lanes`
// reported "12m left" instead of the truth.
test("a yearly Retry-After takes the quota path, not a 15-minute burst window", () => {
  const catalog = build(["ovh/dead-model"]);
  catalog.markRateLimited("ovh/dead-model", 3_512_942_000, {
    status: 429,
    message: "API rate limit exceeded",
  });

  const parks = catalog.parkedModels();
  assert.equal(parks.length, 1);
  assert.equal(parks[0]!.kind, "quota", "a yearly budget is a quota window");
  assert.ok(parks[0]!.remainingMs > 60 * 60_000,
    `must not be capped at the old 15min ceiling; got ${Math.round(parks[0]!.remainingMs / 60_000)}m`);
  // ...and it is still clamped to the next UTC refill, so a drifted header can never
  // hide the model past the moment it actually comes back.
  assert.ok(parks[0]!.remainingMs <= 24 * 60 * 60_000, "never parked beyond a day");
});

test("an ordinary burst Retry-After is still honoured to the second", () => {
  const catalog = build(["kilo/m"]);
  catalog.markRateLimited("kilo/m", 8_000, { status: 429, message: "slow down" });

  const [park] = catalog.parkedModels();
  assert.ok(park, "a burst 429 parks the model");
  assert.equal(park!.kind, "cooldown", "a burst is a cooldown, not a quota");
  assert.ok(park!.remainingMs <= 8_000 && park!.remainingMs > 7_000,
    `should be ~8s, got ${park!.remainingMs}ms`);
});

test("a daily Retry-After inside the day is honoured exactly, not clamped to 15 minutes", () => {
  const catalog = build(["hourly/m"]);
  catalog.markRateLimited("hourly/m", 6 * 60 * 60_000, { status: 429, message: "hourly limit" });
  const [park] = catalog.parkedModels();
  assert.equal(park!.kind, "cooldown");
  assert.ok(park!.remainingMs > 5 * 60 * 60_000,
    `an hourly limit must not be shortened to 15min; got ${Math.round(park!.remainingMs / 60_000)}m`);
});
