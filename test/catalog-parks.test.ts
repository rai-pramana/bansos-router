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

// A park is a prediction, and a wrong prediction must not hide a healthy model.
//
// Before this, every request to a parked model was answered with a synthetic 429 and the
// upstream was never asked again, so a model that had recovered stayed invisible until its
// deadline -- up to a day, now that a yearly budget parks to the next UTC refill.
test("a parked model is not probed immediately, then one probe becomes due", () => {
  const catalog = build(["m"]);
  const t0 = Date.now();
  catalog.markRateLimited("m", 6 * 60 * 60_000);

  assert.equal(catalog.probeDue("m", t0 + 1_000), false,
    "the upstream just said no; probing a second later is just the request it refused");
  assert.equal(catalog.probeDue("m", t0 + 30 * 60_000 - 1_000), false, "still inside the interval");
  assert.equal(catalog.probeDue("m", t0 + 30 * 60_000 + 1_000), true, "one probe is due");

  // Spending the probe restarts the clock: without this every request after the first
  // interval would hammer the dead model.
  catalog.noteProbe("m", t0 + 30 * 60_000 + 1_000);
  assert.equal(catalog.probeDue("m", t0 + 30 * 60_000 + 2_000), false, "the probe was spent");
  assert.equal(catalog.probeDue("m", t0 + 60 * 60_000 + 2_000), true, "the next one is due later");
});

test("a model that is not parked is never a probe, it is ordinary traffic", () => {
  const catalog = build(["m"]);
  assert.equal(catalog.probeDue("m"), false);
  assert.equal(catalog.probeDue("unknown-model"), false);
});

test("clearing a park also clears its probe clock", () => {
  const catalog = build(["m"]);
  catalog.markQuotaExhausted("m", 3_512_942_000);
  assert.equal(catalog.probeDue("m", Date.now() + 31 * 60_000), true);

  catalog.clearPark("m");
  assert.equal(catalog.isCoolingDown("m"), false);
  assert.equal(catalog.probeDue("m", Date.now() + 31 * 60_000), false,
    "a cleared park must not leave a stale probe due");
});

// The half-open probe must CLEAR the park before the attempt, not after a success:
// the attempt is the evidence. A 200 then leaves the model serving normally, and a fresh
// 429 re-parks it with the upstream's own new window. Clearing only on success would leave
// a recovered model answering one request per interval until its old deadline.
test("a probe clears the park, so a recovered model serves normally afterwards", () => {
  const catalog = build(["m"]);
  const t0 = Date.now();
  catalog.markRateLimited("m", 6 * 60 * 60_000);
  assert.equal(catalog.isCoolingDown("m", t0 + 31 * 60_000), true);

  // what the daemon does when the probe is due
  assert.equal(catalog.probeDue("m", t0 + 31 * 60_000), true);
  catalog.clearPark("m");
  catalog.noteProbe("m", t0 + 31 * 60_000);

  // 200: the model is plain traffic again, not a probe target
  assert.equal(catalog.isCoolingDown("m", t0 + 31 * 60_000), false, "a cleared park serves");
  assert.equal(catalog.probeDue("m", t0 + 31 * 60_000), false, "and is no longer parked at all");
  assert.equal(catalog.isQuotaParked("m"), false, "a 200 disproves a quota park too");

  // 429 again: the normal path re-parks with the upstream's own window
  catalog.markRateLimited("m", 8_000);
  assert.equal(catalog.isCoolingDown("m", Date.now() + 1_000), true, "a failed probe re-parks");
  assert.equal(catalog.probeDue("m", Date.now() + 1_000), false, "with a fresh probe clock");
});
