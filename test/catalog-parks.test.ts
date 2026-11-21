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
