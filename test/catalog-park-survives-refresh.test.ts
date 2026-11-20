
import { test } from "node:test";
import assert from "node:assert/strict";
import { RuntimeCatalog } from "../src/daemon/catalog.js";

const HOUR = 60 * 60_000;
const up = { id: "zen", source: "zen", chatUrl: "https://opencode.ai/x", apiKey: "", enabled: true };
const log = { info() {}, warn() {}, error() {}, debug() {} };

function seeded() {
  const cat = new RuntimeCatalog([up] as never, log as never);
  cat.seed([
    { id: "beam-free", source: "zen", upstream: "zen", model: "m" },
    { id: "deepseek-v4.1-flash-free", source: "zen", upstream: "zen", model: "m" },
  ] as never);
  return cat;
}

test("a catalog refresh must NOT clear the park of a model it still lists", () => {
  const cat = seeded();
  cat.markQuotaExhausted("beam-free", 8 * HOUR);
  const before = cat.cooldownRemaining("beam-free");
  // The park is CLAMPED to the next UTC midnight (a Retry-After header drifts past the
  // real refill, measured 2026-11-20: 20.94h claimed for a reset 20.53h away). So a test
  // that asserted "> 7h" from a requested 8h was really asserting the wall clock: it
  // failed for the last ~7 hours of every UTC day, when the clamp is shorter than the
  // request. Assert what the contract actually promises - a park that exists and is
  // bounded by the refill - not a fixed number of hours.
  assert.ok(before > 0, `precondition: parked, got ${before}ms`);
  assert.ok(before <= 8 * HOUR, `the park must not exceed what was asked, got ${before}ms`);

  // the same model is still published after the refresh
  (cat as never as { replaceBySource(s: string, m: unknown[]): void }).replaceBySource("zen", [
    { id: "beam-free", source: "zen", upstream: "zen", model: "m" },
    { id: "deepseek-v4.1-flash-free", source: "zen", upstream: "zen", model: "m" },
  ]);

  const after = cat.cooldownRemaining("beam-free");
  assert.ok(after > 0, `a surviving model keeps its park, got ${after}ms`);
  // It must not have been EXTENDED by the refresh either.
  assert.ok(after <= before + 1_000, `the refresh must not lengthen the park: ${before} -> ${after}`);
  assert.equal(cat.isCoolingDown("beam-free"), true, "and stays in the cooldown branch");
});

test("a catalog refresh DOES clear the park of a model the upstream dropped", () => {
  const cat = seeded();
  cat.markQuotaExhausted("beam-free", 8 * HOUR);

  // beam-free is gone from the new list
  (cat as never as { replaceBySource(s: string, m: unknown[]): void }).replaceBySource("zen", [
    { id: "deepseek-v4.1-flash-free", source: "zen", upstream: "zen", model: "m" },
  ]);

  assert.equal(cat.cooldownRemaining("beam-free"), 0, "a dropped model loses its park");
  assert.equal(cat.isQuotaParked("beam-free"), false, "and the quota flag with it");
});
