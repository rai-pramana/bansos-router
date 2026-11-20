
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
  assert.ok(before > 7 * HOUR, `precondition: parked, got ${before}ms`);

  // the same model is still published after the refresh
  (cat as never as { replaceBySource(s: string, m: unknown[]): void }).replaceBySource("zen", [
    { id: "beam-free", source: "zen", upstream: "zen", model: "m" },
    { id: "deepseek-v4.1-flash-free", source: "zen", upstream: "zen", model: "m" },
  ]);

  const after = cat.cooldownRemaining("beam-free");
  assert.ok(after > 7 * HOUR, `a surviving model keeps its park, got ${after}ms`);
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
