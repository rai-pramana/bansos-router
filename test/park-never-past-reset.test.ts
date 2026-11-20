/**
 * A quota park must never outlive the upstream's own refill.
 *
 * Measured 2026-11-20 03:27 UTC, live on this host:
 *
 *   retry-after header : 75383s = 20.94h
 *   actual reset       : 73912s = 20.53h
 *   overshoot          :  1471s = 24.5 MINUTES past the refill
 *
 * The header is an escalation estimate that grows with repeated hits; UTC midnight is
 * the semaphore the daily counter actually resets on. Honouring the header verbatim kept
 * every zen model parked for ~25 minutes of real capacity, per row, per day - and after a
 * restart the same estimate was re-applied from the on-disk marker, so a boot could not
 * recover either.
 *
 * A SHORTER header must still win: that one is genuinely telling us to wait.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { RuntimeCatalog } from "../src/daemon/catalog.js";
import { nextUtcMidnight } from "../src/daemon/zen-gate.js";

const HOUR = 60 * 60_000;

function catalog() {
  const up = { id: "zen", source: "zen", chatUrl: "https://opencode.ai/x", apiKey: "", enabled: true };
  const cat = new RuntimeCatalog([up as never], { info() {}, warn() {}, error() {}, debug() {} } as never);
  cat.seed([
    { id: "deepseek-v4.1-flash-free", source: "zen", upstream: "zen", model: "m" },
    { id: "beam-free", source: "zen", upstream: "zen", model: "m" },
  ] as never);
  return cat;
}

test("a park longer than the reset is clamped to the reset", () => {
  const cat = catalog();
  // Deliberately ask for more than a day: the header has been seen to overshoot.
  cat.markQuotaExhausted("deepseek-v4.1-flash-free", 30 * HOUR);

  const remaining = cat.cooldownRemaining("deepseek-v4.1-flash-free");
  const toReset = nextUtcMidnight();
  assert.ok(
    remaining <= toReset + 60_000,
    `park must not exceed the refill: remaining=${remaining}ms, reset in ${toReset}ms`,
  );
  assert.ok(remaining > 0, "but it must still be parked");
});

test("a park SHORTER than the reset is honoured as given", () => {
  const cat = catalog();
  cat.markQuotaExhausted("beam-free", 5 * 60_000);
  const remaining = cat.cooldownRemaining("beam-free");
  assert.ok(remaining <= 5 * 60_000 + 1_000, `a short window must not be inflated, got ${remaining}ms`);
  assert.ok(remaining > 4 * 60_000, `and must keep its length, got ${remaining}ms`);
});

test("the boot restore is clamped too, so a restart cannot park past a refill", () => {
  const cat = catalog();
  cat.restoreZenPark(30 * HOUR);
  const remaining = cat.cooldownRemaining("deepseek-v4.1-flash-free");
  assert.ok(
    remaining <= nextUtcMidnight() + 60_000,
    `restore must not exceed the refill: ${remaining}ms`,
  );
  assert.ok(remaining > 0);
});

test("the PER-ROW boot restore is clamped as well", () => {
  // This is the path the daemon actually uses (per model row), so it needs its own guard.
  const cat = catalog();
  cat.restoreZenParkPerModel(() => ({ windowMs: 30 * HOUR, reason: "FreeUsageLimitError" }));
  const remaining = cat.cooldownRemaining("beam-free");
  assert.ok(
    remaining <= nextUtcMidnight() + 60_000,
    `per-row restore must not exceed the refill: ${remaining}ms`,
  );
  assert.ok(remaining > 0);
});