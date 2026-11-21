/**
 * zen's Retry-After names the daily refill moment, not how long the current refusal
 * lasts: measured on production 2026-11-21, one row answered 429 with retry-after
 * 42787 (11.9h) and served 200 again six minutes later.
 *
 * So a quota 429 must park the row for a GROWING window (10m -> 20m -> 40m -> 80m,
 * capped by the upstream's own window) instead of the whole day. These cases pin the
 * ladder, the ceiling and the day boundary.
 */
import { test, beforeEach } from "node:test";
import assert from "node:assert/strict";
import { zenQuotaParkWindowMs, resetZenQuotaEscalationForTest } from "../src/daemon/server.js";

const MIN = 60_000;
const HOUR = 60 * MIN;
// 2026-11-21 12:00 UTC: the refill is 12h away, like the live measurement.
const NOON = Date.UTC(2026, 10, 21, 12, 0, 0);

beforeEach(() => resetZenQuotaEscalationForTest());

test("the first quota 429 parks for ten minutes, not until midnight", () => {
  const ms = zenQuotaParkWindowMs("deepseek-v4.1-flash-free", 12 * HOUR, NOON);
  assert.equal(ms, 10 * MIN);
});

test("each further refusal in the same UTC day doubles the window", () => {
  const model = "deepseek-v4.1-flash-free";
  assert.equal(zenQuotaParkWindowMs(model, 12 * HOUR, NOON), 10 * MIN);
  assert.equal(zenQuotaParkWindowMs(model, 12 * HOUR, NOON), 20 * MIN);
  assert.equal(zenQuotaParkWindowMs(model, 12 * HOUR, NOON), 40 * MIN);
  assert.equal(zenQuotaParkWindowMs(model, 12 * HOUR, NOON), 80 * MIN);
});

test("the ladder is bounded and never outlives the upstream's own window", () => {
  const model = "big-pickle";
  let last = 0;
  for (let i = 0; i < 12; i++) last = zenQuotaParkWindowMs(model, 12 * HOUR, NOON);
  assert.ok(last <= 4 * HOUR, `park must stay bounded, got ${last}`);
  assert.ok(last <= 12 * HOUR, "never past the header's refill moment");
});

test("a genuinely exhausted row converges on the refill boundary", () => {
  // 30 minutes before midnight the ceiling is 30 minutes, whatever the ladder says.
  const lateNight = Date.UTC(2026, 10, 21, 23, 30, 0);
  const model = "iceman-free";
  for (let i = 0; i < 6; i++) zenQuotaParkWindowMs(model, 30 * MIN, lateNight);
  const ms = zenQuotaParkWindowMs(model, 30 * MIN, lateNight);
  assert.ok(ms <= 30 * MIN, `park must not cross UTC midnight, got ${ms}`);
});

test("a shorter Retry-After still wins over the ladder step", () => {
  const ms = zenQuotaParkWindowMs("beam-free", 45_000, NOON);
  assert.equal(ms, 45_000);
});

test("a new UTC day starts the ladder over", () => {
  const model = "hy4-flash-free";
  zenQuotaParkWindowMs(model, 12 * HOUR, NOON);
  zenQuotaParkWindowMs(model, 12 * HOUR, NOON);
  const nextDay = Date.UTC(2026, 10, 22, 0, 5, 0);
  assert.equal(zenQuotaParkWindowMs(model, 23 * HOUR, nextDay), 10 * MIN);
});
