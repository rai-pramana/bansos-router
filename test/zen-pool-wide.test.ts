/**
 * zen PRODUCTION meters its daily free bucket on the literal "unknown", not on the
 * egress address: its edge does not forward x-real-ip, so every anonymous OpenCode
 * user on the internet shares one row. No relay, WARP IP, or house IP can escape a
 * spent production pool.
 *
 * Measured 2026-11-19 23:52 WITA, model deepseek-v4.1-flash-free:
 *   - 223/223 relays answered 429 (222 quota bodies, 1 x 503) - ZERO 200s;
 *   - house IP 429 in 0.43s, WARP 429 in 0.63s, SAME Retry-After;
 *   - every Retry-After pointed at 2026-11-20 00:00:00 UTC (daily refill);
 *   - 56 relay x model combinations across three families: zero 200s.
 *
 * The walk was still paying its full 8s budget to re-learn that: 55 of 70 requests
 * took 8.4s while a single candidate had already answered in ~0.5s (473s of dead
 * time). `poolWideVerdictForTest` is the gate that ends the walk on the FIRST
 * refusal instead.
 *
 * The guard must stay NARROW: a wrong "closed" hides real capacity, which is the
 * failure this lane was already fixed for once. Every negative case below is a
 * situation where ending the walk would turn a real 200 into a 429.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { poolWideVerdictForTest } from "../src/relay/egress.js";

const PROD = "https://opencode.ai";
const STAGE = "https://dev.opencode.ai";
const DAILY = String(8 * 3600); // ~8h: points at 00:00 UTC
const BURST = "20"; // seconds: a throttle that clears on its own
// POOL_WIDE_EVIDENCE_MIN in src/relay/egress.ts. Kept in sync deliberately: if the
// floor moves, these tests must move with it instead of silently testing nothing.
const MIN = 8;

test("a daily window plus enough refusals on production is a pool-wide verdict", () => {
  assert.equal(poolWideVerdictForTest(`${PROD}/inference/openai/v1/chat/completions`, 429, DAILY, MIN), true);
});

test("zen STAGE is excluded: its database is separate, so its rows are per-address", () => {
  assert.equal(
    poolWideVerdictForTest(`${STAGE}/inference/openai/v1/chat/completions`, 429, DAILY, 99),
    false,
    "the stage bucket is genuinely per address — a walk there can still find room",
  );
});

test("a burst throttle is walked, not shortcut", () => {
  assert.equal(
    poolWideVerdictForTest(`${PROD}/inference/openai/v1/chat/completions`, 429, BURST, 99),
    false,
    "a 20s Retry-After clears by itself; ending the walk would hide capacity",
  );
});

test("a handful of refusals is never enough", () => {
  for (const n of [0, 1, 2, 3, MIN - 1]) {
    assert.equal(
      poolWideVerdictForTest(`${PROD}/inference/openai/v1/chat/completions`, 429, DAILY, n),
      false,
      `${n} refusal(s) must not close the pool`,
    );
  }
});

test("a 6h boundary is the line, and it is inclusive", () => {
  const sixHours = String(6 * 3600);
  const justUnder = String(6 * 3600 - 1);
  assert.equal(poolWideVerdictForTest(PROD, 429, sixHours, MIN), true);
  assert.equal(poolWideVerdictForTest(PROD, 429, justUnder, MIN), false);
});

test("a missing or junk Retry-After is walked", () => {
  for (const h of [null, "", "garbage", "0", "-5"]) {
    assert.equal(poolWideVerdictForTest(PROD, 429, h, 999), false, `header ${JSON.stringify(h)}`);
  }
});

test("an HTTP-date Retry-After is understood, not mis-read as 'not daily'", () => {
  // The spec allows either form. A date-only parser would treat this as junk and
  // silently lose the shortcut on an upstream that answers with a date.
  const eightHoursOut = new Date(Date.now() + 8 * 3600_000).toUTCString();
  assert.equal(poolWideVerdictForTest(PROD, 429, eightHoursOut, MIN), true);

  const twoMinutesOut = new Date(Date.now() + 120_000).toUTCString();
  assert.equal(
    poolWideVerdictForTest(PROD, 429, twoMinutesOut, MIN),
    false,
    "a near-dated window is a burst throttle and must still be walked",
  );
});

test("a non-429 status never closes the pool", () => {
  for (const st of [500, 503, 502, 400, 200]) {
    assert.equal(poolWideVerdictForTest(PROD, st, DAILY, 99), false, `status ${st}`);
  }
});

test("an unrelated origin is unaffected", () => {
  assert.equal(poolWideVerdictForTest("https://api.kilo.ai/chat", 429, DAILY, 99), false);
});