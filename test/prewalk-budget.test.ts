/**
 * The pre-walk identity phase holds WARP alone, on ONE clock.
 *
 * History: WARP and the proxy pool each carried their own 8s budget and ran back to
 * back, so a doomed request paid both before the walk started. Measured 2026-11-20 right
 * after the pool went in: kilo failures of 14519, 15000, 15119, 16906ms on a row whose
 * refusals used to cost ~0.4s. The fix was to share one clock - and then measurement
 * showed the pool should not be in this phase at all: a residential exit costs p50 4.08s
 * while a relay answers in ~1.9s, so funding it here stole the budget from the faster
 * path (13/16 with the pool pre-walk vs 16/16 without it).
 *
 * Current shape (2026-11-21): ONE ladder for every provider - WARP -> FREE pool ->
 * walk -> house IP -> PAID pool. The free tier may draw on the identity clock because it
 * costs nothing and answers in ~5.6s; the PAID tier may not, because it is the slow,
 * metered identity that caused the 13/16 regression when it lived here.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";

const src = fs.readFileSync(path.join(import.meta.dirname, "..", "src", "relay", "egress.ts"), "utf8");

test("the pre-walk clock is capped so the walk keeps a share", () => {
  assert.match(src, /const identityDeadline = Math\.min\(failDeadline, Date\.now\(\) \+ IDENTITY_PHASE_MS\);/,
    "the pre-walk clock must exist, capped so the walk keeps a share");
  assert.match(src, /const IDENTITY_PHASE_MS = Math\.floor\(FAILED_WALK_DEADLINE_MS \/ 2\);/,
    "the phase is half the budget because it now holds WARP alone (~2.4s)");
  // WARP is handed the shared remainder, not the constant.
  const warpCall = src.match(/warpAttempt\(targetUrl, init, u, model, ([^)]*)\)/g) || [];
  assert.ok(warpCall.some((c) => c.includes("identityBudget()")),
    `a pre-walk WARP attempt must use the shared budget, saw ${JSON.stringify(warpCall)}`);
});

test("the PAID pool is not a pre-walk identity; the FREE tier is", () => {
  const phase = src.slice(src.indexOf("const identityDeadline"), src.indexOf("// The FIRST candidate goes alone"));
  assert.ok(/warpAttempt/.test(phase), "WARP is the first rung of the ladder");
  assert.match(phase, /proxyAttempt\(targetUrl, init, u, model, identityBudget\(\), "free"\)/,
    "the FREE tier is the second rung: it costs nothing, so it may use the identity clock");
  assert.ok(!/proxyAttempt\([^)]*identityBudget\(\), "paid"\)/.test(phase),
    "the PAID tier must never run in front of the walk - measured 13/16 with it there vs 16/16 without");
});

test("the tail pool refuses an expired budget instead of striking the exit", () => {
  assert.match(src, /if \(!\(budgetMs > 0\)\) return null;/,
    "proxyAttempt must refuse an expired budget instead of fetching and striking the exit");
  // ONE clock for the whole tail: the pool and the house IP are two stages in
  // sequence, and two budgets in sequence are one budget of their sum.
  assert.match(src, /const tailDeadline = Date\.now\(\) \+ TAIL_BUDGET_MS;/,
    "the tail must have its own single deadline");
  assert.match(src, /const tailLeft = \(\): number => Math\.max\(0, tailDeadline - Date\.now\(\)\);/,
    "the tail remainder must be derived from that one deadline");
  assert.match(src, /proxyAttempt\(targetUrl, init, u, model, tailLeft\(\), "paid"\)/,
    "the PAID pool draws the tail remainder and is the last rung");
  assert.ok(!/proxyAttempt\(targetUrl, init, u, model, PROXY_TAIL_BUDGET_MS\)/.test(src),
    "a second tail budget would let a doomed request pay 20s + 12s after the walk");
  // The house now comes FIRST in the tail, so the reserve protects the rung after it:
  // the paid pool only receives what the house fetch left behind.
  assert.match(src, /Math\.min\(FALLBACK_BUDGET_MS, Math\.max\(HOUSE_RESERVE_MS, tailLeft\(\)\)\)/,
    "the house fetch must take the tail remainder, floored at its reserve");
  assert.ok(!/poolLeft\(\)/.test(src),
    "the old pool-first reserve is gone: the house is asked before the paid pool");
});

test("the tail is reachable on a per-IP gateway, not only on a long quota", () => {
  // quotaHit requires a penalty longer than 5 min, but a per-IP gateway parks its row
  // for ~5 SECONDS - so gating the tail on quotaHit alone meant the house IP and the
  // pool were never asked on kilo (measured: 56 requests, zero proxy lines).
  assert.match(src, /const tailWorthAsking = quotaHit \|\| IP_BUCKET_TARGETS\.has\(u\.origin\);/,
    "a per-IP gateway must reach the tail on any failure");
});

/**
 * The FIRST candidate is part of the walk, so it must run on the WALK's clock.
 *
 * It used to race a fresh FAILED_WALK_DEADLINE_MS timer regardless of what the
 * identity phase had already spent - which re-opened a budget that was gone. The
 * caller sees the sum: measured 2026-11-20 17:47 on kilo, 19318ms = 8s identity
 * phase + 8s first candidate + 3.3s house fallback, on a row that refuses in ~0.4s.
 */
test("the first candidate races the walk clock, not a fresh budget", () => {
  const race = src.match(/firstTimer = setTimeout\([\s\S]{0,260}?\);/);
  assert.ok(race, "the first-candidate race timer must exist");
  assert.match(race![0], /remainingWalkBudget\(\)/,
    `the race must use the walk remainder, saw ${JSON.stringify(race![0])}`);
  assert.ok(!/FAILED_WALK_DEADLINE_MS/.test(race![0]),
    "the race must not re-open a full budget after the identity phase spent it");
});

/**
 * A pre-walk that consumes the whole budget leaves the walk nothing to do, and the
 * walk must then say so instead of fetching anyway.
 */
test("an exhausted walk clock stops the walk before it starts", () => {
  assert.match(src, /const remainingWalkBudget = \(\): number => Math\.max\(0, failDeadline - Date\.now\(\)\);/,
    "the walk remainder must be the shared failure deadline's remainder");
  // The sequential walk guards on outOfTime() at the top of every candidate.
  assert.match(src, /for \(let i = 0; i < rest\.length; i\+\+\) \{\n\s*if \(outOfTime\(\)\) break;/,
    "the walk must break when its clock is spent");
});
