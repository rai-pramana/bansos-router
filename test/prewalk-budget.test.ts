
/**
 * The pre-walk identities share ONE clock.
 *
 * WARP and the proxy pool each carried their own 8s budget and run back to back, so a
 * doomed request paid both before the walk started. Measured 2026-11-20 right after the
 * pool went in: kilo failures of 14519, 15000, 15119, 16906ms on a row whose refusals
 * used to cost ~0.4s.
 *
 * This pins the arithmetic at the unit level: given a clock that starts now, the two
 * stages together may not consume more than one budget.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";

const src = fs.readFileSync(path.join(import.meta.dirname, "..", "src", "relay", "egress.ts"), "utf8");

test("WARP and the proxy pool draw from a single pre-walk deadline", () => {
  assert.match(src, /const identityDeadline = Math\.min\(failDeadline, Date\.now\(\) \+ IDENTITY_PHASE_MS\);/,
    "the pre-walk clock must exist, capped so the walk keeps a share");
  // both call sites must be handed the shared remainder, not the constant
  const warpCall = src.match(/warpAttempt\(targetUrl, init, u, model, ([^)]*)\)/g) || [];
  const proxyCall = src.match(/proxyAttempt\(targetUrl, init, u, model, ([^)]*)\)/g) || [];
  assert.ok(warpCall.some((c) => c.includes("identityBudget()")),
    `a pre-walk WARP attempt must use the shared budget, saw ${JSON.stringify(warpCall)}`);
  assert.ok(proxyCall.some((c) => c.includes("identityBudget()")),
    `the proxy attempt must use the shared budget, saw ${JSON.stringify(proxyCall)}`);
});

test("a spent pre-walk clock asks nobody", () => {
  assert.match(src, /if \(IP_BUCKET_TARGETS\.has\(u\.origin\) && identityBudget\(\) > 0\)/,
    "the proxy must be skipped once the shared clock is spent");
  assert.match(src, /if \(!\(budgetMs > 0\)\) return null;/,
    "proxyAttempt must refuse an expired budget instead of striking the exit");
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
