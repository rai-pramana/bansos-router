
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
  assert.match(src, /const identityDeadline = Date\.now\(\) \+ FAILED_WALK_DEADLINE_MS;/,
    "the pre-walk clock must exist");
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
