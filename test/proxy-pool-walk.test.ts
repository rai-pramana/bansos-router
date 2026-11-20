
/**
 * One exit is not a pool.
 *
 * `proxyAttempt` asked `pickProxy` for a single exit and stopped there, so a hung
 * exit consumed the whole pre-walk budget while the other five were never asked -
 * measured 2026-11-20 18:18 on kilo: an 8005ms 429 while the pool had room. The
 * docstring already promised "a refusal moves to a DIFFERENT exit"; these tests pin
 * the behaviour to the promise.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";

const egress = fs.readFileSync(path.join(import.meta.dirname, "..", "src", "relay", "egress.ts"), "utf8");
const pool = fs.readFileSync(path.join(import.meta.dirname, "..", "src", "relay", "proxy-egress.ts"), "utf8");

test("proxyAttempt walks more than one exit", () => {
  assert.match(egress, /const exits = pickProxies\(PROXY_EXITS_PER_ATTEMPT\);/,
    "the attempt must ask the pool for several exits, not one");
  assert.match(egress, /for \(let i = 0; i < exits\.length; i\+\+\) \{\n\s*const proxy = exits\[i\]!;/,
    "a refused or hung exit must move to the NEXT exit");
});

test("the exits share ONE clock, floored at what a healthy exit needs", () => {
  // N exits with the full budget each would be N x budget - the sum-of-budgets bug
  // this file keeps re-learning. A plain division is wrong too: 4s/3 = 1.33s while
  // every healthy exit needs ~2.3s (measured across all six), which would time out
  // the whole pool.
  assert.match(egress, /const deadline = Date\.now\(\) \+ budgetMs;/,
    "the attempt needs its own deadline");
  assert.match(egress, /const PROXY_MIN_EXIT_MS = 3_000;/,
    "a floor must exist so the division cannot starve a healthy exit");
  assert.match(egress, /const share = Math\.max\(PROXY_MIN_EXIT_MS, Math\.floor\(left \/ exitsLeft\)\);/,
    "each exit must get the larger of its fair share and the floor");
  assert.match(egress, /const slice = Math\.min\(left, share\);/,
    "the slice must never exceed what is actually left");
  assert.match(egress, /fetchWithWalkDeadline\(targetUrl, \{ \.\.\.init, proxy \} as RequestInit & \{ proxy: string \}, slice\)/,
    "the exit must be bounded by that slice, not the constant");
  assert.ok(!/fetchWithWalkDeadline\(targetUrl, \{ \.\.\.init, proxy \}[^)]*budgetMs\)/.test(egress),
    "no exit may be handed the whole budget");
});

test("the identity phase cannot starve the walk", () => {
  // A phase that draws on the whole deadline leaves the walk zero time: measured
  // 2026-11-20 18:30, an 8851ms failure where no relay was ever asked.
  assert.match(egress, /const IDENTITY_PHASE_MS = Math\.floor\(\(FAILED_WALK_DEADLINE_MS \* 2\) \/ 3\);/,
    "the identity phase must be capped below the walk budget");
  assert.match(egress, /const identityDeadline = Math\.min\(failDeadline, Date\.now\(\) \+ IDENTITY_PHASE_MS\);/,
    "the phase must never outlive the walk clock");
  // The phase must still be able to fund one healthy exit, or the pool is dead weight.
  assert.match(egress, /const PROXY_MIN_EXIT_MS = 3_000;/,
    "one exit's measured cost must be representable");
});

test("a refusal penalises the exit and continues", () => {
  assert.match(egress, /await res\.body\?\.cancel\(\);\n\s*noteProxyFailed\(proxy, "refusal"\);/,
    "a refused exit is penalised, then the loop must continue");
  // The old code fell straight through to `return null` after one refusal.
  const attemptBody = egress.slice(egress.indexOf("async function proxyAttempt"), egress.indexOf("const _warpServed"));
  const refusalIdx = attemptBody.indexOf('noteProxyFailed(proxy, "refusal")');
  assert.ok(refusalIdx > 0, "the refusal branch must exist");
  const afterRefusal = attemptBody.slice(refusalIdx);
  assert.ok(/^\s*\}\s*catch/.test(afterRefusal.replace(/^[^\n]*\n/, "")),
    "the refusal branch must close into the catch, letting the for-loop continue");
});

test("the pool can be asked for an ordered set of exits", () => {
  assert.match(pool, /export function pickProxies\(limit = 3\): string\[\]/,
    "pickProxies must exist with a bounded default");
  // least-recently-served ordering, the same rule that spreads load across exits
  assert.match(pool, /\.sort\(\(a, b\) => a\.at - b\.at\)/,
    "the exits must keep the least-recently-served ordering");
});
