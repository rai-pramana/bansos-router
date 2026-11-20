/**
 * One exit is not a pool.
 *
 * `proxyAttempt` asked `pickProxy` for a single exit and stopped there, so a hung
 * exit consumed the whole budget while the other five were never asked - measured
 * 2026-11-20 18:18 on kilo: an 8005ms 429 while the pool had room. The docstring
 * already promised "a refusal moves to a DIFFERENT exit"; these tests pin the
 * behaviour to the promise.
 *
 * The second lesson is WHERE the pool belongs. It used to sit in the pre-walk identity
 * phase, in front of the fleet. Measured on the same 16-request burst 2026-11-20: with
 * the pool pre-walk 13/16 (81%) and a 9.06s tail, with the pool off 16/16 (100%) at p50
 * 1.94s. A residential exit costs p50 4.08s / p90 5.13s while a relay answers in ~1.9s,
 * so a slow identity in front of a fast walk is a regression. The pool now lives at the
 * TAIL, after the fleet and the house IP, on its own budget.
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
  // this file keeps re-learning. A plain division is wrong too: 4s/3 = 1.33s while a
  // healthy residential exit needs p50 4.08s / p90 5.13s, which would time out the
  // whole pool.
  assert.match(egress, /const deadline = Date\.now\(\) \+ budgetMs;/,
    "the attempt needs its own deadline");
  assert.match(egress, /const PROXY_MIN_EXIT_MS = 6_000;/,
    "the floor must cover the measured p90 (5.13s), not just the best case");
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
  assert.match(egress, /const IDENTITY_PHASE_MS = Math\.floor\(FAILED_WALK_DEADLINE_MS \/ 2\);/,
    "the identity phase must be capped below the walk budget");
  assert.match(egress, /const identityDeadline = Math\.min\(failDeadline, Date\.now\(\) \+ IDENTITY_PHASE_MS\);/,
    "the phase must never outlive the walk clock");
});

test("the pool is a TAIL fallback, not a pre-walk identity", () => {
  // The regression this pins: the pool sat in the pre-walk phase and stole two thirds
  // of the walk clock for a 4s identity, making the lane worse than no pool at all.
  const phase = egress.slice(
    egress.indexOf("const identityDeadline"),
    egress.indexOf("// The FIRST candidate goes alone"),
  );
  assert.ok(!/proxyAttempt/.test(phase),
    "the pre-walk phase must not call the pool - it is the slow identity that caused the regression");
  assert.match(phase, /warpAttempt/,
    "WARP is the only pre-walk identity: cheap (~2.4s) and no Vercel FOT");

  // And it must be reachable at the tail, on the tail's own clock, so a spent walk
  // still leaves the pool a chance to answer.
  const tail = egress.slice(egress.indexOf("LAST resort on a per-IP gateway"));
  assert.match(tail, /proxyAttempt\(targetUrl, init, u, model, tailLeft\(\)\)/,
    "the tail must give the pool the tail remainder, not the walk's");
  assert.match(egress, /const TAIL_BUDGET_MS = envMs\("BANSOS_TAIL_BUDGET_MS", 20_000\);/,
    "the tail budget must fund a house-IP turn plus two 6s exits");
  assert.ok(!/proxyAttempt\(targetUrl, init, u, model, identityBudget\(\)\)/.test(egress),
    "the pool must never draw on the identity clock again");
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

/**
 * One address, one request at a time - across the WHOLE candidate list.
 *
 * A relay URL is one egress address and the upstream bucket is keyed on that
 * address, so concurrent requests through the SAME relay spend one row twice and
 * all but one walk. The sticky head knew this (IP_BUCKET_STICKY_CONCURRENCY) but
 * the list behind it did not.
 *
 * Measured 2026-11-20 on the pinned self-hosted relay (0.5 vCPU, single thread):
 * success fell 77.6% -> 56.4% -> 47.8% -> 30.6% as in-flight went 1 -> 2 -> 3 -> 4+,
 * burning 720s of pure waiting in six hours (40% of the time spent there). WARP
 * stayed 99.7-100% at every level, so the cause is the address, not the load.
 */
test("a busy address is tried AFTER every idle one, not dropped", () => {
  assert.match(egress, /for \(const u of out\) \(\(_inflight\.get\(u\) \?\? 0\) > 0 \? busy : idle\)\.push\(u\);/,
    "the candidate list must be partitioned by in-flight state");
  assert.match(egress, /const free = idle\.concat\(busy\);/,
    "busy candidates are kept, just moved behind the idle ones");
  assert.match(egress, /return free;/,
    "the partition must survive to the returned list");
});

test("the family interleave cannot drag a busy address back in front", () => {
  // interleaveByFamily() round-robins by family, which would happily put a busy
  // Vercel relay ahead of an idle one from the same family. Two passes keep the
  // partition intact.
  assert.match(egress, /const rotIdle = rotated\.filter\(\(u\) => idleSet\.has\(u\)\);/,
    "idle candidates are interleaved among themselves");
  assert.match(egress, /return interleaveByFamily\(rotIdle\)\.concat\(interleaveByFamily\(rotBusy\)\);/,
    "idle family-round-robin must come entirely before the busy one");
});
