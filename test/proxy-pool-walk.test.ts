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
const server = fs.readFileSync(path.join(import.meta.dirname, "..", "src", "daemon", "server.ts"), "utf8");

test("proxyAttempt walks more than one exit, and only as many as it can fund", () => {
  // The count follows the clock, and the clock each exit needs depends on its TIER:
  // a free exit answers in 6.5-11.2s TTFB while a paid one answers in 3.5-4.4s
  // (measured 2026-11-21). A single flat floor could only be right for one of them.
  assert.match(egress, /const FREE_PROXY_MIN_EXIT_MS = 10_000;/,
    "the free tier needs its own floor, above the paid one");
  assert.match(egress, /const PROXY_MIN_EXIT_MS = 6_000;/,
    "the paid floor still covers the measured p90 (5.13s)");
  assert.match(egress, /const need = isFreeProxy\(p\) \? FREE_PROXY_MIN_EXIT_MS : PROXY_MIN_EXIT_MS;/,
    "the selector must price each exit at its own tier's cost");
  assert.match(egress, /if \(left < need\) continue;/,
    "an exit the clock cannot fund must be SKIPPED, not asked and cut off");
  assert.match(egress, /const exits = pickFor\(PROXY_EXITS_PER_ATTEMPT, budgetMs\);/,
    "the attempt must ask for several exits, but never more than it can pay for");
  assert.match(egress, /for \(let i = 0; i < exits\.length; i\+\+\) \{\n\s*const proxy = exits\[i\]!;/,
    "a refused or hung exit must move to the NEXT exit");
  // The regression this guards: asking PROXY_EXITS_PER_ATTEMPT unconditionally makes the
  // last exit's slice shorter than that exit needs, so the work is paid for and never
  // finishes.
  assert.ok(!/pickProxies\(PROXY_EXITS_PER_ATTEMPT\)/.test(egress),
    "the count must follow the budget, not the constant");
});

test("the exits share ONE clock, floored at what that exit's tier needs", () => {
  // N exits with the full budget each would be N x budget - the sum-of-budgets bug
  // this file keeps re-learning. A plain division is wrong too: 4s/3 = 1.33s while a
  // healthy residential exit needs p50 4.08s / p90 5.13s, which would time out the
  // whole pool.
  assert.match(egress, /const deadline = Date\.now\(\) \+ budgetMs;/,
    "the attempt needs its own deadline");
  assert.match(egress, /const floor = isFreeProxy\(proxy\) \? FREE_PROXY_MIN_EXIT_MS : PROXY_MIN_EXIT_MS;/,
    "the floor must follow the exit's tier, not one number for both");
  assert.match(egress, /const share = Math\.max\(floor, Math\.floor\(left \/ exitsLeft\)\);/,
    "each exit must get the larger of its fair share and its tier's floor");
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

test("the ladder is WARP -> free pool -> walk -> house -> paid pool", () => {
  // The regression these pin: the PAID pool sat in the pre-walk phase and stole two thirds
  // of the walk clock for a 4s identity, making the lane worse than no pool at all. The
  // free tier is a different cost class (nothing per request), so it moved back in front.
  const phase = egress.slice(
    egress.indexOf("const identityDeadline"),
    egress.indexOf("// The FIRST candidate goes alone"),
  );
  assert.match(phase, /warpAttempt/,
    "WARP is the first rung: cheap (~2.4s) and no Vercel FOT");
  assert.match(phase, /proxyAttempt\(targetUrl, init, u, model, freeBudget, "free"\)/,
    "the FREE tier is the second rung: costs nothing, so its latency is the only risk");
  assert.ok(!/"paid"/.test(phase),
    "the PAID tier must never run in front of the walk");

  // Tail: house IP first, then the paid pool with whatever clock is left.
  const tail = egress.slice(egress.indexOf("const tailDeadline"));
  const houseAt = tail.indexOf("const direct = await fetchBounded");
  const paidAt = tail.indexOf('proxyAttempt(targetUrl, init, u, model, tailLeft(), "paid")');
  assert.ok(houseAt > 0, "the tail must still ask the house IP");
  assert.ok(paidAt > houseAt, "the PAID pool is the last rung, after the house IP");
  assert.match(egress, /const TAIL_BUDGET_MS = envMs\("BANSOS_TAIL_BUDGET_MS", 20_000\);/,
    "the tail budget must fund a house turn plus a paid exit");
  assert.ok(!/proxyAttempt\(targetUrl, init, u, model, identityBudget\(\), "paid"\)/.test(egress),
    "the paid pool must never draw on the identity clock");
});


test("a refusal penalises the exit and continues", () => {
  assert.match(egress, /await res\.body\?\.cancel\(\);\n\s*noteProxyFailed\(proxy, "refusal", scope\);/,
    "a refused exit is penalised, then the loop must continue");
  // The old code fell straight through to `return null` after one refusal.
  const attemptBody = egress.slice(egress.indexOf("async function proxyAttempt"), egress.indexOf("const _warpServed"));
  const refusalIdx = attemptBody.indexOf('noteProxyFailed(proxy, "refusal", scope)');
  assert.ok(refusalIdx > 0, "the refusal branch must exist");
  const afterRefusal = attemptBody.slice(refusalIdx);
  assert.ok(/^\s*\}\s*catch/.test(afterRefusal.replace(/^[^\n]*\n/, "")),
    "the refusal branch must close into the catch, letting the for-loop continue");
});

test("the pool can be asked for an ordered set of exits", () => {
  assert.match(pool, /export function pickProxies\(limit = 3, scope\?: ProxyScope\): string\[\]/,
    "pickProxies must exist with a bounded default");
  // FREE-FIRST, then least-recently-served within each tier: the paid pool is the
  // backstop before the house IP, so a free exit that can answer must be asked first.
  assert.match(pool, /\.sort\(\(a, b\) => \(a\.free === b\.free \? a\.at - b\.at : a\.free \? -1 : 1\)\)/,
    "free exits must be asked before paid ones, least-recently-served within each tier");
  // One ordering rule only: pickProxy must not reimplement the choice.
  assert.match(pool, /export function pickProxy\(\): string \| null \{\n\s*\/\/[\s\S]*?\n\s*return pickProxies\(1\)\[0\] \?\? null;/,
    "pickProxy must delegate to pickProxies so the ordering rule cannot drift");
});

test("the free tier is a file-backed tier that precedes the paid pool", () => {
  // A harvested free list churns hourly (measured: 2 of 5 survivors dead two hours
  // later), so it lives in a file the daemon re-reads on mtime change - not the unit env,
  // which would need a restart that drops in-flight requests.
  assert.match(pool, /BANSOS_FREE_PROXY_FILE/,
    "the free list must be readable from a configurable file");
  assert.match(pool, /if \(st\.mtimeMs === _freeCache\.mtime\) return _freeCache\.list;/,
    "the file must be re-read only when it changes");
  // Free entries come first in the merged list: the paid pool is the LAST resort before
  // the house IP, so it must never displace a free exit that could have served. URnetwork
  // is a free-plan rung of its own and slots between them (its own list, its own ladder
  // step), never in front of a harvested exit and never inside the metered pool.
  assert.match(pool, /const free = freeProxies\(\);\n\s*const out: string\[\] = \[\];\n\s*for \(const f of free\) if \(!out\.includes\(f\)\) out\.push\(f\);\n[\s\S]{0,400}?for \(const p of configuredUrProxies\(\)\) if \(!out\.includes\(p\)\) out\.push\(p\);\n\s*for \(const p of configuredProxies\(\)\) if \(!out\.includes\(p\)\) out\.push\(p\);/,
    "the merged pool must put the free exits first, URnetwork next, and the paid pool last");
  // A free exit recovers in ~10s, a paid one in minutes: one penalty for both would bench
  // a working free address eight ninths of the time.
  assert.match(pool, /const FREE_PROXY_PENALTY_MS = 12_000;/,
    "the free tier needs its own, shorter penalty");
  assert.match(pool, /const until = Date\.now\(\) \+ \(isFreeProxy\(url\) \? FREE_PROXY_PENALTY_MS : PROXY_PENALTY_MS\);/,
    "a refusal must rest a free exit for 12s and a paid one for the paid duration");
  // Scoped to the (deployment, model) row when the caller knows it: the refusal is that
  // model's quota speaking, and a global bench throws away capacity for other models.
  assert.match(pool, /if \(scope\) h\.rows\.set\(rowKey\(scope\.origin, scope\.model\), until\);/,
    "a refusal must be recorded per row, not against the whole exit");
  // A transport failure is still a broken exit, free or not.
  const failBody = pool.slice(pool.indexOf("export function noteProxyFailed"));
  // Window widened when the refusal branch grew its per-row note: the transport arm now
  // sits ~1.2 KB into the function, and a 900-char slice silently stopped covering it.
  assert.match(failBody.slice(0, 1800), /h\.failures \+= 1;\n\s*h\.until = Date\.now\(\) \+ PROXY_PENALTY_MS;/,
    "a transport failure must earn the full penalty regardless of tier");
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
  assert.match(egress, /const ordered = interleaveByFamily\(rotIdle\)\.concat\(interleaveByFamily\(rotBusy\)\);/,
    "idle family-round-robin must come entirely before the busy one");
  // The family round-robin is no longer the last word: a family that already
  // answered for this model is demoted, and that must happen AFTER the two-pass
  // interleave so it cannot undo the idle/busy partition.
  assert.match(egress, /return demoteSpentFamilies\(ordered, spent\);/,
    "spent families are demoted last, on top of the interleave");
});

/**
 * A dead tunnel costs ONE request, not a minute.
 *
 * `warpAvailable()` caches a POSITIVE verdict for 60s (AVAILABLE_TTL_MS). Nothing
 * invalidated it when the tunnel died AFTER the probe: `warpAttempt`'s catch simply
 * returned null and the cached "ok" stood, so every request for the rest of the
 * minute paid the whole identity budget waiting on a proxy that was gone — then
 * served from the relay anyway.
 *
 * That lane is not hypothetical: 40/40 kilo requests were served by WARP
 * (measured 2026-11-21), so a dead tunnel is the single point of failure for it.
 */
test("a mid-request WARP failure invalidates the cached positive verdict", () => {
  // The catch must reset the cache, not merely return null.
  const catchBlock = egress.slice(
    egress.indexOf("const res = await proxied();"),
    egress.indexOf("// This WARP IP is spent for this row"),
  );
  assert.match(catchBlock, /catch \{/,
    "the proxied call must still be guarded");
  assert.match(catchBlock, /resetWarpCache\(\);/,
    "a transport failure must drop the cached 'available' answer");
  assert.match(catchBlock, /return null;/,
    "and still hand the caller the relay's answer");
  // The reset must come BEFORE returning, or it never runs.
  assert.ok(
    catchBlock.indexOf("resetWarpCache();") < catchBlock.indexOf("return null;"),
    "the cache reset has to happen before the early return",
  );
  // The symbol has to be imported, or the call is a runtime error.
  assert.match(egress, /resetWarpCache,\n\s*rotateWarpInBackground,/,
    "resetWarpCache must be imported from warp.js");
});

/**
 * A 200 with a null answer is not an answer.
 *
 * Kilo's reasoning models spend the token budget on `reasoning` FIRST, so a
 * generous `max_tokens` can come back with the whole budget consumed and
 * `content: null`. The rescue that lifts the reasoning into `content` only ran
 * when content was a STRING of length 0, so `null` skipped it and the caller got
 * an empty 200.
 *
 * Measured 2026-11-21, baidu/ernie-5.5-flash-preview:free via the daemon:
 *   max_tokens 1000 -> completion 1000, reasoning 1001, content null  -> EMPTY
 *   max_tokens 2000 -> completion 2000, reasoning 2002, content null  -> EMPTY
 *   max_tokens  500 -> completion  500, reasoning  278, content 1112 chars -> ok
 * The answer was in `message.reasoning` every time.
 */
test("the non-stream rescue fires on null content, not just empty string", () => {
  const guard = server.slice(
    server.indexOf("const noAnswer ="),
    server.indexOf("usage = extractUsage(json);"),
  );
  assert.ok(guard.length > 0, "the rescue guard must exist in the non-stream path");
  // A null (or absent) content is the shape that matters: typeof null is "object".
  assert.match(guard, /typeof msg\?\.content !== "string"/,
    "a null/absent content must count as 'no answer', not just an empty string");
  assert.match(guard, /msg\.content\.length === 0/,
    "an empty string must still count as 'no answer'");
  // A real tool call IS an answer and must not be overwritten with reasoning.
  assert.match(guard, /!msg\?\.tool_calls\?\.length/,
    "a tool call is an answer and must never be replaced by reasoning text");
});

/**
 * A published ceiling is a promise about what the caller will receive.
 *
 * Kilo ids that are not pinned used to be published with a flat `maxTokens: 10_000`,
 * and the daemon clamps every caller to `model.maxTokens`. So a caller asking for
 * 32 000 silently got 10 000 and an answer cut at `finish_reason: length` — while the
 * upstream was willing to finish it. Measured 2026-11-21, same prompt, direct:
 *
 *   max_tokens 10 000 -> 43.7s  10 000 tokens out  finish=length  (CUT)
 *   max_tokens 32 000 -> 83.4s  19 109 tokens out  finish=stop    (complete)
 */
test("the published ceiling follows the upstream's own, not a flat 10k", () => {
  const kilo = fs.readFileSync(
    path.join(import.meta.dirname, "..", "src", "upstreams", "kilo.ts"), "utf8");
  assert.match(kilo, /top_provider\?\.max_completion_tokens/,
    "the live catalog's stated ceiling must be read");
  assert.match(kilo, /const KILO_MAX_OUTPUT_CEILING = 65_536;/,
    "a stated ceiling still needs a cap, or one request holds a lane for hours");
  assert.match(kilo, /Math\.min\(stated, KILO_MAX_OUTPUT_CEILING\)/,
    "the published value must be the smaller of the two");
  // Both branches matter: a pinned id and a live-only id.
  const uses = kilo.match(/maxTokens: kiloMaxOutput\(m\)/g) ?? [];
  assert.equal(uses.length, 2,
    "both the pinned and the live-only branch must use the upstream ceiling");
  assert.doesNotMatch(kilo, /maxTokens: 10_000,\n\s*input,/,
    "the flat 10k must not come back in the live-only branch");
});

test("reasoning_effort is advertised when the upstream supports it", () => {
  const kilo = fs.readFileSync(
    path.join(import.meta.dirname, "..", "src", "upstreams", "kilo.ts"), "utf8");
  // It was hardcoded false while `reasoning_effort` was measured working on this
  // very model (high ~2.9s vs low ~1.6s), which also excluded these ids from
  // failover candidates that DO support it.
  assert.match(kilo, /supportsReasoningEffort: m\.supported_parameters\?\.includes\("reasoning_effort"\)/,
    "the flag must follow the upstream's supported_parameters");
});

/**
 * A long answer is not a hung request.
 *
 * A NON-STREAMING generation sends no response headers until its final token, so a
 * healthy upstream writing a long answer is indistinguishable from a dead one at the
 * header deadline. Two ceilings used to cut real answers:
 *
 *   REQUEST_CEILING_MS = 45 000   -> max_tokens 6 000 returned 502 at 48.0s
 *   chatCtl headers    = 90 000   -> one slow edge away from cutting 83.4s answers
 *
 * Measured 2026-11-21, kilo `baidu/ernie-5.5-flash-preview:free`, same prompt:
 *   3 000 tokens -> 47.1s finish=length   (survived, just under the ceiling)
 *   6 000 tokens -> 48.0s 502             (cut at the ceiling)
 *   19 109 tokens direct -> 83.4s finish=stop   (complete)
 *   14 797 tokens WARP   -> 65.2s finish=stop   (complete)
 *   32 000 tokens STREAM -> 101.7s [DONE]       (complete, always safe)
 *
 * The per-stage budgets (walk 8s) still stop a dead walk; that is what the ceiling
 * was built to guard, and it still does.
 */
test("the request ceiling covers a real long generation, not just a dead walk", () => {
  const ceiling = egress.match(/const REQUEST_CEILING_MS = envMs\("BANSOS_REQUEST_CEILING_MS", ([\d_]+)\)/);
  assert.ok(ceiling, "the ceiling must stay env-tunable");
  const ms = Number(ceiling[1]!.replace(/_/g, ""));
  assert.ok(ms >= 120_000,
    `the ceiling must clear a real non-stream generation (83.4s measured, one slow edge above it); got ${ms}ms`);
  // The guard it was built for must survive the raise.
  assert.match(egress, /const pastCeiling = \(\): boolean =>/,
    "the ceiling still guards STARTING a stage");
  assert.match(egress, /const FAILED_WALK_DEADLINE_MS = envMs\("BANSOS_WALK_DEADLINE_MS", 8_000\)/,
    "a dead walk is still stopped by its own 8s budget");
});

test("the daemon's header deadline clears the same generation", () => {
  const headerTimer = server.match(/const headersTimer = setTimeout\(\(\) => chatCtl\.abort\(\), ([\d_]+)\)/);
  assert.ok(headerTimer, "the header deadline must exist");
  const ms = Number(headerTimer[1]!.replace(/_/g, ""));
  assert.ok(ms >= 120_000,
    `a non-stream answer returns no headers until its last token, so this timer IS its length limit; got ${ms}ms for an 83.4s answer`);
});
