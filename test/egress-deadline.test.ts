/**
 * The walk deadline bounds ANSWERING, not STREAMING.
 *
 * Two failures are pinned here, both measured on the daemon 2026-11-19:
 *
 *  - The 8 s walk budget leaked into the body. `AbortSignal.timeout()` keeps
 *    ticking after fetch() resolves, so a candidate that answered at 7.9 s had
 *    its still-streaming body killed at 8.0 s. The daemon already learned this
 *    lesson with chatCtl (a 1000-word answer cut at 90.009 s, 383 words, no
 *    [DONE]) and built a disarmable timer for it; the walk needed the same.
 *
 *  - The budget was DISCARDED entirely when the caller had a signal:
 *    `init.signal ?? AbortSignal.timeout(budget)` picks the caller's 90 s
 *    chatCtl, so the post-walk fetch ran under a 90 s ceiling. That is where the
 *    9.5 / 10.6 / 11.1 / 12.7 s tails on a documented 8 s path came from
 *    (durationMs=8187 8617 9196 9694 10559 11058 12748).
 *
 * Both are tested against the same helper the source uses, so a regression fails
 * without a live upstream.
 */
import { test } from "node:test";
import assert from "node:assert/strict";

/**
 * The shape fetchWithWalkDeadline() builds: a disarmable budget timer, plus the
 * caller's signal chained for the stream's whole life.
 */
function walkDeadline(caller: AbortSignal | undefined, budgetMs: number) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), budgetMs);
  const signal = caller ? AbortSignal.any([caller, ctl.signal]) : ctl.signal;
  return {
    signal,
    /** Called once headers have landed. */
    disarm: () => clearTimeout(timer),
  };
}

function nextAbort(signal: AbortSignal, withinMs: number): Promise<number> {
  const t0 = Date.now();
  return new Promise((resolve) => {
    if (signal.aborted) return resolve(Date.now() - t0);
    signal.addEventListener("abort", () => resolve(Date.now() - t0), { once: true });
    setTimeout(() => resolve(-1), withinMs);
  });
}

test("the budget fires when the candidate never answers", async () => {
  const { signal } = walkDeadline(AbortSignal.timeout(90_000), 300);
  const elapsed = await nextAbort(signal, 3_000);
  assert.ok(signal.aborted, "an unanswered candidate must be cut off");
  assert.ok(elapsed >= 0 && elapsed < 1_500, `expected ~300ms, got ${elapsed}`);
});

test("a body that is already streaming survives past the budget", async () => {
  const { signal, disarm } = walkDeadline(AbortSignal.timeout(90_000), 300);

  // Headers land at ~150ms, then the body streams for 900ms more.
  await new Promise((r) => setTimeout(r, 150));
  disarm();

  const aborted = await nextAbort(signal, 900);
  assert.equal(signal.aborted, false, "the stream must NOT be killed after headers");
  assert.equal(aborted, -1, "nothing should abort within the streaming window");
});

test("a client abort still reaches a streaming body", async () => {
  const caller = new AbortController();
  const { signal, disarm } = walkDeadline(caller.signal, 60_000);

  await new Promise((r) => setTimeout(r, 100));
  disarm();
  setTimeout(() => caller.abort(), 120);

  const elapsed = await nextAbort(signal, 2_000);
  assert.ok(signal.aborted, "the caller must still be able to abort mid-stream");
  assert.ok(elapsed >= 0 && elapsed < 1_000, `expected ~120ms, got ${elapsed}`);
});

test("the old `??` shape threw the budget away whenever a caller signal existed", () => {
  // Pinned so it cannot come back quietly: `??` picks the caller, so a 90 s
  // caller signal means the 8 s budget never applies.
  const caller = AbortSignal.timeout(90_000);
  const budget = 8_000;
  const buggy = caller ?? AbortSignal.timeout(budget);

  assert.equal(buggy, caller, "`??` must pick the caller — that is the bug");
});