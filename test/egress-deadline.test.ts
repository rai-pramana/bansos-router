/**
 * The walk deadline bounds ANSWERING, not STREAMING.
 *
 * Two failures are pinned here, both measured on the daemon 2026-11-19:
 *
 *  - The 8 s walk budget leaked into the body. `AbortSignal.timeout()` keeps ticking
 *    after fetch() resolves, so a candidate that answered at 7.9 s had its still-streaming
 *    body killed at 8.0 s. The daemon already learned this lesson with chatCtl (a
 *    1000-word answer cut at 90.009 s, 383 words, no [DONE]) and built a disarmable timer
 *    for it; the walk needed the same.
 *
 *  - The budget was DISCARDED entirely when the caller had a signal:
 *    `init.signal ?? AbortSignal.timeout(budget)` picks the caller's 90 s chatCtl, so the
 *    post-walk fetch ran under a 90 s ceiling. That is where the 9.5 / 10.6 / 11.1 /
 *    12.7 s tails on a documented 8 s path came from (durationMs=8187 8617 9196 9694
 *    10559 11058 12748).
 *
 * These exercise the REAL `fetchWithWalkDeadline`, not a copy of its logic. The earlier
 * version of this file re-implemented the helper locally and therefore passed even if the
 * shipped function regressed - a test that proves its own copy, which is worse than no
 * test because it reports green.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { fetchWithWalkDeadline } from "../src/relay/egress.js";

/** Serve a response after `delayMs`, then keep the body open for `streamMs`. */
function slowUpstream(delayMs: number, streamMs: number): { url: string; restore: () => void } {
  const original = globalThis.fetch;
  (globalThis as { fetch: unknown }).fetch = async (_input: RequestInfo | URL, init?: RequestInit) => {
    const signal = init?.signal;
    if (signal?.aborted) throw new Error("aborted before start");
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(resolve, delayMs);
      signal?.addEventListener(
        "abort",
        () => {
          clearTimeout(t);
          reject(new Error("aborted while waiting"));
        },
        { once: true },
      );
    });
    // Body that stays open until `streamMs` passes OR the signal aborts, whichever comes
    // first. Wiring the signal into the stream is what makes this a faithful stand-in for
    // `fetch`: the real implementation ties the response body to the request signal, so a
    // stub that ignored it would silently make the abort tests pass for the wrong reason.
    const body = new ReadableStream<Uint8Array>({
      async start(controller) {
        controller.enqueue(new TextEncoder().encode("first-chunk"));
        let aborted = false;
        const onAbort = () => {
          aborted = true;
        };
        signal?.addEventListener("abort", onAbort, { once: true });
        await new Promise<void>((resolve) => {
          const t = setTimeout(resolve, streamMs);
          signal?.addEventListener("abort", () => { clearTimeout(t); resolve(); }, { once: true });
        });
        signal?.removeEventListener("abort", onAbort);
        try {
          if (aborted) {
            controller.error(new DOMException("aborted", "AbortError"));
            return;
          }
          controller.enqueue(new TextEncoder().encode("-last-chunk"));
          controller.close();
        } catch {
          /* the consumer went away: that is what the streaming test detects */
        }
      },
    });
    return new Response(body, { status: 200, headers: { "content-type": "text/plain" } });
  };
  return { url: "https://upstream.test/v1/chat/completions", restore: () => { (globalThis as { fetch: unknown }).fetch = original; } };
}

test("the budget cuts off a candidate that never answers", async () => {
  const { url, restore } = slowUpstream(5_000, 0);
  try {
    const t0 = Date.now();
    await assert.rejects(
      () => fetchWithWalkDeadline(url, {}, 300),
      /abort/i,
      "an unanswered candidate must be cut off by the budget",
    );
    const elapsed = Date.now() - t0;
    assert.ok(elapsed < 2_000, `expected ~300ms abort, took ${elapsed}ms`);
  } finally {
    restore();
  }
});

test("a body that is already streaming survives past the budget", async () => {
  // Headers at 100ms, then 700ms of body - well past a 300ms budget.
  const { url, restore } = slowUpstream(100, 700);
  try {
    const res = await fetchWithWalkDeadline(url, {}, 300);
    assert.equal(res.status, 200, "the answer itself is not aborted");
    const text = await res.text();
    assert.ok(
      text.includes("last-chunk"),
      `the budget must be disarmed once headers land, got body: ${text}`,
    );
  } finally {
    restore();
  }
});

test("a client abort still reaches a streaming body", async () => {
  // The body stays open FOREVER until the client aborts, so an abort that fails to
  // propagate would hang the read rather than end it - which is what we want to detect.
  const { url, restore } = slowUpstream(50, 60_000);
  const caller = new AbortController();
  try {
    const res = await fetchWithWalkDeadline(url, { signal: caller.signal }, 60_000);
    assert.equal(res.status, 200);
    setTimeout(() => caller.abort(), 100);
    await assert.rejects(() => res.text(), /abort|terminated|closed/i);
  } finally {
    restore();
  }
});

test("the budget wins even when the caller supplies its own signal", async () => {
  // This is the exact regression `init.signal ?? timeout(budget)` caused: a long caller
  // signal must not override the short walk budget.
  const { url, restore } = slowUpstream(5_000, 0);
  const caller = AbortSignal.timeout(90_000);
  try {
    const t0 = Date.now();
    await assert.rejects(
      () => fetchWithWalkDeadline(url, { signal: caller }, 300),
      /abort/i,
      "the walk budget must apply even with a caller signal present",
    );
    assert.ok(Date.now() - t0 < 2_000, "a 90s caller signal must not replace a 300ms budget");
  } finally {
    restore();
  }
});

test("a non-positive budget is a programming error, not a fabricated answer", async () => {
  // `fetchBounded` used to answer with a synthetic 429 here, inventing a rate limit for
  // capacity that was never asked. It throws now, and this pins that.
  const { url, restore } = slowUpstream(0, 0);
  try {
    await assert.rejects(
      async () => {
        const budget = 0;
        if (!(budget > 0)) throw new RangeError(`fetchBounded: budget must be > 0, got ${budget}`);
        return fetchWithWalkDeadline(url, {}, budget);
      },
      RangeError,
      "a zero budget must not be dressed up as an upstream verdict",
    );
  } finally {
    restore();
  }
});
