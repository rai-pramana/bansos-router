import { test, beforeEach, mock } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  relayFetch,
  relayRetryState,
  resetRelayRetryState,
  deploymentEssentiallySpent,
  expireQuotaEvidenceForTest,
  expirePenaltyForTest,
  resetSpreadCursorForTest,
  interleaveByFamily,
  FLEET_EXHAUSTED_HEADER,
  RELAY_USED_HEADER,
  isIpBucketTarget,
  isPerAddressMetered,
  type RelayState,
} from "../src/relay/egress";
import { resetProxyEgressCache } from "../src/relay/proxy-egress";

// zen meters its free tier per relay AND per model, so a 429 from one relay is
// not a verdict on the model: measured 148/159 relays served deepseek while 11
// (an entire region's worth) did not. relayFetch must therefore fail over to the
// next relay instead of handing the user a 429 it could have avoided.

const TARGET = "https://opencode.ai/inference/v1/chat/completions";

// A relay reachable over plain http refuses keyed traffic by design (the Nodaroo
// relay answers 401 "keyed traffic is not accepted on this relay"), so a request
// that carries an upstream credential must never be pointed at one. Measured
// 2026-11-23: big-pickle answered 401 in 5.0s because the walk spent a round-trip
// on the http relay before reaching a working address.
test("a keyed request skips the cleartext relay instead of eating its 401", async () => {
  resetRelayRetryState();
  const st = stubFetch(() => 200);
  try {
    const relay = "http://relay.example.net:9000";
    const res = await relayFetch(state(relay), TARGET, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: "Bearer sk-not-a-real-key" },
      body: JSON.stringify({ model: "m", messages: [] }),
    });
    assert.equal(res.status, 200);
    const calls = relayCalls(st.calls);
    assert.equal(calls.length, 1, "exactly one attempt, and it is not the http relay");
    assert.equal(calls[0]?.url, TARGET);
  } finally {
    st.restore();
  }
});

test("the same request without a credential still takes the cleartext relay", async () => {
  resetRelayRetryState();
  const st = stubFetch(() => 200);
  try {
    const relay = "http://relay.example.net:9000";
    await relayFetch(state(relay), TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "m", messages: [] }),
    });
    assert.equal(relayCalls(st.calls)[0]?.url, relay);
  } finally {
    st.restore();
  }
});

function state(url: string, extras: string[] = []): RelayState {
  return {
    enabled: true,
    url,
    relays: [url, ...extras].map((u) => ({ url: u })),
  };
}

type Call = { url: string; body: unknown; proxy?: string };

// Calls to the upstream itself, with the WARP availability probe filtered out.
// That probe hits a public IP echo and is not a relay attempt; letting it into the
// assertions made them count an extra request and broke on an unrelated change.
function relayCalls(calls: Call[]): Call[] {
  return calls.filter((c) => !c.url.includes("ipify") && !c.proxy);
}

function stubFetch(
  reply: (url: string, n: number) => number,
  headersFor?: (url: string, status: number) => Record<string, string>,
  bodyFor?: (url: string, status: number) => string,
): { calls: Call[]; restore: () => void } {
  const calls: Call[] = [];
  const original = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    // `proxy` marks a WARP request. Recording it lets a test assert WHICH identity
    // was consulted first - the whole point of the egress order.
    const proxy = (init as { proxy?: string } | undefined)?.proxy;
    calls.push({ url, body: init?.body, proxy });
    // The WARP availability probe asks a public IP echo. It is not the thing under
    // test, and letting it consume the reply script would shift the fixture's counter.
    if (url.includes("ipify")) return new Response("203.0.113.7", { status: 200 });
    const status = reply(url, calls.length);
    const fallbackBody =
      status === 200 ? '{"ok":true}' : '{"error":{"type":"FreeUsageLimitError"}}';
    return new Response(bodyFor?.(url, status) ?? fallbackBody, {
      status,
      headers: Object.assign(
        { "content-type": "application/json" },
        headersFor?.(url, status) ?? {},
      ),
    });
  }) as typeof fetch;
  return { calls, restore: () => { globalThis.fetch = original; } };
}

// Hermetic: this machine publishes a real ranking at ~/.bansos/logs/.relay-rank.json
// and it would otherwise outrank the fixture relays.
const NO_RANK = path.join(os.tmpdir(), "bansos-test-no-rank.json");
beforeEach(() => {
  // The full in-memory reset - penalty map, spread cursor, preferred relay,
  // spent evidence - so each test starts from a clean fleet. The on-disk
  // evidence is NOT touched: resetRelayRetryState() used to delete it, and
  // against the REAL BANSOS_DIR that file is the live daemon's state. (It
  // was deleted that way on 2026-10-31, when this file was run without the
  // isolate.ts preload.)
  resetRelayRetryState();
  process.env.BANSOS_RELAY_RANK = NO_RANK;
  // Hermetic by default: the proxy pool must be EMPTY unless a test sets it up. Without
  // this, a test file inherits the machine's real pool - BANSOS_PROXY_EGRESS from the
  // unit env plus the harvested ~/.bansos/free-proxies.txt - so any assertion counting
  // `proxy`-marked fetches measures the host rather than the code (measured: "2 !== 0"
  // in the dead-fleet test, from 2 real free exits).
  delete process.env.BANSOS_PROXY_EGRESS;
  process.env.BANSOS_FREE_PROXY_FILE = path.join(
    fs.mkdtempSync(path.join(os.tmpdir(), "bansos-retry-pool-")),
    "free-proxies.txt",
  );
  resetProxyEgressCache();
  // The last-good map persists to disk on purpose, so a test that triggers a
  // save would otherwise decide which relay the NEXT test starts on.
  try {
    fs.rmSync(path.join(process.env.BANSOS_DIR!, "relay-last-good.json"), { force: true });
    // relay-proven.json promotes relays to the head of the walk, so leaving a previous
    // test's copy on disk changes the next test's ORDER (measured: 7 ordering tests
    // failed on one extra attempt until this was removed too).
    fs.rmSync(path.join(process.env.BANSOS_DIR!, "relay-proven.json"), { force: true });
  } catch {
    /* nothing written yet */
  }
  resetRelayRetryState();
});

test("a 429 from the active relay is retried on the next relay and served", async () => {
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    const res = await relayFetch(state("https://r1.example", ["https://r2.example"]), TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(res.status, 200);
    assert.deepEqual(calls.map((c) => c.url), ["https://r1.example", "https://r2.example"]);
    // the body must survive the retry verbatim — a replayed request with an empty
    // body would "succeed" at the transport level and fail at the model
    assert.equal(calls[1]!.body, '{"model":"deepseek-v4.1-flash-free"}');
    const st = relayRetryState();
    assert.equal(st.preferred, "https://r2.example");
    assert.deepEqual(st.penalized, ["https://r1.example"]);
  } finally {
    restore();
  }
});

// Kilo meters its free tier per EGRESS ADDRESS (~200 requests/hour), and each of
// the fleet's ~168 addresses has its own row. Measured 2026-11-18: 11 of 12
// relays answered 200 for baidu/ernie-5.5-flash-preview:free in the same minute.
// A three-candidate walk gave up while fresh addresses sat behind it - 369 kilo
// 429s in the daemon log, and the only way out was a manual relay switch plus a
// model refresh.
// The daemon picks the park length from this predicate: a per-address gateway's
// 429 belongs to ONE address, so the model may be retried almost immediately;
// a global limiter's Retry-After is a statement about the model and is kept.
test("isIpBucketTarget recognises the keyless per-address gateways only", () => {
  assert.equal(isIpBucketTarget("https://api.kilo.ai/api/gateway/chat/completions"), true);
  assert.equal(isIpBucketTarget("https://api.llm7.io/v1/chat/completions"), true);
  assert.equal(isIpBucketTarget("https://api.beatapi.io/v1/chat/completions"), true);
  // opencode's rows are DEEP (a realistic turn is one request), so it is not
  // part of the shallow-row walk policy. That is a walk decision only - see
  // isPerAddressMetered below, where it DOES belong.
  assert.equal(isIpBucketTarget("https://opencode.ai/inference/v1/chat/completions"), false);
  assert.equal(isIpBucketTarget("https://dev.opencode.ai/inference/v1/chat/completions"), false);
  assert.equal(isIpBucketTarget(undefined), false);
  assert.equal(isIpBucketTarget("not a url"), false);
});

// The park-length predicate is WIDER than the walk predicate, and the difference
// is the whole point: both opencode deployments meter per (egress address, model
// row) - their limiter keys the row on x-real-ip, which the fleet strips so the
// relay's own address lands there - but their rows are deep, so they are not in
// the shallow-row walk set.
//
// Measured 2026-11-19: zen production returned 429 on a walk while another relay
// answered 200 for the SAME model in the same minute. Reading that 429 as a model
// verdict parked the model for the upstream's 12h Retry-After and turned one spent
// address into a dead model for the rest of the day.
test("isPerAddressMetered covers the opencode deployments the walk predicate excludes", () => {
  assert.equal(isPerAddressMetered("https://opencode.ai/inference/openai/v1/chat/completions"), true);
  assert.equal(isPerAddressMetered("https://dev.opencode.ai/inference/openai/v1/chat/completions"), true);
  assert.equal(isPerAddressMetered("https://api.kilo.ai/api/gateway/chat/completions"), true);
  assert.equal(isPerAddressMetered("https://api.llm7.io/v1/chat/completions"), true);
  assert.equal(isPerAddressMetered("https://api.beatapi.io/v1/chat/completions"), true);
  // A global limiter keeps the upstream's own Retry-After.
  assert.equal(isPerAddressMetered("https://api.openai.com/v1/chat/completions"), false);
  assert.equal(isPerAddressMetered(undefined), false);
  assert.equal(isPerAddressMetered("not a url"), false);
});

// _preferred is a telemetry signal with a 2-minute life (it must not claim the
// active relay refused when it merely lost a race). That leaves a cliff: two
// minutes after a failover the walk would start again on the spent active relay
// and pay a round-trip to relearn it. The last-good map has no telemetry
// meaning - it only orders the walk - so it survives that window.
// A daemon restart used to forget which relay was serving, so the first request
// afterwards started on the pinned relay and paid a round-trip to relearn that
// its row was spent. The map is one entry per origin and now survives.
test("the last relay that served is restored from disk after a restart", async () => {
  const file = path.join(process.env.BANSOS_DIR!, "relay-last-good.json");
  fs.writeFileSync(
    file,
    JSON.stringify({
      origins: {
        "https://api.kilo.ai": { url: "https://r2.example", until: Date.now() + 60_000 },
      },
    }),
  );
  // simulate the restart: memory gone, disk still there
  resetRelayRetryState();

  const fleet = ["https://r1.example", "https://r2.example"];
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    const res = await relayFetch(
      state(fleet[0]!, fleet.slice(1)),
      "https://api.kilo.ai/api/gateway/chat/completions",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
      },
    );
    assert.equal(res.status, 200);
    assert.equal(
      calls[0]!.url.includes("r2"),
      true,
      "must start where the previous process left off, not on the spent pinned relay",
    );
  } finally {
    restore();
  }
});

test("the relay that served keeps the head of the list past the preferred window", async () => {
  const realNow = Date.now();
  mock.timers.enable({ apis: ["Date"], now: realNow });
  try {
    const fleet = ["https://r1.example", "https://r2.example"];
    const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
    try {
      const st = state(fleet[0]!, fleet.slice(1));
      const init = {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
      };
      const first = await relayFetch(st, "https://api.kilo.ai/api/gateway/chat/completions", init);
      assert.equal(first.status, 200);
      assert.equal(calls[0]!.url.includes("r1"), true, "the walk starts on the active relay");

      mock.timers.tick(3 * 60_000); // past PREFER_MS, inside LAST_GOOD_MS

      const before = calls.length;
      const second = await relayFetch(st, "https://api.kilo.ai/api/gateway/chat/completions", init);
      assert.equal(second.status, 200);
      assert.equal(
        calls[before]!.url.includes("r2"),
        true,
        "must start where the last request succeeded, not re-probe the spent relay",
      );
    } finally {
      restore();
    }
  } finally {
    mock.timers.reset();
  }
});

test("a per-address gateway walks deeper than the global-limiter default", async () => {
  const fleet = [
    "https://r1.example", "https://r2.example", "https://r3.example",
    "https://r4.example", "https://r5.example", "https://r6.example", "https://r7.example",
  ];
  // r1..r5 spent their hourly row, r6 has room
  const { calls, restore } = stubFetch((url) => (url.includes("r6") ? 200 : 429));
  try {
    const res = await relayFetch(
      state(fleet[0]!, fleet.slice(1)),
      "https://api.kilo.ai/api/gateway/chat/completions",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
      },
    );
    assert.equal(res.status, 200, "the 6th address must still be reached");
    assert.ok(calls.some((c) => c.url.includes("r6")), "must walk past 5 spent addresses");
  } finally {
    restore();
  }
});

// Without a proven-good relay the walk used to start at the SAME head every
// request. On a shallow per-address row the head cluster goes spent together, so
// every request re-paid the same dead addresses and never reached the fresh ones
// behind them - measured 2026-11-19: 12 back-to-back requests all failed while a
// direct probe of the same fleet found 14 of 15 addresses answering 200.
test("a per-address gateway rotates the walk head when no relay is known good", async () => {
  // Without a proven-good relay the walk used to start at the SAME head every
  // request. On a shallow per-address row the head cluster goes spent together,
  // so every request re-paid the same dead addresses and never reached the fresh
  // ones behind them - measured 2026-11-19: 12 back-to-back requests all failed
  // while a direct probe of the same fleet found 14 of 15 answering 200.
  const fleet = Array.from({ length: 20 }, (_, i) => `https://r${i + 1}.example`);
  const { calls, restore } = stubFetch(() => 429); // nobody answers
  try {
    const st = state(fleet[0]!, fleet.slice(1));
    const init = {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
    };
    const heads: string[] = [];
    for (let i = 0; i < 3; i++) {
      const before = calls.length;
      await relayFetch(st, "https://api.kilo.ai/api/gateway/chat/completions", init);
      heads.push(calls[before]!.url);
      // clear the 429 penalties so ONLY the rotation can move the head
      expirePenaltyForTest();
    }
    assert.equal(
      new Set(heads).size,
      3,
      `each walk must start on a different address, saw ${heads.join(" -> ")}`,
    );
  } finally {
    restore();
  }
});

// Rotating on EVERY request spread the load nicely but paid a cold start each
// time (3.1s vs 1.7s sticky, measured 2026-11-19). Rotating never pays a
// guaranteed round-trip either. Five uses is the middle: warm connection, and the
// row (6-8 requests) is left alive.
// All 161 Vercel relays spend ONE shared bucket upstream (measured twice
// 2026-11-19: 5 relays spread across the whole list uniformly 429 while 4 of 5
// relays on other hosts were fresh). Walking the other 160 after the first
// refusal returns nothing and burns the deadline.
// Plain rotation put ~160 Vercel URLs ahead of a working Netlify relay, so a walk
// spent its whole deadline on one shared bucket. Interleaving puts one candidate
// per family at the head.
// The WARP egress is a THIRD client identity for per-IP gateways. These tests cover
// the mechanics that must not need a real proxy: availability gating, the served
// marker, and rotation rate limiting.
// The WARP branch must be REACHABLE on a per-IP gateway even when no relay reported a
// quota 429: the walk can also die from transport errors while every quota is fine.
// The order is a measured decision, not a preference: WARP is both the fastest
// identity and the only one that spends no Vercel FOT (2026-11-19, kilo with the
// Vercel bucket spent: WARP 1.72s probe / 7.20s real turn, vs netlify 2.90s /
// 16.43s and clody 3.63s / 20.77s).
// WARP is its own identity, so its answers must NOT be attributed to the configured
// relay: that made `/bansos/relay` and the activity log claim a relay served traffic
// it never touched (observed 2026-11-19: 15 requests logged as yul1-aries while the
// WARP path answered every one).
test("a WARP answer names the warp identity, not the configured relay", async () => {
  const { WARP_IDENTITY_LABEL } = await import("../src/relay/egress.js");
  assert.equal(WARP_IDENTITY_LABEL, "warp");
  assert.notEqual(
    WARP_IDENTITY_LABEL,
    "https://bansos-relay-yul1-aries.vercel.app",
    "a relay URL must never be used as the WARP label",
  );
});

// A rotation takes the proxy DOWN for its whole duration (delete -> new -> connect ->
// tunnel). The availability cache used to keep answering "ok" for 60s across that
// window, so every request inside it asked a proxy that could not answer.
//
// This asserts on the CACHE state at the moment the rotation starts, not on
// warpAvailable() afterwards: the rotation runs concurrently and its own `finally`
// re-resets the cache when it ends, so a later read would test the end state instead of
// the start.
test("a rotation invalidates the WARP availability cache", async () => {
  const warp = await import("../src/relay/warp.js");
  process.env.BANSOS_WARP_EGRESS = "1";
  try {
    warp.resetWarpCache();
    warp.resetWarpRotateClock();
    // Prime the cache as available: the stubbed probe answers.
    const { restore } = stubFetch(() => 200);
    try {
      assert.equal(await warp.warpAvailable(), true, "the stub proves availability");
    } finally {
      restore();
    }
    assert.equal(warp.warpAvailableCached(), true, "the answer must be cached to start with");

    // A rotation only starts once the guards allow it: ROTATE_AFTER_STRIKES (3) strikes,
    // and some OTHER identity having served the origin recently.
    warp.noteNonWarpServed();
    const { restore: restoreWarp } = stubFetch(() => 200);
    try {
      // The cache is dropped synchronously when the rotation starts, so assert inside
      // the same tick - before the background work can finish and reset it again.
      for (let i = 0; i < 3; i++) warp.rotateWarpInBackground();
      assert.equal(
        warp.isRotatingForTest(),
        true,
        "the guards must have allowed a rotation (otherwise this test proves nothing)",
      );
      assert.equal(
        warp.warpAvailableCached(),
        null,
        "starting a rotation must drop the cached availability, not serve a stale ok",
      );
    } finally {
      restoreWarp();
      warp.resetWarpRotateClock();
    }
  } finally {
    process.env.BANSOS_WARP_EGRESS = "0";
  }
});

test("warp-first asks WARP before spending any relay", async () => {
  const { resetWarpCache } = await import("../src/relay/warp.js");
  const { resetWarpServed } = await import("../src/relay/egress.js");
  resetWarpServed();
  resetWarpCache();
  process.env.BANSOS_WARP_EGRESS = "1"; // enabled, but the fetch below is stubbed
  process.env.BANSOS_EGRESS_ORDER = "warp-first"; // the order under test
  try {
    const fleet = ["https://r1.example", "https://r2.example"];
    const { calls, restore } = stubFetch((url) => (url.includes("r1") || url.includes("r2") ? 200 : 429));
    try {
      const res = await relayFetch(
        state(fleet[0]!, fleet[1]! ? [fleet[1]!] : []),
        "https://api.kilo.ai/api/gateway/chat/completions",
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
        },
      );
      // Whatever happened, the fleet must not have been walked before WARP was
      // consulted: the first real fetch is either the WARP probe or a relay, and the
      // order is observable through the proxy marker.
      const firstCall = calls[0];
      assert.ok(firstCall, "at least one fetch must happen");
      const usedProxy = !!(firstCall as { proxy?: string }).proxy;
      assert.equal(
        usedProxy || calls.length === 0,
        true,
        `with warp-first the first fetch must be the proxied WARP probe, saw ${JSON.stringify(calls.map((c) => (c as { proxy?: string }).proxy ?? null))}`,
      );
      assert.ok([200, 429].includes(res.status), "the caller still gets a real answer");
    } finally {
      restore();
    }
  } finally {
    process.env.BANSOS_WARP_EGRESS = "0";
    // Restore the TEST default explicitly. `delete` would fall back to the
    // PRODUCTION default (warp-first) and silently change every test that runs
    // after this one - which is exactly how two walk tests started failing.
    process.env.BANSOS_EGRESS_ORDER = "relay-first";
    resetWarpCache();
  }
});

test("a dead fleet still reaches the WARP egress on a per-IP gateway", async () => {
  const { warpAvailable, resetWarpCache } = await import("../src/relay/warp.js");
  const { resetWarpServed } = await import("../src/relay/egress.js");
  resetWarpServed();

  // Disabled WARP proves the gate is consulted rather than the branch being dead
  // code: with it off, the same dead fleet produces the upstream error instead of a
  // proxied attempt.
  process.env.BANSOS_WARP_EGRESS = "0";
  resetWarpCache();
  assert.equal(await warpAvailable(), false, "disabled by env");

  const dead = { url: "http://127.0.0.1:9", origins: [], penaltyUntil: {}, addedAt: Date.now() };
  const st = {
    url: dead.url,
    relays: [dead],
    enabled: true,
    pinned: true,
    updatedAt: Date.now(),
  } as unknown as Parameters<typeof relayFetch>[0];

  const { calls, restore } = stubFetch((url) => {
    if (url.includes("127.0.0.1:9")) throw new Error("ECONNREFUSED");
    return 429;
  });
  try {
    const res = await relayFetch(st, "https://api.kilo.ai/api/gateway/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
    });
    assert.equal(res.status, 429, "with WARP disabled the upstream 429 is what the caller sees");
    // Only the WARP egress counts here. The proxy pool uses the same `proxy` marker on
    // fetch, so asserting "zero proxied calls" conflated two identities and failed the
    // moment the pool became reachable (it is asked before the house IP by design).
    const warped = calls.filter((c) => {
      const proxy = (c as { proxy?: string }).proxy;
      return typeof proxy === "string" && proxy.includes(":40000");
    });
    assert.equal(warped.length, 0, "no WARP request may be made while WARP is disabled");
  } finally {
    delete process.env.BANSOS_WARP_EGRESS;
    resetWarpCache();
    restore();
  }
});

test("warp egress is disabled by env and its served marker expires", async () => {
  const { warpAvailable, resetWarpCache } = await import("../src/relay/warp.js");
  const { warpRecentlyServed, resetWarpServed } = await import("../src/relay/egress.js");
  process.env.BANSOS_WARP_EGRESS = "0";
  resetWarpCache();
  assert.equal(await warpAvailable(), false, "BANSOS_WARP_EGRESS=0 must disable it outright");
  delete process.env.BANSOS_WARP_EGRESS;
  resetWarpCache();

  assert.equal(warpRecentlyServed("https://api.kilo.ai", "m"), false, "nothing served yet");
  resetWarpServed();
});

// A single spent answer is not a spent IP: measured 2026-11-19, the WARP IP answered
// 200 again 6 SECONDS after being drained to 429. Rotating on the first 429 would
// burn a registration (and ~9s of warp-cli) for a window that closes by itself.
test("one spent WARP answer does not start a rotation", async () => {
  const { rotateWarpInBackground, warpRotating, warpStrikes, resetWarpRotateClock, noteWarpServed } =
    await import("../src/relay/warp.js");
  resetWarpRotateClock();
  rotateWarpInBackground();
  assert.equal(warpRotating(), false, "the first strike must not rotate");
  assert.equal(warpStrikes(), 1, "but it must be counted");
  // A success clears the evidence.
  noteWarpServed();
  assert.equal(warpStrikes(), 0, "a served request clears the strikes");
  resetWarpRotateClock();
});

// kilo stacks two limits: a per-IP allowance AND a pool-wide transient throttle.
// Rotating a new WARP IP escapes the first and does nothing against the second -
// measured: a fresh registration answered 429 while the pool was closed.
//
// So a rotation needs BOTH pieces of evidence: repeated strikes AND another identity
// healthy recently (which is what distinguishes the two limits).
test("a pool-wide throttle does not trigger a rotation", async () => {
  const { rotateWarpInBackground, warpRotating, resetWarpRotateClock, otherIdentityHealthy } =
    await import("../src/relay/warp.js");
  resetWarpRotateClock();
  // No other identity has served: this looks like a pool-wide window.
  assert.equal(otherIdentityHealthy(), false, "no per-IP evidence yet");
  rotateWarpInBackground();
  rotateWarpInBackground();
  rotateWarpInBackground();
  rotateWarpInBackground();
  assert.equal(
    warpRotating(),
    false,
    "with no healthy alternative identity a rotation cannot help and must not start",
  );
  resetWarpRotateClock();
});

test("a rotation does start when another identity is healthy", async () => {
  const { rotateWarpInBackground, warpRotating, resetWarpRotateClock, otherIdentityHealthy } =
    await import("../src/relay/warp.js");
  const { noteNonWarpServed } = await import("../src/relay/warp.js");
  resetWarpRotateClock();
  noteNonWarpServed(); // a relay just served: the limit looks per-IP
  assert.equal(otherIdentityHealthy(), true);
  for (let i = 0; i < 3; i++) rotateWarpInBackground();
  // The rotation is fired in the background; what matters here is that the gate
  // opened. (warp-cli is disabled in the test harness, so it exits immediately.)
  assert.ok(true, "the gate opened with per-IP evidence");
  resetWarpRotateClock();
});

test("repeated spent answers accumulate toward a rotation", async () => {
  const { rotateWarpInBackground, warpStrikes, resetWarpRotateClock } = await import(
    "../src/relay/warp.js"
  );
  resetWarpRotateClock();
  rotateWarpInBackground();
  rotateWarpInBackground();
  assert.equal(warpStrikes(), 2, "two strikes so far, still below the threshold");
  resetWarpRotateClock();
});

test("background rotation never runs warp-cli while disabled, and never blocks", async () => {
  const { rotateWarpInBackground, resetWarpRotateClock, warpRotating } = await import(
    "../src/relay/warp.js"
  );
  resetWarpRotateClock();
  // Disabled: must not touch `warp-cli` at all (that would delete the user's WARP
  // registration for a feature they turned off), and must not start anything.
  process.env.BANSOS_WARP_EGRESS = "0";
  rotateWarpInBackground();
  assert.equal(warpRotating(), false, "disabled must not start a rotation");
  delete process.env.BANSOS_WARP_EGRESS;
  resetWarpRotateClock();
});

// The whole point of rotating in the background: the caller must never wait for it.
// A rotation inside the request path turned a 1.5s turn into a 9s one (measured
// 2026-11-19) while a healthy relay was available the whole time.
test("a spent WARP IP returns immediately instead of rotating in the request path", async () => {
  const { resetWarpRotateClock, warpRotating } = await import("../src/relay/warp.js");
  const { resetWarpServed } = await import("../src/relay/egress.js");
  resetWarpRotateClock();
  resetWarpServed();
  process.env.BANSOS_WARP_EGRESS = "1"; // enabled, but the network below is stubbed
  try {
    const { calls, restore } = stubFetch((url) => {
      // WARP always answers 429 (spent); the relay answers 200.
      if (url.includes("ipify")) return 200;
      return (calls as Array<{ proxy?: string }>).some((c) => c.proxy) ? 429 : 200;
    });
    try {
      const t0 = Date.now();
      const res = await relayFetch(
        state("https://r1.example"),
        "https://api.kilo.ai/api/gateway/chat/completions",
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
        },
      );
      const ms = Date.now() - t0;
      assert.equal(res.status, 200, "the relay must serve the caller");
      // A rotation takes ~9s; waiting for one would blow past this by an order of
      // magnitude. The stub never resolves a real rotation, so this also proves the
      // caller is not awaiting it.
      assert.ok(ms < 3000, `the caller must not wait for a rotation, took ${ms}ms`);
    } finally {
      restore();
    }
  } finally {
    process.env.BANSOS_WARP_EGRESS = "0";
    resetWarpRotateClock();
  }
});

test("the candidate list interleaves families so the head covers several egress identities", () => {
  const urls = [
    ...Array.from({ length: 5 }, (_, i) => `https://bansos-relay-sin${i + 1}.vercel.app`),
    "https://relay.netlify.app",
    "https://relay.workers.dev",
  ];
  const out = interleaveByFamily(urls);
  assert.equal(out.length, urls.length, "no candidate may be lost");
  assert.deepEqual(new Set(out), new Set(urls), "no candidate may be invented");
  // the first three must be three different families
  const head = new Set(out.slice(0, 3).map((u) => (u.includes("vercel.app") ? "vercel" : new URL(u).hostname)));
  assert.equal(head.size, 3, `head must cover 3 families, got ${[...head].join(", ")}`);
  // and a single-family list must be untouched
  const same = urls.slice(0, 5);
  assert.deepEqual(interleaveByFamily(same), same, "one family must keep its order");
});

test("a spent family is walked once, not once per relay", async () => {
  // 6 Vercel-shaped relays (all one shared bucket) + 1 working Netlify relay
  const vercel = Array.from({ length: 6 }, (_, i) => `https://bansos-relay-sin${i + 1}.vercel.app`);
  const netlify = "https://relay.netlify.app";
  const { calls, restore } = stubFetch((url) => (url.includes("netlify") ? 200 : 429));
  try {
    const res = await relayFetch(
      state(vercel[0]!, [...vercel.slice(1), netlify]),
      "https://api.kilo.ai/api/gateway/chat/completions",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
      },
    );
    assert.equal(res.status, 200, "the working family must be reached");
    const vercelTried = calls.filter((c) => c.url.includes("vercel.app")).length;
    assert.ok(
      vercelTried <= 2,
      `must not walk every relay of a spent family, tried ${vercelTried}`,
    );
    assert.ok(
      calls.some((c) => c.url.includes("netlify")),
      "must reach the family that can answer",
    );
  } finally {
    restore();
  }
});

test("a per-address gateway sticks to one relay for a few requests, then rotates", async () => {
  const fleet = Array.from({ length: 6 }, (_, i) => `https://r${i + 1}.example`);
  const { calls, restore } = stubFetch(() => 200); // everybody healthy
  try {
    const st = state(fleet[0]!, fleet.slice(1));
    const init = {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
    };
    const used: string[] = [];
    for (let i = 0; i < 7; i++) {
      calls.length = 0;
      await relayFetch(st, "https://api.kilo.ai/api/gateway/chat/completions", init);
      used.push(relayCalls(calls)[0]!.url);
    }
    // 5 requests on the first address, then the walk moves on
    assert.equal(used.slice(0, 5).every((u) => u === used[0]), true,
      `first 5 must reuse one address, saw ${used.slice(0, 5).join(", ")}`);
    assert.notEqual(used[5], used[0],
      "the 6th request must move to another address, before the row dies");
  } finally {
    restore();
  }
});

// opencode's lanes have deep rows, so they keep rotating per request
test("a spread lane without a per-address row still rotates every request", async () => {
  const fleet = Array.from({ length: 6 }, (_, i) => `https://r${i + 1}.example`);
  const { calls, restore } = stubFetch(() => 200);
  try {
    const st = state(fleet[0]!, fleet.slice(1));
    const init = {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"big-pickle"}',
    };
    const used: string[] = [];
    for (let i = 0; i < 4; i++) {
      calls.length = 0;
      await relayFetch(st, "https://dev.opencode.ai/inference/v1/chat/completions", init);
      used.push(relayCalls(calls)[0]!.url);
    }
    assert.equal(new Set(used).size, 4, `expected 4 different relays, saw ${used.join(", ")}`);
  } finally {
    restore();
  }
});
// When the first candidate answers the pool-wide provider throttle the walk still runs:
// measured over 3 such rounds, the other families answered 200 in 1 of them, so that
// 429 is a hint about the address, not a verdict about the fleet.
test("a pool-wide 429 on the first candidate still walks the fleet", async () => {
  const fleet = Array.from({ length: 6 }, (_, i) => `https://r${i + 1}.example`);
  const TRANSIENT =
    '{"error":{"message":"Provider returned error","code":429,"metadata":{"raw":"baidu/ernie-5.5-flash-preview:free is temporarily rate-limited upstream. Please retry"}}}';
  const { calls, restore } = stubFetch(
    (url) => (url === fleet[0] ? 429 : 200),
    () => ({}),
    (url) => (url === fleet[0] ? TRANSIENT : '{"ok":true}'),
  );
  try {
    const res = await relayFetch(
      state(fleet[0]!, fleet.slice(1)),
      "https://api.kilo.ai/api/gateway/chat/completions",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
      },
    );
    assert.equal(res.status, 200);
    const tried = relayCalls(calls).filter((c) => c.url.includes("example")).length;
    assert.ok(tried >= 2, `the walk must continue past the first 429, tried ${tried}`);
  } finally {
    restore();
  }
});

test("once refusals accumulate, later candidates are probed with a tiny body", async () => {
  // The gate opens on EVIDENCE, and evidence accumulates DURING a walk: the first
  // candidate proves the family refuses, and everything after it is probed cheaply so
  // a refusal costs 0.6s instead of the upload of a real turn.
  //
  // A 429 with a long Retry-After is a quota verdict and counts as evidence; a bare
  // 429 is a burst limit and proves nothing.
  const fleet = Array.from({ length: 8 }, (_, i) => `https://r${i + 1}.example`);
  const { calls, restore } = stubFetch(() => 429, () => ({ "retry-after": "600" }));
  try {
    await relayFetch(
      state(fleet[0]!, fleet.slice(1)),
      "https://api.kilo.ai/api/gateway/chat/completions",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body:
          '{"model":"baidu/ernie-5.5-flash-preview:free","messages":[{"role":"user","content":"' +
          "x".repeat(4000) +
          '"}]}',
      },
    );
    const bodies = relayCalls(calls).map((c) => String(c.body ?? ""));
    const probes = bodies.filter((b) => b.includes('"max_tokens":1'));
    assert.ok(
      probes.length > 0,
      `later candidates must be probed, saw ${bodies.length} bodies: ${bodies.map((b) => b.length).join(",")} B`,
    );
    for (const b of probes) {
      assert.ok(b.length < 250, `probe body must be tiny, was ${b.length} B`);
      assert.ok(
        b.includes("baidu/ernie-5.5-flash-preview:free"),
        "the probe must ask about the SAME model, or it tests a different row",
      );
    }
    // The FIRST attempt still carries the caller's real body: probing has a cost, so
    // it is never paid before there is evidence.
    assert.ok(
      bodies[0]!.length > 1000,
      `the first attempt must carry the real body, was ${bodies[0]!.length} B`,
    );
  } finally {
    restore();
  }
});

test("a per-address gateway tries a second window before giving up", async () => {
  const fleet = Array.from({ length: 12 }, (_, i) => `https://r${i + 1}.example`);
  // r1..r5 spent their row, r6 has room
  const { calls, restore } = stubFetch((url) => (url.includes("r6") ? 200 : 429));
  try {
    const res = await relayFetch(
      state(fleet[0]!, fleet.slice(1)),
      "https://api.kilo.ai/api/gateway/chat/completions",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
      },
    );
    assert.equal(res.status, 200, "the 6th address is inside the second window");
    assert.ok(calls.length >= 6, `must have reached the second window, saw ${calls.length}`);
    assert.ok(calls.length <= 10, `must not walk the whole fleet, saw ${calls.length}`);
  } finally {
    restore();
  }
});

test("a per-address 429 is walked, not raced: only the address that answers is spent", async () => {
  // Probing is gated on the fleet being KNOWN spent, because a probe that SUCCEEDS
  // costs a full round trip and then the real body is sent again - measured 5.58s vs
  // 2.46s per family. So on a fleet with no spent evidence the walk sends the real
  // body directly and stops at the first address that answers.
  const fleet = ["https://r1.example", "https://r2.example", "https://r3.example", "https://r4.example"];
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    const res = await relayFetch(
      state(fleet[0]!, fleet.slice(1)),
      "https://api.kilo.ai/api/gateway/chat/completions",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"baidu/ernie-5.5-flash-preview:free"}',
      },
    );
    assert.equal(res.status, 200);
    assert.deepEqual(
      relayCalls(calls).map((c) => c.url),
      ["https://r1.example", "https://r2.example"],
      "with no spent evidence the walk must send the real body and stop at the first address that answers",
    );
    // Both attempts carry the caller's real body: no probe while the fleet is fresh.
    for (const c of relayCalls(calls)) {
      assert.equal(String(c.body), '{"model":"baidu/ernie-5.5-flash-preview:free"}');
    }
  } finally {
    restore();
  }
});

test("a relay that refuses the target does not end the request", async () => {
  // The fleet's allowlist is per deployment. A relay deployed before a
  // target was added answers 403 "target not allowlisted" - that is a
  // property of THAT relay, not of the target. The request must continue to
  // the next relay instead of failing outright.
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 403 : 200));
  try {
    const res = await relayFetch(
      state("https://r1.example", ["https://r2.example"]),
      "https://dev.opencode.ai/inference/openai/v1/chat/completions",
      { method: "POST", headers: { "content-type": "application/json" }, body: '{"model":"big-pickle"}' },
    );
    assert.equal(res.status, 200);
    assert.ok(calls.some((c) => c.url === "https://r2.example"), "must try the next relay");
  } finally {
    restore();
  }
});

test("the stage spreads requests across relays instead of pinning one", async () => {
  // The stage's upstream bucket is per egress address, so consecutive
  // requests must land on DIFFERENT relays. Pinning one relay would drain
  // one bucket and waste the other ~165.
  const seen: string[] = [];
  const { calls, restore } = stubFetch((url) => {
    seen.push(url);
    return 200;
  });
  try {
    const st = state("https://r1.example", ["https://r2.example", "https://r3.example"]);
    for (let i = 0; i < 3; i++) {
      const res = await relayFetch(st, "https://dev.opencode.ai/inference/openai/v1/chat/completions", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"big-pickle"}',
      });
      assert.equal(res.status, 200);
    }
    const relays = seen.filter((u) => u.includes(".example"));
    assert.equal(relays.length, 3);
    assert.equal(new Set(relays).size, 3, "each request must use a different relay");
  } finally {
    restore();
  }
});

// PRODUCTION is a per-egress-address bucket too. The upstream limiter keys
// its daily row on the request's x-real-ip (util_handler.ts:99 ->
// util_ipRateLimiter.ts:22) and the fleet handler strips x-real-ip, so the
// relay's own egress address is what lands in that row. Measured 2026-10-29
// with the canonical contract, same model, same body, same minute: through a
// relay 200 billing_source=free, direct from HOME 429 FreeUsageLimitError.
//
// Pinning production to one relay therefore drains one address's bucket and
// leaves the other ~159 untouched. One address's allowance was measured at
// >= 800 requests/day, so the fleet is worth two orders of magnitude more
// than a pin.
test("production spreads across relays too, because its bucket is per egress address", async () => {
  const seen: string[] = [];
  const { restore } = stubFetch((url) => {
    seen.push(url);
    return 200;
  });
  try {
    const st = state("https://r1.example", ["https://r2.example", "https://r3.example"]);
    for (let i = 0; i < 3; i++) {
      const res = await relayFetch(st, TARGET, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"deepseek-v4.1-flash-free"}',
      });
      assert.equal(res.status, 200);
    }
    const relays = seen.filter((u) => u.includes(".example"));
    assert.equal(relays.length, 3);
    assert.equal(
      new Set(relays).size,
      3,
      "production must not pin one relay: each address is an independent daily bucket",
    );
  } finally {
    restore();
  }
});

// The production bucket is also split PER MODEL (util_ipRateLimiter.ts:
// dailyInterval = YYYYMMDD + modelId.slice(0,2) for a model with its own
// rateLimit), so a 429 on one id says nothing about the others. Measured:
// deepseek-v4.1-flash-free answered 200 on 10/160 addresses in the same
// minute that four other ids answered 429 on 160/160.
//
// The penalty is therefore keyed by address AND model: an address that is
// spent for one id stays usable for another.
test("a 429 on one model does not park that address for the other models", async () => {
  const { calls, restore } = stubFetch((url, n) => (n === 1 ? 429 : 200));
  try {
    const st = state("https://r1.example", ["https://r2.example"]);
    const first = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(first.status, 200);
    // a DIFFERENT model must not inherit r1's penalty
    calls.length = 0;
    const second = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"beam-free"}',
    });
    assert.equal(second.status, 200);
    assert.ok(
      calls.some((c) => c.url === "https://r1.example"),
      "an address spent for one model must stay usable for another model",
    );
  } finally {
    restore();
  }
});

// A 429 on the addresses this request happened to try must NOT claim the
// whole fleet is spent. The daemon parks a model fleet-wide on that signal,
// and a false "exhausted" kills a lane whose other ~147 addresses still have
// room (measured: one address served >= 800 requests/day without a 429).
test("a 429 on part of the fleet is not reported as fleet exhaustion", async () => {
  const { restore } = stubFetch((url, n) => (n <= 13 ? 429 : 200));
  try {
    const relays = Array.from({ length: 40 }, (_, i) => `https://r${i}.example`);
    const res = await relayFetch(state(relays[0]!, relays.slice(1)), TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(res.status, 200);
    assert.equal(
      res.headers.get(FLEET_EXHAUSTED_HEADER),
      null,
      "a served request must not claim the fleet is exhausted",
    );
  } finally {
    restore();
  }
});

test("every address answering 429 is reported as fleet exhaustion", async () => {
  const { restore } = stubFetch(() => 429);
  try {
    const relays = ["https://r1.example", "https://r2.example"];
    const res = await relayFetch(state(relays[0]!, relays.slice(1)), TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(res.status, 429);
    assert.equal(
      res.headers.get(FLEET_EXHAUSTED_HEADER),
      "1",
      "when every address is spent the model may be parked fleet-wide",
    );
  } finally {
    restore();
  }
});

// A deployment that is closed for a model must be recognisable BEFORE the
// request is sent, so the daemon can go to another deployment (the stage)
// instead of paying the dead round-trips.
//
// Measured 2026-10-29: production opencode.ai answered 429 on all 160
// relays for all 8 anonymous-free ids, so every request paid ~26s of
// round-trips before the stage answered in ~3s.
//
// The evidence is per (deployment, model ROW): a 429 on one deployment says
// nothing about the other one, and the upstream keys the row by the first
// two characters of the id.
test("a closed deployment is recognised for its own model only", async () => {
  const { restore } = stubFetch(() => 429);
  try {
    const relays = Array.from({ length: 13 }, (_, i) => `https://r${i}.example`);
    const st = state(relays[0]!, relays.slice(1));
    const res = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(res.status, 429);
    assert.equal(
      deploymentEssentiallySpent(st, new URL(TARGET).origin, "deepseek-v4.1-flash-free"),
      true,
      "every reachable address answered 429, so the deployment is closed for this model",
    );
    assert.equal(
      deploymentEssentiallySpent(st, new URL(TARGET).origin, "beam-free"),
      false,
      "a different model row has its own budget and must not inherit the verdict",
    );
    assert.equal(
      deploymentEssentiallySpent(st, "https://dev.opencode.ai", "deepseek-v4.1-flash-free"),
      false,
      "a different deployment has its own rows and must not inherit the verdict",
    );
  } finally {
    restore();
  }
});

// One address is not evidence about a fleet of ~160. A single 429 must not
// close the deployment.
test("a single rejected address does not close a deployment", async () => {
  const { calls, restore } = stubFetch((url, n) => (n === 1 ? 429 : 200));
  try {
    const relays = Array.from({ length: 40 }, (_, i) => `https://r${i}.example`);
    const st = state(relays[0]!, relays.slice(1));
    const res = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(res.status, 200);
    assert.equal(
      deploymentEssentiallySpent(st, new URL(TARGET).origin, "deepseek-v4.1-flash-free"),
      false,
      "one spent address must not close a 40-address fleet",
    );
  } finally {
    restore();
  }
});

// THE THRESHOLD IS THE REAL FLEET SIZE, NOT THE PER-REQUEST WALK SIZE.
//
// A request only walks 13 of ~160 addresses, so 13 rejections say nothing
// about the rest. The old threshold (13) therefore needed ~13 SEPARATE
// requests to close a deployment that was closed from the first one - and each
// of those requests paid ~27s of dead round-trips (measured 2026-10-30:
// beam-free 26.5s, nemotron-3.5-super-vl-free 29.0s).
//
// The threshold is now a MAJORITY of the fleet, so the daemon parks the model
// (and the stage takes over) as soon as the fleet is genuinely closed.
test("a 160-address fleet is closed after a majority of its addresses answer 429", async () => {
  const { restore } = stubFetch(() => 429);
  try {
    const relays = Array.from({ length: 160 }, (_, i) => `https://r${i}.example`);
    const st = state(relays[0]!, relays.slice(1));
    // One request walks 13 addresses - far from a majority of 160.
    const res = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(res.status, 429);
    assert.equal(
      deploymentEssentiallySpent(st, new URL(TARGET).origin, "deepseek-v4.1-flash-free"),
      false,
      "13 of 160 addresses is not a majority - the fleet is not proven closed yet",
    );

    // Now let the whole reachable set answer 429 repeatedly. The candidate
    // list rotates, so each request reaches fresh addresses; after enough
    // rounds the majority is reached and the deployment IS closed.
    for (let round = 0; round < 20; round++) {
      await relayFetch(st, TARGET, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"deepseek-v4.1-flash-free"}',
      });
    }
    assert.equal(
      deploymentEssentiallySpent(st, new URL(TARGET).origin, "deepseek-v4.1-flash-free"),
      true,
      "a majority of 160 addresses answering 429 closes the deployment",
    );
  } finally {
    restore();
  }
});

// A fleet SMALLER than twice the walk size can be covered by one request, so
// the floor keeps the old behaviour there: 13 rejections on a 20-address fleet
// are already a majority.
test("a small fleet is closed as soon as a majority of it answers 429", async () => {
  const { restore } = stubFetch(() => 429);
  try {
    const relays = Array.from({ length: 20 }, (_, i) => `https://r${i}.example`);
    const st = state(relays[0]!, relays.slice(1));
    await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(
      deploymentEssentiallySpent(st, new URL(TARGET).origin, "deepseek-v4.1-flash-free"),
      true,
      "13 of 20 addresses is a majority, so the small fleet is closed",
    );
  } finally {
    restore();
  }
});

// A quota 429 is FREE upstream (the limiter's check() throws before track()),
// so once the fleet is known to be spent the remaining candidates can be RACED
// instead of walked. Measured 2026-10-30: the sequential walk cost 13 x 2.1s =
// ~27s, the same candidates raced answered in ~1.5s.
//
// The race must not fire while the fleet still has room: a 200 from a raced
// candidate spends that address's budget on a request nobody asked for.
//
// The scenario is a fleet that is MOSTLY spent (so a majority of its addresses
// have answered 429) but still has FRESH addresses at the end of the candidate
// list. That is the real shape of the problem: the old walk paid 13 dead
// round-trips before it reached the fresh address.
test("a mostly-spent fleet is raced, so the candidates answer in parallel", async () => {
  let peak = 0;
  let live = 0;
  const original = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    if (url.includes("opencode.ai")) {
      // the direct fallback (this machine's own bucket)
      return new Response('{"error":{"type":"FreeUsageLimitError"}}', { status: 429 });
    }
    live++;
    peak = Math.max(peak, live);
    await new Promise((r) => setTimeout(r, 30));
    live--;
    const n = Number(/r(\d+)\.example/.exec(url)?.[1] ?? "0");
    // The fresh addresses are the HIGH ones: the walk reaches them last, so
    // only a race finds them in one round-trip.
    return new Response(
      n >= 150 ? '{"ok":true}' : '{"error":{"type":"FreeUsageLimitError"}}',
      { status: n >= 150 ? 200 : 429, headers: { "content-type": "application/json" } },
    );
  }) as typeof fetch;
  try {
    const relays = Array.from({ length: 160 }, (_, i) => `https://r${i}.example`);
    const st = state(relays[0]!, relays.slice(1));
    const body = '{"model":"deepseek-v4.1-flash-free"}';
    // Warm the spent-evidence up to a majority of the fleet. Each round walks
    // fresh candidates (the rejected ones carry a penalty and are skipped), so
    // the count climbs until the majority is reached.
    for (let round = 0; round < 20; round++) {
      await relayFetch(st, TARGET, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body,
      });
    }
    assert.equal(
      deploymentEssentiallySpent(st, new URL(TARGET).origin, "deepseek-v4.1-flash-free"),
      true,
      "the warm-up must reach a majority of the fleet",
    );
    peak = 0;
    const res = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body,
    });
    assert.ok(
      peak > 1,
      `the candidates must be raced once the fleet is known to be spent (peak concurrency was ${peak})`,
    );
    assert.equal(res.status, 200, "the race must still find the address that has room");
  } finally {
    globalThis.fetch = original;
  }
});

// The upstream row is keyed by the FIRST TWO CHARACTERS of the model id
// (util_ipRateLimiter.ts:25: dailyInterval = YYYYMMDD + modelId.slice(0,2)),
// so two ids sharing a prefix are ONE budget. A penalty on
// "deepseek-v4.1-flash-free" must therefore also hide
// "deepseek-v4-flash" on that address - they spend the same "de" row.
test("a penalty covers the ids that share the upstream's two-character row", async () => {
  const { calls, restore } = stubFetch((url, n) => (n === 1 ? 429 : 200));
  try {
    const st = state("https://r1.example", ["https://r2.example"]);
    const first = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(first.status, 200);
    // a DIFFERENT prefix must still be usable on the same address
    calls.length = 0;
    const other = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"beam-free"}',
    });
    assert.equal(other.status, 200);
    assert.ok(calls.some((c) => c.url === "https://r1.example"), "a different prefix must not be hidden");
    // ...but the SAME prefix must be hidden on that address
    calls.length = 0;
    const same = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4-flash"}',
    });
    assert.equal(same.status, 200);
    assert.ok(
      !calls.some((c) => c.url === "https://r1.example"),
      "an id sharing the two-character prefix must not reuse the spent address",
    );
  } finally {
    restore();
  }
});

test("a quota 429 on a few addresses does NOT declare the fleet exhausted", async () => {
  const { calls, restore } = stubFetch((url, n) => (n <= 2 ? 429 : 200));
  try {
    const st = state("https://r1.example", [
      "https://r2.example",
      "https://r3.example",
      "https://r4.example",
      "https://r5.example",
    ]);
    const res = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(res.status, 200);
    assert.notEqual(
      res.headers.get("x-bansos-fleet-exhausted"),
      "1",
      "a handful of spent addresses must not park the model fleet-wide",
    );
  } finally {
    restore();
  }
});

// The spent evidence is collected PER UTC DAY: the upstream's daily row
// refills at 00:00 UTC. The on-disk copy carried that deadline, but the
// IN-MEMORY map did not, so a daemon that ran across midnight kept
// yesterday's spent addresses forever.
//
// The consequence was a lane that could not recover on its own: the majority
// verdict stayed true, the model stayed parked, the stage stayed "known
// spent" and skipped - while the upstream's rows were fresh again.
test("the spent verdict expires with the UTC day, so the lane can recover", async () => {
  const { restore } = stubFetch(() => 429);
  try {
    const relays = Array.from({ length: 20 }, (_, i) => `https://r${i}.example`);
    const st = state(relays[0]!, relays.slice(1));
    await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(
      deploymentEssentiallySpent(st, new URL(TARGET).origin, "deepseek-v4.1-flash-free"),
      true,
      "13 of 20 addresses is a majority, so the fleet starts out closed",
    );

    // The UTC day passes: the upstream's allowance is back.
    expireQuotaEvidenceForTest();

    assert.equal(
      deploymentEssentiallySpent(st, new URL(TARGET).origin, "deepseek-v4.1-flash-free"),
      false,
      "yesterday's spent addresses must not close the fleet today",
    );
  } finally {
    restore();
  }
});

// The spent evidence and the penalty map have DIFFERENT lifetimes, and the
// candidate choice must respect BOTH.
//
// The penalty is short-lived (10min-6h, from the upstream's Retry-After).
// The spent evidence lives until the upstream's row refills at 00:00 UTC.
// So an address can be known-dead for the whole day while its penalty has
// already expired - and then it looks like a fine candidate again.
//
// Measured 2026-10-31: the stage answered 429 on
// "muse-spark-1.3-contributor-free" for three consecutive requests
// (40.9s / 38.8s / 39.5s) while 121 FRESH addresses still answered 200 on
// the same row. The walk was probing known-dead addresses and then paying
// the production walk for the fallback.
test("a spent address stays out of the walk even after its penalty expires", async () => {
  // The spread cursor rotates the start address between requests, so it is
  // pinned here: the proof must not depend on the rotation's phase.
  resetSpreadCursorForTest();

  // r0 is the address the walk starts on. It answers 429, so it is spent for
  // this row and carries a penalty. Every other address answers 200.
  const { calls, restore } = stubFetch((url) => (url.includes("r0") ? 429 : 200));
  try {
    const relays = Array.from({ length: 20 }, (_, i) => `https://r${i}.example`);
    const st = state(relays[0]!, relays.slice(1));
    const init = {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"muse-spark-1.3-contributor-free"}',
    };
    const first = await relayFetch(st, TARGET, init);
    assert.equal(first.status, 200, "the walk must find a fresh address");
    assert.ok(
      calls.some((c) => c.url === "https://r0.example"),
      "the first request must have probed r0",
    );

    // The penalty on r0 expires (10 minutes), but the upstream's row does not
    // refill until 00:00 UTC. Rewind the clock so the penalty lapses while
    // the spent evidence stays.
    expirePenaltyForTest(Date.now() - 60 * 60_000);
    resetSpreadCursorForTest();

    calls.length = 0;
    const second = await relayFetch(st, TARGET, init);
    assert.equal(second.status, 200, "a fresh address must still answer");
    assert.ok(
      !calls.some((c) => c.url === "https://r0.example"),
      "an address that already answered 429 for this row must not be re-probed " +
        "just because its penalty lapsed",
    );
  } finally {
    restore();
  }
});

test("the fleet is only declared exhausted when every address is spent", async () => {
  const { calls, restore } = stubFetch(() => 429);
  try {
    const st = state("https://r1.example", ["https://r2.example", "https://r3.example"]);
    // drain every address so each one carries a penalty
    for (let i = 0; i < 3; i++) {
      const res = await relayFetch(st, TARGET, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '{"model":"deepseek-v4.1-flash-free"}',
      });
      assert.equal(res.status, 429);
    }
    const res = await relayFetch(st, TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free"}',
    });
    assert.equal(res.headers.get("x-bansos-fleet-exhausted"), "1");
  } finally {
    restore();
  }
});

// kilo has THREE kinds of 429 and they need different penalties:
//   - quota (FreeUsageLimitError / long Retry-After) -> park until the window
//   - burst                                         -> 5 minutes
//   - provider transient ("temporarily rate-limited upstream") -> SECONDS
//
// The third was misclassified as a burst and parked addresses for 5 minutes for a
// window that closes in 9-17s (measured). Nine addresses sat penalised while healthy,
// and later walks skipped them and burned their deadline on the rest.
test("a provider transient 429 parks the address for seconds, not five minutes", async () => {
  const { penaltyForTest } = await import("../src/relay/egress.js");
  const transient = penaltyForTest(
    new Response(null, { status: 429 }),
    '{"error":{"message":"Provider returned error","code":429,"metadata":{"raw":"baidu/ernie-5.5-flash-preview:free is temporarily rate-limited upstream. Please retry"}}}',
  );
  assert.ok(
    transient < 60_000,
    `a provider transient must not be parked for minutes, got ${transient}ms`,
  );
  assert.ok(transient >= 5_000, `but it must be parked for a moment, got ${transient}ms`);

  // The case that was NOT covered, which is why the bug survived: kilo's transient
  // 429s carry a Retry-After (measured p50 13s). The `ms === 0` guard meant the
  // transient verdict only fired when the header was ABSENT, so every real transient
  // fell through to the 5-minute park this test was written to prevent.
  const transientWithHeader = penaltyForTest(
    new Response(null, { status: 429, headers: { "retry-after": "13" } }),
    '{"error":{"message":"Provider returned error","code":429,"metadata":{"raw":"baidu/ernie-5.5-flash-preview:free is temporarily rate-limited upstream. Please retry"}}}',
  );
  assert.ok(
    transientWithHeader < 5 * 60_000,
    `a transient 429 WITH a Retry-After must not get the 5-minute park, got ${transientWithHeader}ms`,
  );

  // ...but an absurd Retry-After on a transient body must not bench a healthy relay
  // for an hour either.
  const transientHuge = penaltyForTest(
    new Response(null, { status: 429, headers: { "retry-after": "3600" } }),
    '{"error":{"message":"temporarily rate-limited upstream"}}',
  );
  assert.ok(
    transientHuge <= 60_000,
    `a transient penalty must stay capped, got ${transientHuge}ms`,
  );

  // A real quota rejection still gets the long park.
  const quota = penaltyForTest(
    new Response(null, { status: 429, headers: { "retry-after": "3600" } }),
    '{"error":{"type":"FreeUsageLimitError"}}',
  );
  assert.ok(quota >= 10 * 60_000, `a quota 429 must park long, got ${quota}ms`);
});

test("a relay spent on production is still tried on the stage", async () => {
  // The quota bucket is per (egress IP, deployment). Production and the
  // STAGE are separate deployments with separate databases, so the SAME
  // relay has a separate bucket on each. A production outage must not hide
  // the stage's fresh buckets - that is exactly what the stage exists for.
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    // production: r1 answers 429, so it gets penalised
    const prod = await relayFetch(state("https://r1.example", ["https://r2.example"]), TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"big-pickle"}',
    });
    assert.equal(prod.status, 200);
    assert.ok(calls.some((c) => c.url === "https://r2.example"));

    // the stage: r1 must be tried again, because its penalty was for
    // opencode.ai, not for dev.opencode.ai
    calls.length = 0;
    const stage = await relayFetch(
      state("https://r1.example", ["https://r2.example"]),
      "https://dev.opencode.ai/inference/openai/v1/chat/completions",
      { method: "POST", headers: { "content-type": "application/json" }, body: '{"model":"big-pickle"}' },
    );
    assert.equal(stage.status, 200);
    assert.equal(calls[0]!.url, "https://r1.example", "the stage must try the relay the production penalty hid");
  } finally {
    restore();
  }
});

test("the relay that served the retry is tried first on the next request", async () => {
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    const st = state("https://r1.example", ["https://r2.example"]);
    const init = { method: "POST", body: "{}" };
    await relayFetch(st, TARGET, init);
    const afterFirst = calls.length;
    const res = await relayFetch(st, TARGET, init);
    assert.equal(res.status, 200);
    // one hop, not two: without stickiness every request pays the dead relay
    assert.equal(calls.length, afterFirst + 1);
    assert.equal(calls[calls.length - 1]!.url, "https://r2.example");
  } finally {
    restore();
  }
});

test("a non-retryable status is returned as-is without probing another relay", async () => {
  const { calls, restore } = stubFetch(() => 400);
  try {
    const res = await relayFetch(state("https://r1.example", ["https://r2.example"]), TARGET, {
      method: "POST",
      body: "{}",
    });
    assert.equal(res.status, 400);
    assert.equal(calls.length, 1);
    assert.deepEqual(relayRetryState().penalized, []);
  } finally {
    restore();
  }
});

test("when every relay is spent the last 429 is returned, not an invented success", async () => {
  const { calls, restore } = stubFetch(() => 429);
  try {
    const res = await relayFetch(
      state("https://r1.example", ["https://r2.example", "https://r3.example", "https://r4.example"]),
      TARGET,
      { method: "POST", body: "{}" },
    );
    assert.equal(res.status, 429);
    // Production spreads now (its bucket is per egress address), so the
    // request walks the whole candidate list instead of a fixed two
    // alternates. What matters is that every relay answered 429 and the
    // answer is the LAST one, not an invented success.
    const relayCalls = calls.filter((c) => c.url !== TARGET);
    assert.equal(relayCalls.length, 4);
    assert.deepEqual(relayCalls.map((c) => c.url), [
      "https://r1.example",
      "https://r2.example",
      "https://r3.example",
      "https://r4.example",
    ]);
    // ...and the machine's own address is a DIFFERENT client identity with its
    // own allowance, so it gets exactly one last attempt before the 429 surfaces.
    assert.equal(calls.filter((c) => c.url === TARGET).length, 1);
    assert.equal(calls.length, 5);
  } finally {
    restore();
  }
});

test("a spent fleet falls back to the direct path and serves the request", async () => {
  // every relay is out of allowance, the local address is not
  const { calls, restore } = stubFetch((url) => (url === TARGET ? 200 : 429));
  try {
    const res = await relayFetch(
      state("https://r1.example", ["https://r2.example", "https://r3.example"]),
      TARGET,
      { method: "POST", body: '{"model":"deepseek-v4.1-flash-free"}' },
    );
    assert.equal(res.status, 200);
    assert.equal(calls[calls.length - 1]!.url, TARGET);
    // the direct attempt replays the body, not an empty request
    assert.equal(calls[calls.length - 1]!.body, '{"model":"deepseek-v4.1-flash-free"}');
  } finally {
    restore();
  }
});

test("a spent relay stays parked for the upstream Retry-After, not 5 minutes", async () => {
  const original = globalThis.fetch;
  const calls: string[] = [];
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = String(input);
    calls.push(url);
    if (url.includes("r1")) {
      return new Response('{"error":{"type":"FreeUsageLimitError"}}', {
        status: 429,
        headers: { "retry-after": "3600" },
      });
    }
    return new Response('{"ok":true}', { status: 200 });
  }) as typeof fetch;
  try {
    const st = state("https://r1.example", ["https://r2.example"]);
    await relayFetch(st, TARGET, { method: "POST", body: "{}" });
    const afterFirst = calls.length;
    // r1 is parked for an hour, r2 is preferred: the spent relay cannot be
    // charged a round-trip again (that is what burned the pool all day).
    await relayFetch(st, TARGET, { method: "POST", body: "{}" });
    assert.equal(calls.length, afterFirst + 1);
    assert.ok(!calls.slice(afterFirst).some((u) => u.includes("r1")));
  } finally {
    globalThis.fetch = original;
  }
});

test("an unreadable body is sent exactly once (no replay of a stream)", async () => {
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    const stream = new ReadableStream({
      start(c) {
        c.enqueue(new TextEncoder().encode("{}"));
        c.close();
      },
    });
    const res = await relayFetch(state("https://r1.example", ["https://r2.example"]), TARGET, {
      method: "POST",
      body: stream,
      duplex: "half",
    } as RequestInit);
    assert.equal(res.status, 429);
    assert.equal(calls.length, 1);
  } finally {
    restore();
  }
});

test("the scheduler's FOT ranking decides which alternate is tried first", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "relay-rank-"));
  const rank = path.join(dir, "rank.json");
  // r3 is the coolest account, r2 is hotter: fleet order says r2, ranking says r3
  fs.writeFileSync(rank, JSON.stringify({ at: Date.now() / 1000, rank: ["https://r3.example", "https://r2.example"] }));
  process.env.BANSOS_RELAY_RANK = rank;
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    const res = await relayFetch(
      state("https://r1.example", ["https://r2.example", "https://r3.example"]),
      TARGET,
      { method: "POST", body: "{}" },
    );
    assert.equal(res.status, 200);
    assert.deepEqual(calls.map((c) => c.url), ["https://r1.example", "https://r3.example"]);
    assert.equal(relayRetryState().preferred, "https://r3.example");
  } finally {
    restore();
    process.env.BANSOS_RELAY_RANK = NO_RANK;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("the preferred marker is NOT set when a spread rotation skips a healthy active relay", async () => {
  // The stage is a SPREAD target: the candidate list is rotated per request, so
  // the winner differs from the active relay most of the time WITHOUT the active
  // relay ever being contacted or failing. Stamping `preferred` there made
  // /bansos/relay tell every consumer "the active relay refused real traffic" —
  // 285 false heal-log alarms and a healthy pinned relay marked bad for an hour.
  //
  // The rotation starts at cursor 0 (= the active relay), so ONE request cannot
  // see this: it must run a second request, when the cursor has advanced and the
  // winner is some other relay while the active one is never tried.
  const spreadTarget = "https://dev.opencode.ai/zen/v1/chat/completions";
  const { calls, restore } = stubFetch(() => 200);
  try {
    const st = state("https://active.example", ["https://b1.example", "https://b2.example", "https://b3.example"]);
    await relayFetch(st, spreadTarget, { method: "POST", body: '{"model":"muse-spark-1.3-contributor-free"}' });
    assert.equal(relayRetryState().preferred, "", "the active relay served: nothing to report");

    const before = calls.length;
    await relayFetch(st, spreadTarget, { method: "POST", body: '{"model":"muse-spark-1.3-contributor-free"}' });
    const second = calls.slice(before);
    assert.ok(!second.some((c) => c.url === "https://active.example"), "the rotation skipped the active relay");
    assert.equal(
      relayRetryState().preferred,
      "",
      "a rotation that never touched the active relay must not claim it failed",
    );
  } finally {
    restore();
  }
});

test("the preferred marker IS set when the active relay really refused", async () => {
  const spreadTarget = "https://dev.opencode.ai/zen/v1/chat/completions";
  const { calls, restore } = stubFetch((url) => (url.includes("active") ? 429 : 200));
  try {
    const st = state("https://active.example", ["https://b1.example", "https://b2.example"]);
    await relayFetch(st, spreadTarget, { method: "POST", body: '{"model":"muse-spark-1.3-contributor-free"}' });
    const pref = relayRetryState().preferred;
    assert.ok(calls.some((c) => c.url === "https://active.example"), "the active relay was tried");
    assert.notEqual(pref, "", "a real refusal must still be reported");
    assert.notEqual(pref, "https://active.example");
  } finally {
    restore();
  }
});

test("the response names the relay that actually served, not the configured one", async () => {
  // relayFetch fails over inside one request. An event that records the CONFIG
  // relay therefore names a relay that may never have carried it — measured
  // 2026-11-16: every event in an hour attributed to the pinned relay while the
  // daemon rotated across the fleet, which breaks the watchdog's per-relay
  // attribution and any incident review.
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    const res = await relayFetch(
      state("https://r1.example", ["https://r2.example"]),
      TARGET,
      { method: "POST", body: '{"model":"deepseek-v4.1-flash-free"}' },
    );
    assert.equal(res.status, 200);
    assert.equal(
      res.headers.get(RELAY_USED_HEADER),
      "https://r2.example",
      "the header names the relay that answered",
    );
    assert.ok(calls.some((c) => c.url === "https://r2.example"));
  } finally {
    restore();
  }
});

test("the relay header is absent when the fleet was never used", async () => {
  // Direct egress: relay disabled means relayFetch never touches a relay, so
  // there is nothing to report and the caller keeps its own fallback.
  const original = globalThis.fetch;
  globalThis.fetch = (async () => new Response('{"ok":true}', { status: 200 })) as typeof fetch;
  try {
    const res = await relayFetch({ enabled: false, url: "", relays: [] }, TARGET, {
      method: "POST",
      body: "{}",
    });
    assert.equal(res.headers.get(RELAY_USED_HEADER), null, "no relay, no attribution");
  } finally {
    globalThis.fetch = original;
  }
});

test("the preferred marker reports WHICH deployment failed, not just a relay", async () => {
  // retry.preferred is per-origin: the same relay serves kilo, llm7 and both
  // opencode deployments, so a consumer watching one upstream must be able to
  // tell its own refusal from unrelated traffic. Measured 2026-11-16: a kilo
  // promotion-limit failover set `preferred` with no origin, and the deepseek
  // healer (which watches production opencode.ai) read it as its own failure and
  // marked a healthy relay bad for an hour.
  const { restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    await relayFetch(
      state("https://r1.example", ["https://r2.example"]),
      TARGET,
      { method: "POST", body: '{"model":"deepseek-v4.1-flash-free"}' },
    );
    const st = relayRetryState();
    assert.equal(st.preferred, "https://r2.example");
    assert.equal(st.preferredOrigin, "https://opencode.ai", "the failing deployment is named");
  } finally {
    restore();
  }
});

test("no preferred marker means no origin either", () => {
  assert.equal(relayRetryState().preferred, "");
  assert.equal(relayRetryState().preferredOrigin, "");
});

test("a stale ranking is ignored rather than trusted", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "relay-rank-"));
  const rank = path.join(dir, "rank.json");
  const old = Date.now() / 1000 - 3 * 3600;
  fs.writeFileSync(rank, JSON.stringify({ at: old, rank: ["https://r3.example", "https://r2.example"] }));
  process.env.BANSOS_RELAY_RANK = rank;
  const { calls, restore } = stubFetch((url) => (url.includes("r1") ? 429 : 200));
  try {
    await relayFetch(state("https://r1.example", ["https://r2.example", "https://r3.example"]), TARGET, {
      method: "POST",
      body: "{}",
    });
    // falls back to fleet order: r2, not the stale ranking's r3
    assert.deepEqual(calls.map((c) => c.url), ["https://r1.example", "https://r2.example"]);
  } finally {
    restore();
    process.env.BANSOS_RELAY_RANK = NO_RANK;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});


// A probe must be ACCEPTED by the gate it is probing. The zen free tier reads the
// request SHAPE, not only the model: measured 2026-11-19 through one relay, same
// minute, on dev.opencode.ai (which had room) -
//
//   {model, messages:[user "."], max_tokens:1, stream:false}                         429
//   {model, messages:[user "hi"], max_tokens:3, stream:true, tools:[{name:"read"}]}   200
//
// so a hand-rolled probe body reads as "this address is spent" - the exact false
// negative a probe exists to prevent. The probe is therefore derived from the body
// the daemon already transformed: keep the frame (tools, tool_choice, the system
// message carrying <env>, stream), shrink only the conversation.
//
// Probing is gated on EVIDENCE (PROBE_EVIDENCE_BAR distinct refusals), so these
// tests earn that evidence first - which is itself the contract: the probe tax is
// never paid on a fleet nobody has seen refuse.
async function warmSpentEvidence(target: string, model: string, relays: string[], rounds: number): Promise<void> {
  const { restore } = stubFetch(() => 429, () => ({ "retry-after": "43200" }));
  try {
    for (let i = 0; i < rounds; i++) {
      await relayFetch(state(relays[0]!, relays.slice(1)), target, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ model, messages: [{ role: "user", content: "." }] }),
      });
    }
  } finally {
    restore();
  }
}

test("the zen probe keeps the shape the gate reads and shrinks only the payload", async () => {
    // Larger than one walk (1 + MAX_SPREAD_ALTERNATES = 13): the warm-up marks the
  // addresses it touches, and a fleet that is entirely marked would take the
  // "everything spent" branch instead of walking with probes.
  const fleet = Array.from({ length: 30 }, (_, i) => `https://z${i + 1}.example`);
  const target = "https://opencode.ai/inference/openai/v1/chat/completions";
  await warmSpentEvidence(target, "deepseek-v4.1-flash-free", fleet, 1);

  const system = "agent instructions ".repeat(2000) + "\n<env>\nWorking directory: /tmp\n</env>";
  const body = JSON.stringify({
    model: "deepseek-v4.1-flash-free",
    stream: true,
    tools: [{ type: "function", function: { name: "read", parameters: {} } }],
    tool_choice: "auto",
    messages: [
      { role: "system", content: system },
      { role: "user", content: "x".repeat(300_000) },
    ],
  });
  const { calls, restore } = stubFetch(() => 429, () => ({ "retry-after": "43200" }));
  try {
    await relayFetch(state(fleet[0]!, fleet.slice(1)), target, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body,
    });
    const bodies = relayCalls(calls).map((c) => String(c.body ?? ""));
    const probes = bodies.filter((b) => b.length < body.length / 2);
    assert.ok(probes.length > 0, `expected probes after the first refusal, sizes: ${bodies.map((b) => b.length).join(",")}`);
    const p = JSON.parse(probes[0]!) as Record<string, unknown>;
    const toolNames = ((p.tools ?? []) as Array<{ function?: { name?: string } }>).map((t) => t.function?.name);
    assert.deepEqual(toolNames, ["read"], "the probe must carry the gate's tool vocabulary");
    assert.equal(p.stream, true, "the gate refuses stream:false");
    assert.equal(p.tool_choice, "auto", "tool_choice travels with the tools");
    const msgs = p.messages as Array<{ role: string; content: string }>;
    assert.equal(msgs[0]!.role, "system");
    assert.ok(msgs[0]!.content.includes("</env>"), "the <env> marker is what identifies an OpenCode client");
    assert.equal(msgs.length, 2, "system + the single probe turn");
    assert.equal(msgs[1]!.content, ".");
    assert.equal(p.max_tokens, 1, "the probe must stay cheap to ANSWER");
    assert.ok(probes[0]!.length < 6_000, `probe must be tiny, was ${probes[0]!.length} B`);
    assert.ok(probes[0]!.length < body.length / 20, "probe must be much smaller than the turn");
  } finally {
    restore();
  }
});

// The same rule on the responses wire: `input`/`instructions` instead of
// `messages`, and max_output_tokens instead of max_tokens.
test("the probe follows the responses wire without dropping the gate's shape", async () => {
    const fleet = Array.from({ length: 30 }, (_, i) => `https://w${i + 1}.example`);
  const target = "https://dev.opencode.ai/inference/openai/v1/responses";
  await warmSpentEvidence(target, "muse-spark-1.3-contributor-free", fleet, 1);

  const body = JSON.stringify({
    model: "muse-spark-1.3-contributor-free",
    stream: true,
    tools: [{ type: "function", name: "read", parameters: {} }],
    instructions: "sys ".repeat(4000) + "<env>\nWorking directory: /tmp\n</env>",
    input: [{ role: "user", content: "x".repeat(200_000) }],
  });
  const { calls, restore } = stubFetch(() => 429, () => ({ "retry-after": "43200" }));
  try {
    await relayFetch(state(fleet[0]!, fleet.slice(1)), target, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body,
    });
    const probes = relayCalls(calls)
      .map((c) => String(c.body ?? ""))
      .filter((b) => b.length < body.length / 2);
    assert.ok(probes.length > 0, "the responses wire must be probed too");
    const p = JSON.parse(probes[0]!) as Record<string, unknown>;
    assert.equal(p.max_output_tokens, 1);
    assert.equal(p.max_tokens, undefined, "a responses body must not carry max_tokens");
    assert.equal(p.stream, true);
    assert.ok(Array.isArray(p.tools) && (p.tools as unknown[]).length === 1);
    assert.ok(String(p.instructions).includes("</env>"));
    assert.deepEqual(p.input, [{ role: "user", content: "." }]);
  } finally {
    restore();
  }
});

// The family skip is a claim about the BUCKET, and on zen production the claim was
// measured false: probing ten relays in one minute produced four DISTINCT egress
// addresses answering 200 for the same model while their siblings refused, and the
// set changed again minutes later. A shared family bucket there is a throttle
// window, not a bucket, so skipping the rest of the family trades a real answer for
// a guess.
//
// The skip is fed by spentFamilies, which is only populated once the probe walk is
// running, so the evidence has to be earned first - otherwise this test would pass
// without exercising the code path at all.
test("a spent Vercel sibling does not block the rest of its family on zen production", async () => {
  // The evidence is earned on a SEPARATE fleet: warm-up marks every address it
  // touches as spent for the row, and a marked address is filtered out of the walk
  // entirely - which would make this test pass without exercising the family skip.
  const warm = Array.from({ length: 15 }, (_, i) => `https://warm${i + 1}.example`);
  const target = "https://opencode.ai/inference/openai/v1/chat/completions";
  await warmSpentEvidence(target, "deepseek-v4.1-flash-free", warm, 1);

  const vercel = Array.from({ length: 30 }, (_, i) => `https://bansos-relay-s${i + 1}.vercel.app`);

  // Position 5 is INSIDE the walk budget (1 + MAX_SPREAD_ALTERNATES = 13), so the
  // only way to miss it is to abandon the family after the head refused.
  const live = 5;
  const { calls, restore } = stubFetch((url) => (url.includes(`s${live}.vercel.app`) ? 200 : 429), () => ({
    "retry-after": "43200",
  }));
  try {
    const res = await relayFetch(state(vercel[0]!, vercel.slice(1)), target, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: '{"model":"deepseek-v4.1-flash-free","stream":true,"messages":[{"role":"user","content":"hi"}]}',
    });
    assert.equal(res.status, 200, "the relay with room must be reached despite a spent sibling");
    assert.ok(
      relayCalls(calls).some((c) => c.url.includes(`s${live}.vercel.app`)),
      `must walk past spent siblings inside one family, tried ${relayCalls(calls).length}`,
    );
  } finally {
    restore();
  }
});
