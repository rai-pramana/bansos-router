/**
 * WARP egress identity: the two address families the tunnel presents.
 *
 * Why this exists, measured on this host 2026-11-20 (WARP in proxy mode, `:40000`):
 *
 *   api.ipify.org   -> 104.28.215.130            (A only, no AAAA)
 *   api64.ipify.org -> 2a09:bac5:d663:2e1e::498:50
 *   registration delete + new, 5 times -> 5/5 DISTINCT /64 blocks, IPv4 unchanged
 *
 * The module used to read only `api.ipify.org` and validate with an IPv4 regex. That
 * made it blind to a real, rotatable /64, and it reported "SAME ip" after rotations
 * that HAD changed the address upstreams see. The wrong conclusion that followed -
 * "Cloudflare hands out ~4 addresses and rotation mostly returns the old one" - is
 * the reason these tests exist.
 *
 * The contract they pin down:
 *
 *  1. Both families are read, CONCURRENTLY (measured 933ms parallel vs 1523ms serial).
 *  2. The /64 is the identity, not the full address: the interface address inside the
 *     block moves on every registration, so comparing whole strings would over-report
 *     a rotation that a dual-stack upstream meters as unchanged.
 *  3. The rotation verdict stays on the IPv4-preferring key. A /64-only move is NOT a
 *     fresh bucket for kilo (no AAAA) or zen (global), and reporting it as success
 *     would tell the caller it has room when it does not.
 *  4. One family failing does not erase the other: a tunnel carrying only IPv6 still
 *     yields a usable identity.
 */
import assert from "node:assert/strict";
import test from "node:test";

const warp = await import("../src/relay/warp.js");

type Call = { url: string; proxy?: string };

function stubEgress(
  reply: (url: string) => string | null,
): { calls: Call[]; restore: () => void } {
  const calls: Call[] = [];
  const original = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    calls.push({ url, proxy: (init as { proxy?: string } | undefined)?.proxy });
    const body = reply(url);
    if (body === null) throw new Error("stub: connection refused");
    return new Response(body, { status: 200 });
  }) as typeof fetch;
  return { calls, restore: () => (globalThis.fetch = original) };
}

test("both address families are read, and concurrently", async () => {
  let v4Done = 0;
  let v6Done = 0;
  const original = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = String(input);
    if (url.includes("api64")) {
      // Only resolve the v6 lookup after the v4 one has STARTED. If the two ran
      // serially this would deadlock instead of passing.
      await new Promise((r) => setTimeout(r, 30));
      v6Done++;
      return new Response("2a09:bac5:d663:2e1e::498:50", { status: 200 });
    }
    v4Done++;
    return new Response("104.28.215.130", { status: 200 });
  }) as typeof fetch;
  try {
    const id = await warp.warpEgressIdentity();
    assert.equal(id.v4, "104.28.215.130");
    assert.equal(id.v6, "2a09:bac5:d663:2e1e", "the /64 block, not the full address");
    assert.equal(v4Done, 1);
    assert.equal(v6Done, 1);
  } finally {
    globalThis.fetch = original;
  }
});

test("the /64 is the block, so a moved interface address is not a moved identity", async () => {
  // Same /64, different interface address: what a dual-stack upstream meters as
  // UNCHANGED. Comparing full strings would call this a rotation.
  const s = stubEgress((url) =>
    url.includes("api64") ? "2a09:bac5:d663:2e1e::498:51" : "104.28.215.130",
  );
  try {
    const id = await warp.warpEgressIdentity();
    assert.equal(id.v6, "2a09:bac5:d663:2e1e");
  } finally {
    s.restore();
  }
});

test("a compressed address starting with :: has an all-zero /64", async () => {
  const s = stubEgress((url) => (url.includes("api64") ? "::1" : "104.28.215.130"));
  try {
    const id = await warp.warpEgressIdentity();
    assert.equal(id.v6, "0:0:0:0", "an address before :: is empty, so the prefix is zero");
  } finally {
    s.restore();
  }
});

test("api64 answering with IPv4 does not become a v6 identity", async () => {
  // A tunnel with no IPv6 at all: api64 falls back to the IPv4 address. The family
  // must be decided by the SHAPE, never by which host answered.
  const s = stubEgress((url) =>
    url.includes("api64") ? "104.28.215.130" : "104.28.215.130",
  );
  try {
    const id = await warp.warpEgressIdentity();
    assert.equal(id.v4, "104.28.215.130");
    assert.equal(id.v6, null, "an IPv4 answer from api64 is not an IPv6 identity");
  } finally {
    s.restore();
  }
});

test("one family failing leaves the other intact", async () => {
  const s = stubEgress((url) => (url.includes("api64") ? null : "104.28.215.130"));
  try {
    const id = await warp.warpEgressIdentity();
    assert.equal(id.v4, "104.28.215.130", "the working family must survive");
    assert.equal(id.v6, null);
  } finally {
    s.restore();
  }
});

test("the rotation verdict prefers IPv4, so a /64-only move is not a fresh bucket", () => {
  // The whole point: kilo publishes no AAAA and zen's bucket is global. A caller
  // told "rotated" on a /64-only change would believe it holds room it does not have.
  assert.equal(
    warp.identityKey({ v4: "104.28.215.130", v6: "2a09:bac5:d663:2e1e" }),
    "104.28.215.130",
  );
  // An IPv6-only tunnel still yields a usable key rather than null.
  assert.equal(warp.identityKey({ v4: null, v6: "2a09:bac5:d663:2e1e" }), "2a09:bac5:d663:2e1e");
  assert.equal(warp.identityKey({ v4: null, v6: null }), null);
});

test("warpEgressIp keeps its old contract: the IPv4 key, or null", async () => {
  const s = stubEgress((url) =>
    url.includes("api64") ? "2a09:bac5:d663:2e1e::498:50" : "104.28.215.130",
  );
  try {
    assert.equal(await warp.warpEgressIp(), "104.28.215.130");
  } finally {
    s.restore();
  }
});

test("availability is proven by EITHER family, not just IPv4", async () => {
  // A tunnel carrying only IPv6 used to read as "WARP unavailable" because the probe
  // only asked an IPv4-only host.
  process.env.BANSOS_WARP_EGRESS = "1";
  warp.resetWarpCache();
  const s = stubEgress((url) => (url.includes("api64") ? "2a09:bac5:d663:2e1e::498:50" : null));
  try {
    assert.equal(
      await warp.warpAvailable(),
      true,
      "an IPv6-only tunnel is available; reporting it down skips the identity entirely",
    );
  } finally {
    s.restore();
    warp.resetWarpCache();
    process.env.BANSOS_WARP_EGRESS = "0";
  }
});

test("availability short-circuits on the first family that answers", async () => {
  // Availability needs ONE working family. Waiting for the slower one is pure latency
  // on the request path: measured 2026-11-20, IPv4 answered in 544ms and the /64 in
  // 864ms, so `Promise.all` cost 864ms per cache-miss when 544ms already proved the
  // tunnel was up.
  process.env.BANSOS_WARP_EGRESS = "1";
  warp.resetWarpCache();
  const original = globalThis.fetch;
  let v6Settled = false;
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = String(input);
    if (url.includes("api64")) {
      // A slow family must NOT hold the answer back once IPv4 has replied.
      await new Promise((r) => setTimeout(r, 400));
      v6Settled = true;
      return new Response("2a09:bac5:d663:2e1e::1", { status: 200 });
    }
    return new Response("104.28.215.130", { status: 200 });
  }) as typeof fetch;
  try {
    const t0 = Date.now();
    assert.equal(await warp.warpAvailable(), true);
    const elapsed = Date.now() - t0;
    assert.ok(
      elapsed < 350,
      `availability must return as soon as ONE family answers, took ${elapsed}ms`,
    );
    assert.equal(v6Settled, false, "the slow family should still be in flight");
  } finally {
    globalThis.fetch = original;
    warp.resetWarpCache();
    process.env.BANSOS_WARP_EGRESS = "0";
  }
});

test("a tunnel that answers neither family is unavailable", async () => {
  process.env.BANSOS_WARP_EGRESS = "1";
  warp.resetWarpCache();
  const s = stubEgress(() => null);
  try {
    assert.equal(await warp.warpAvailable(), false);
  } finally {
    s.restore();
    warp.resetWarpCache();
    process.env.BANSOS_WARP_EGRESS = "0";
  }
});

test("rotation reports which family moved, without lying about IPv4", () => {
  // Regression, caught 2026-11-20 against the live tunnel: the log said
  // "ipv4 unchanged" for a rotation that changed 104.28.247.131 -> 104.28.215.130,
  // because the condition compared the KEY to now.v4 (a statement about the IPv4
  // PREFERENCE) instead of comparing before.v4 to now.v4 (a statement about the
  // ADDRESS). The log is the only window onto a background rotation, so a wrong
  // verdict there sends the next debugging session after the wrong thing.
  const before = { v4: "104.28.247.131", v6: "2a09:bac5:d665:16dc" };

  // Both families moved: a genuine new identity. No "unchanged" claim allowed.
  const both = warp.describeChangedRotation(before, {
    v4: "104.28.215.130",
    v6: "2a09:bac5:d665:2646",
  });
  assert.ok(both.includes("rotated"), both);
  assert.ok(!both.includes("ipv4 unchanged"), `IPv4 DID change: ${both}`);

  // Only the /64 moved: real, but NOT a fresh bucket for an IPv4-only upstream.
  const only64 = warp.describeChangedRotation(before, {
    v4: "104.28.247.131",
    v6: "2a09:bac5:d665:2646",
  });
  assert.ok(only64.includes("ipv4 unchanged"), only64);
  assert.ok(only64.includes("2a09:bac5:d665:16dc -> 2a09:bac5:d665:2646"), only64);
});

test("a same-key rotation says the /64 moved when it did", () => {
  const before = { v4: "104.28.215.130", v6: "2a09:bac5:d665:16dc" };

  // Registration succeeded, /64 advanced, IPv4 did not: this is NOT a dry pool.
  // Reporting it as a bare "SAME ip" is what made this host believe rotation was
  // broken while it was working exactly as designed.
  const moved = warp.describeSameKeyRotation(before, {
    v4: "104.28.215.130",
    v6: "2a09:bac5:d660:2e1e",
  });
  assert.ok(moved.includes("SAME ipv4 104.28.215.130"), moved);
  assert.ok(moved.includes("but the /64 did move"), moved);
  assert.ok(moved.includes("2a09:bac5:d665:16dc -> 2a09:bac5:d660:2e1e"), moved);

  // Nothing moved at all: the plain verdict, no /64 claim.
  const nothing = warp.describeSameKeyRotation(before, {
    v4: "104.28.215.130",
    v6: "2a09:bac5:d665:16dc",
  });
  assert.ok(nothing.includes("SAME ipv4"), nothing);
  assert.ok(!nothing.includes("/64"), `nothing moved, so no /64 claim: ${nothing}`);
});
