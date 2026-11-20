/**
 * A 403 has two owners, and confusing them costs in opposite directions.
 *
 *   * RELAY-owned: our relay refusing a target it was never taught. Measured 2026-11-20:
 *     body is the literal `forbidden target`. Correct response: try the next relay,
 *     because another deployment may well have the target on its allowlist.
 *
 *   * UPSTREAM-owned: zen answering `403 FreeTierError`. Its body names one of five
 *     causes (region block, a broken request-shape gate, auth, stale client). Correct
 *     response: STOP - every relay will deliver the same verdict, and the daemon needs
 *     the body to classify it.
 *
 * The old code treated both as "relay does not know the target": it cancelled the body
 * (destroying the diagnosis) and benched the relay for 5 minutes (throwing away a
 * perfectly healthy address for a refusal that had nothing to do with it).
 */
import { test, beforeEach } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { relayFetch, resetRelayRetryState, type RelayState } from "../src/relay/egress.js";

const TARGET = "https://opencode.ai/inference/openai/v1/chat/completions";
const NO_RANK = path.join(os.tmpdir(), "bansos-test-no-rank-403.json");
const BODY = JSON.stringify({
  model: "deepseek-v4.1-flash-free",
  stream: true,
  messages: [{ role: "user", content: "hi" }],
});

type Call = { url: string };

function stub(reply: (url: string) => { status: number; body: string }) {
  const calls: Call[] = [];
  const original = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = String(input);
    if (url.includes("ipify")) return new Response("203.0.113.7", { status: 200 });
    calls.push({ url });
    const r = reply(url);
    return new Response(r.body, { status: r.status, headers: { "content-type": "application/json" } });
  }) as typeof fetch;
  return {
    calls: () => calls.filter((c) => !c.url.includes("ipify")),
    restore: () => { globalThis.fetch = original; },
  };
}

function state(active: string, rest: string[]): RelayState {
  return { enabled: true, url: active, relays: [active, ...rest] } as unknown as RelayState;
}

beforeEach(() => {
  resetRelayRetryState();
  process.env.BANSOS_RELAY_RANK = NO_RANK;
  try {
    fs.rmSync(path.join(process.env.BANSOS_DIR!, "relay-last-good.json"), { force: true });
  } catch {
    /* nothing yet */
  }
  resetRelayRetryState();
});

test("the relay's own 'forbidden target' walks on to the next relay", async () => {
  const fleet = Array.from({ length: 6 }, (_, i) => `https://r${i + 1}.example`);
  // First relay does not know the target; the second serves it.
  const s = stub((url) =>
    url.includes("r1.") ? { status: 403, body: "forbidden target" } : { status: 200, body: '{"ok":true}' },
  );
  try {
    const res = await relayFetch(state(fleet[0]!, fleet.slice(1)), TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: BODY,
    });
    assert.equal(res.status, 200, "a relay that does not know the target must not end the request");
    assert.ok(s.calls().length >= 2, "the next relay must be tried");
  } finally {
    s.restore();
  }
});

test("an UPSTREAM 403 stops the walk instead of asking 6 relays the same question", async () => {
  const fleet = Array.from({ length: 6 }, (_, i) => `https://u${i + 1}.example`);
  const upstreamBody = JSON.stringify({
    type: "error",
    error: { type: "FreeTierError", message: "Free tier can only be used from within OpenCode" },
  });
  // EVERY relay delivers the same upstream verdict.
  const s = stub(() => ({ status: 403, body: upstreamBody }));
  try {
    const res = await relayFetch(state(fleet[0]!, fleet.slice(1)), TARGET, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: BODY,
    });
    assert.equal(res.status, 403);
    // The diagnosis must survive to the caller: the daemon classifies this text.
    const text = await res.text();
    assert.ok(
      text.includes("within OpenCode"),
      `the upstream body must reach the caller, got: ${text.slice(0, 120)}`,
    );
    // EXACTLY one attempt. A fleet-wide verdict that is re-asked on ANY second relay is
    // the bug: measured against the old behaviour this fixture produced 2 calls, and an
    // assertion of `< fleet.length` (which 2 also satisfies) was too loose to catch it.
    assert.equal(
      s.calls().length,
      1,
      `a fleet-wide verdict must cost exactly one attempt, tried ${s.calls().length}`,
    );
  } finally {
    s.restore();
  }
});