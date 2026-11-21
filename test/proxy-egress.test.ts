/**
 * Proxy egress: the third identity for per-address gateways.
 *
 * Why a proxy pool is worth wiring at all, measured on this host 2026-11-20 against
 * kilo (`baidu/ernie-5.5-flash-preview:free`):
 *
 *   - The house IP burned out after ~4 burst requests and stayed 429 for 4+ minutes.
 *   - In the SAME SECOND, WARP answered 200 and three distinct residential exits
 *     each answered 200. So ernie really is keyed on the egress address.
 *   - That is the opposite of zen, where 6 residential ASes + 3 WARP IPs + the house
 *     IP all shared ONE counter. Proxies are therefore wired only to IP_BUCKET_TARGETS.
 *
 * The contract these tests pin down, and why each part is load-bearing:
 *
 *  1. A refusal (429/402) is a statement about that EXIT's quota, not about the proxy
 *     being broken, so it earns a short penalty and no failure strike. Getting this
 *     wrong would retire a working proxy after three refusals - and on kilo a single
 *     residential exit really does refuse in bursts and then serve again.
 *  2. A transport failure means the proxy is dead. Three of those retire it, because a
 *     proxy that accepts the connection and then hangs eats the walk deadline on every
 *     request that tries it. Measured: `164.92.105.30:1080` did exactly that - two
 *     200s, then 5s timeouts forever.
 *  3. The pool is empty by default. An unconfigured pool must never add a probe or a
 *     millisecond to the happy path.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  liveProxies,
  noteProxyFailed,
  noteProxyServed,
  noteProxyUnreachable,
  pickProxy,
  proxyEgressConfigured,
  resetProxyEgress,
  resetProxyEgressCache,
} from "../src/relay/proxy-egress.js";

const A = "http://user:pass@10.0.0.1:8080";
const B = "http://user:pass@10.0.0.2:8080";

/**
 * Point the free tier at a path that does not exist.
 *
 * The free list lives in a real file on the operator's machine (~/.bansos/free-proxies.txt
 * on this host), so a test that left the default in place would measure whatever happened
 * to be harvested - passing on a clean CI box and failing on a machine with a live tier.
 * These tests are about the paid pool's contract, so the free tier is parked here and
 * exercised separately.
 */
process.env.BANSOS_FREE_PROXY_FILE = "/nonexistent/bansos-test-free-proxies.txt";

function setPool(value: string): void {
  process.env.BANSOS_PROXY_EGRESS = value;
  resetProxyEgress();
  resetProxyEgressCache();
}

function clearPool(): void {
  delete process.env.BANSOS_PROXY_EGRESS;
  resetProxyEgress();
  resetProxyEgressCache();
}

test("pool is empty and disabled by default", () => {
  clearPool();
  assert.equal(proxyEgressConfigured(), false);
  assert.equal(pickProxy(), null);
  assert.deepEqual(liveProxies(), []);
});

test("pool accepts a comma or space separated list and ignores junk", () => {
  setPool(`${A}, ${B}  not-a-url  10.0.0.3:8080`);
  assert.equal(proxyEgressConfigured(), true);
  assert.deepEqual(liveProxies().sort(), [A, B].sort());
  clearPool();
});

test("a refusal penalises the exit without counting a failure strike", () => {
  setPool(A);
  noteProxyFailed(A, "refusal");
  // Out of rotation while the penalty is live.
  assert.deepEqual(liveProxies(Date.now()), []);
  // Still a member of the pool, though: three refusals must NOT retire it, because
  // on a per-address gateway a refusal is "not this second", not "not this exit".
  noteProxyFailed(A, "refusal");
  noteProxyFailed(A, "refusal");
  assert.deepEqual(liveProxies(Date.now() + 61_000), [A]);
  clearPool();
});

test("three transport failures retire the exit for good", () => {
  setPool(A);
  for (let i = 0; i < 3; i++) noteProxyFailed(A, "transport");
  assert.deepEqual(liveProxies(Date.now() + 10 * 60_000), []);
  clearPool();
});

test("a timeout benches the exit briefly but never retires it", () => {
  setPool(A);
  // Measured 2026-11-21: a harvested free exit answers in 6.5-11.2s TTFB while the tail
  // funds it 7.5s, so "did not finish inside our slice" is the COMMON case. Scoring that
  // as a transport failure retired working-but-slow exits after three slow turns, which
  // is the opposite of what the strike counter is for.
  for (let i = 0; i < 5; i++) noteProxyFailed(A, "timeout");
  // Still a member of the pool - five timeouts is not five broken connections.
  assert.deepEqual(liveProxies(Date.now() + 60_000), [A]);
  // But it does rest, so the next request does not immediately retry the same slow exit.
  assert.deepEqual(liveProxies(Date.now()), []);
  clearPool();
});

test("an exit that never connects is retired, unlike one that is merely slow", () => {
  setPool(A);
  // A harvested list always contains black holes: measured 2026-11-21, one of four exits
  // accepted the CONNECT and then produced nothing (30s twice, zero bytes). If that were
  // scored `timeout` it would carry no strike and come back forever, spending a full
  // slice on every rotation.
  for (let i = 0; i < 3; i++) noteProxyUnreachable(A);
  assert.deepEqual(liveProxies(Date.now() + 10 * 60_000), [], "a dead exit must leave the rotation");
  clearPool();
});

test("a timeout and a transport failure are not the same measurement", () => {
  setPool(`${A},${B}`);
  noteProxyFailed(A, "timeout");
  noteProxyFailed(B, "transport");
  // Both leave the rotation for a while - which is the whole point of the bench - so the
  // difference has to be measured in STRIKES, not in who is benchable right now.
  noteProxyFailed(A, "transport");
  noteProxyFailed(A, "transport");
  noteProxyFailed(B, "transport");
  noteProxyFailed(B, "transport");
  // A took one timeout plus two transport failures and survives; B took three transport
  // failures and is retired. Same wall-clock cost, different meaning.
  assert.deepEqual(liveProxies(Date.now() + 10 * 60_000), [A]);
  clearPool();
});

test("a serve clears both the penalty and the failure count", () => {
  setPool(A);
  noteProxyFailed(A, "transport");
  noteProxyFailed(A, "transport");
  noteProxyServed(A);
  assert.deepEqual(liveProxies(Date.now()), [A]);
  // It now takes three MORE transport failures to retire it.
  noteProxyFailed(A, "transport");
  assert.deepEqual(liveProxies(Date.now() + 61_000), [A]);
  clearPool();
});

test("pickProxy spreads load: least recently served wins", () => {
  setPool(`${A},${B}`);
  // Explicit timestamps: two serves in the same millisecond would tie, and a tie is
  // broken by list order - which would make this test assert nothing about recency.
  noteProxyServed(A, 1_000);
  noteProxyServed(B, 2_000);
  // A served LONGER ago, so it is the one with the most headroom left.
  assert.equal(pickProxy(), A);
  // After B serves again, B becomes the stalest of the two.
  noteProxyServed(A, 3_000);
  assert.equal(pickProxy(), B);
  clearPool();
});

test("pickProxy walks a fresh pool in list order", () => {
  setPool(`${A},${B}`);
  // Neither has served: both lastOkAt are 0, so the first in list order wins, then
  // the second once the first is stamped.
  assert.equal(pickProxy(), A);
  noteProxyServed(A, 1_000);
  assert.equal(pickProxy(), B);
  clearPool();
});

test("pickProxy skips a penalised exit and returns the other", () => {
  setPool(`${A},${B}`);
  noteProxyServed(A);
  noteProxyServed(B);
  noteProxyFailed(B, "refusal");
  assert.equal(pickProxy(), A);
  clearPool();
});

test("pickProxy returns null when every exit is penalised", () => {
  setPool(`${A},${B}`);
  noteProxyFailed(A, "refusal");
  noteProxyFailed(B, "refusal");
  assert.equal(pickProxy(), null);
  clearPool();
});

/**
 * The refusal is scoped to the ROW, not to the exit.
 *
 * The bucket upstream is keyed on (egress address, deployment, model), and the gateways
 * this pool serves prove it: measured on kilo, several models answer 200 through one
 * address while another model answers 429 through the SAME address at the same second.
 * A global bench therefore discarded capacity that was really there.
 */
test("a refusal benches the exit for that model only", () => {
  process.env.BANSOS_PROXY_EGRESS = A;
  resetProxyEgress();
  const kilo = "https://api.kilo.ai";
  noteProxyFailed(A, "refusal", { origin: kilo, model: "model-a" });

  assert.deepEqual(liveProxies(Date.now(), { origin: kilo, model: "model-b" }), [A],
    "another model on the same gateway must still see the exit as usable");
  assert.deepEqual(liveProxies(Date.now(), { origin: kilo, model: "model-a" }), [],
    "the refused row must rest");
  assert.deepEqual(liveProxies(Date.now(), { origin: "https://api.llm7.io", model: "model-a" }), [A],
    "a different deployment has its own bucket");

  // A success on another row clears that row, not the whole exit's history.
  noteProxyServed(A, Date.now(), { origin: kilo, model: "model-b" });
  assert.deepEqual(liveProxies(Date.now(), { origin: kilo, model: "model-a" }), [],
    "serving model-b does not unspend model-a");
  resetProxyEgress();
});

test("a transport failure benches the exit for every model", () => {
  process.env.BANSOS_PROXY_EGRESS = A;
  resetProxyEgress();
  const kilo = "https://api.kilo.ai";
  noteProxyFailed(A, "transport", { origin: kilo, model: "model-a" });

  assert.deepEqual(liveProxies(Date.now(), { origin: kilo, model: "model-b" }), [],
    "a broken exit is broken for every row - that is about the exit, not a quota");
  resetProxyEgress();
});
