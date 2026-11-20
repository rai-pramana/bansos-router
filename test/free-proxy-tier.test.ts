
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  allProxies, freeProxyCount, isFreeProxy, liveProxies,
  noteProxyFailed, noteProxyServed, pickProxies, pickProxy,
  proxyEgressConfigured, resetProxyEgress, resetProxyEgressCache,
} from "/home/maneki/Documents/bansos-router/src/relay/proxy-egress.js";

const A = "http://u:p@10.0.0.1:8080";
const B = "http://u:p@10.0.0.2:8080";
const F1 = "http://103.237.102.191:11111";
const F2 = "http://216.125.18.67:3128";

function fresh(env: { paid?: string } = {}, freeLines: string[] | null = null): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "freepool-"));
  const file = path.join(dir, "free.txt");
  if (freeLines) fs.writeFileSync(file, freeLines.join("\n") + "\n");
  process.env.BANSOS_FREE_PROXY_FILE = file;
  if (env.paid === undefined) delete process.env.BANSOS_PROXY_EGRESS;
  else process.env.BANSOS_PROXY_EGRESS = env.paid;
  resetProxyEgress(); resetProxyEgressCache();
  return file;
}

test("no file => the paid pool is untouched", () => {
  fresh({ paid: `${A} ${B}` }, null);
  assert.deepEqual(allProxies(), [A, B]);
  assert.equal(freeProxyCount(), 0);
  assert.equal(isFreeProxy(A), false);
  assert.equal(proxyEgressConfigured(), true);
});

test("no file and no paid pool => still disabled", () => {
  fresh({}, null);
  assert.deepEqual(allProxies(), []);
  assert.equal(proxyEgressConfigured(), false);
  assert.equal(pickProxy(), null);
});

test("paid exits come FIRST in the merged list", () => {
  fresh({ paid: `${A} ${B}` }, ["103.237.102.191:11111", "216.125.18.67:3128"]);
  assert.deepEqual(allProxies(), [A, B, F1, F2], "paid must precede free, in env order");
  assert.equal(freeProxyCount(), 2);
  assert.equal(isFreeProxy(F1), true);
  assert.equal(isFreeProxy(A), false);
});

test("the free file tolerates comments and junk but keeps valid host:port", () => {
  fresh({ paid: A }, ["# a comment", "103.237.102.191:11111", "garbage", "216.125.18.67:3128"]);
  assert.equal(freeProxyCount(), 2, "comments and junk must be dropped, not become exits");
});

test("pickProxies never lets a fresh free exit jump the paid pool", () => {
  fresh({ paid: `${A} ${B}` }, ["103.237.102.191:11111", "216.125.18.67:3128"]);
  // A never-served free exit sorts as lastOkAt 0; a naive sort would put it first.
  const order = pickProxies(4);
  assert.deepEqual(order.slice(0, 2), [A, B], "paid exits must be asked first");
  assert.equal(pickProxy(), A, "the single-exit picker must agree with the ordering");
});

test("free tier rises once the paid pool is spent, and it is still bounded", () => {
  fresh({ paid: `${A} ${B}` }, ["103.237.102.191:11111", "216.125.18.67:3128"]);
  noteProxyFailed(A, "refusal"); noteProxyFailed(B, "refusal");
  const order = pickProxies(4);
  assert.deepEqual(order, [F1, F2], "with both paid exits resting, the free tier is next");
});

test("a free refusal rests 12s, not the paid 60s", () => {
  fresh({ paid: A }, ["103.237.102.191:11111"]);
  const t0 = Date.now();
  noteProxyFailed(F1, "refusal");
  const freeLiveNow = liveProxies(t0).includes(F1);
  noteProxyFailed(A, "refusal");
  const paidLiveNow = liveProxies(t0).includes(A);
  assert.equal(freeLiveNow, false, "a refused free exit must rest immediately");
  assert.equal(paidLiveNow, false, "a refused paid exit must rest immediately");
  // 12s later the free exit is back while the paid one is still resting.
  assert.equal(liveProxies(t0 + 13_000).includes(F1), true, "the free exit recovers in ~12s");
  assert.equal(liveProxies(t0 + 13_000).includes(A), false, "the paid exit must wait its 60s");
});

test("a free TRANSPORT failure still earns the full paid penalty", () => {
  fresh({ paid: "" }, ["103.237.102.191:11111"]);
  const t0 = Date.now();
  noteProxyFailed(F1, "transport");
  assert.equal(liveProxies(t0 + 13_000).includes(F1), false,
    "a broken free exit must not be retried in 12s like a merely spent one");
});

test("a serve clears the free exit and it returns to rotation", () => {
  fresh({ paid: "" }, ["103.237.102.191:11111"]);
  noteProxyFailed(F1, "refusal");
  noteProxyServed(F1);
  assert.equal(liveProxies(Date.now()).includes(F1), true);
});

test("a missing free file must not break a working paid pool", () => {
  fresh({ paid: `${A} ${B}` }, null);
  assert.equal(pickProxy(), A);
  assert.equal(freeProxyCount(), 0);
});
