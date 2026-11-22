/**
 * URnetwork gets its own rung, between the harvested free list and the relay walk.
 *
 * The placement is measured, not chosen: on kilo the same exits that answer 200 in
 * 3.7-4.1s are worth asking before a walk that would spend an address's quota, while
 * on zen production four distinct URnetwork residential exits answered
 * 429 FreeUsageLimitError in the same minutes our relays answered 200. A rung that is
 * free and fast on one target and pure latency on another has to be gated by target,
 * not pushed in front of everything.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";

const egress = fs.readFileSync(path.join(import.meta.dirname, "..", "src", "relay", "egress.ts"), "utf8");
const pool = fs.readFileSync(path.join(import.meta.dirname, "..", "src", "relay", "proxy-egress.ts"), "utf8");

test("the URnetwork list is a rung of its own, not part of the free or paid tier", () => {
  assert.match(pool, /function configuredUrProxies\(\): string\[\] \{/,
    "URnetwork needs its own reader");
  assert.match(pool, /process\.env\.BANSOS_PROXY_EGRESS_UR/,
    "the rung must be configured by its own variable");
  assert.match(pool, /!paid\.includes\(url\) && !ur\.includes\(url\) && freeProxies\(\)\.includes\(url\)/,
    "a UR exit must not be mistaken for a free exit - the penalty shapes differ");
  assert.match(pool, /export function isUrProxy\(url: string\): boolean \{/,
    "the ladder needs to address the rung");
});

test("the pool orders free exits first, then URnetwork, then the paid pool", () => {
  // Order in `allProxies` is the order `pickProxies` hands out, and that is what the
  // ladder walks. URnetwork answering in 3.7-4.1s must not jump ahead of a harvested
  // exit, and must not be spent as if it were metered.
  const body = pool.slice(pool.indexOf("export function allProxies()"), pool.indexOf("export function isFreeProxy"));
  const free = body.indexOf("for (const f of free)");
  const ur = body.indexOf("configuredUrProxies()");
  const paid = body.indexOf("configuredProxies()");
  assert.ok(free > -1 && ur > -1 && paid > -1, "all three groups must be present");
  assert.ok(free < ur && ur < paid, "free -> URnetwork -> paid, in that order");
});

test("the rung sits after the free tier and before the walk, gated on IP-bucket targets", () => {
  const freeBlock = egress.indexOf('markIdentitySpent("free", u.origin, model);');
  const urBlock = egress.indexOf('await proxyAttempt(targetUrl, init, u, model, urBudget, "ur")');
  const walk = egress.indexOf("The FIRST candidate goes alone");
  assert.ok(freeBlock > -1 && urBlock > -1 && walk > -1, "all three anchors must exist");
  assert.ok(freeBlock < urBlock, "URnetwork is asked AFTER the harvested free list");
  assert.ok(urBlock < walk, "and BEFORE the relay walk");
  assert.match(egress, /if \(IP_BUCKET_TARGETS\.has\(u\.origin\) && urProxyCount\(\) > 0/,
    "zen is not an IP-bucket target, so the rung must never be asked there");
  assert.match(egress, /!identitySpent\("ur", u\.origin, model\)/,
    "one real attempt must bench the rung for the row, like the free tier");
});

test("URnetwork attempts do not consult the shared availability probe", () => {
  // The probe tests ONE exit. With 5 hosted proxies (two of ours hung for 25s at
  // creation) a single dead pick would report the whole rung dead for the negative
  // TTL - the same bug that cost the free tier 2.7s vs 13s on 2026-11-22.
  assert.match(egress, /if \(tier !== "free" && tier !== "ur" && !\(await proxyEgressAvailable\(\)\)\) return null;/,
    "the probe must be skipped for this rung too");
});
