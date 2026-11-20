/**
 * zen's `403 FreeTierError` is five different failures behind one status code, and only
 * the message separates them (spec: opencode-unlimited-proxy `docs/free-tier-gates.md`,
 * "Not a gate: the region block"):
 *
 *   | message contains                          | actually        | fixable by request shape? |
 *   |-------------------------------------------|-----------------|--------------------------|
 *   | `can only be used from within OpenCode`   | the four gates  | yes                      |
 *   | `not available in your country`           | region block    | NO                       |
 *   | `FreeUsageLimitError` / usage limit       | quota (429)     | no - per source address  |
 *   | `Upgrade Required`                        | stale client    | bump the client          |
 *   | `Authentication required`                 | credentials     | fix the key              |
 *
 * Treating them as one `refused` is expensive in BOTH directions, which is why this is
 * not cosmetic:
 *   - a REGION BLOCK never clears, so re-probing it every 30 min spends requests on a
 *     refusal that nothing can change;
 *   - a GATE FAILURE is OUR request shape being wrong. Parking it behind a cooldown
 *     turns a bug we can fix into something that looks like a quota problem.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { classifyZen403, ZEN_403_GATE_RE, ZEN_403_REGION_RE } from "../src/daemon/server.js";

test("the region block is recognised, and it is the only terminal one", () => {
  assert.equal(classifyZen403("This model is not available in your country."), "region");
  assert.equal(classifyZen403("FreeTierError: not available in your country"), "region");
});

test("a gate failure is told apart from a region block", () => {
  // This is the one WE can fix: it means our request shape broke a gate.
  assert.equal(
    classifyZen403("Free tier can only be used from within OpenCode"),
    "gate",
  );
});

test("auth and stale-client refusals are named", () => {
  assert.equal(classifyZen403("Authentication required"), "auth");
  assert.equal(classifyZen403("Upgrade Required"), "upgrade");
});

test("an unrecognised refusal stays 'unknown' rather than being guessed", () => {
  assert.equal(classifyZen403("upstream returned HTTP 403"), "unknown");
  assert.equal(classifyZen403(""), "unknown");
});

test("the gate pattern does NOT match a region message (no false positive)", () => {
  // Control: if the gate regex matched everything, the region branch would never fire
  // and a permanent block would be retried forever as if it were our own bug.
  const region = "FreeTierError: not available in your country";
  assert.equal(ZEN_403_GATE_RE.test(region), false);
  assert.equal(ZEN_403_REGION_RE.test("Free tier can only be used from within OpenCode"), false);
});