import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { demoteSpentFamilies, probeIsWorthIt, relayFamily } from "../src/relay/egress";

// The walk paid 6-7 refusals per request on a spent model because `penalized()`
// removes the address that answered 429 while leaving its family siblings in
// place. These cases pin the ordering rule that fixes it.
const V = (n: number) => `https://bansos-relay-x${n}.vercel.app`;
const A = (n: number) => `https://relay-demo.abasthan.app/r${n}`;
const C = "https://bansos-relay-ko4fpnb0-rai-pramana.cloady.io";

describe("demoteSpentFamilies", () => {
  it("keeps the list untouched when no family reached the bar", () => {
    const urls = [V(1), V(2), A(1)];
    assert.deepEqual(demoteSpentFamilies(urls, [V(9), V(8)]), urls);
  });

  it("moves a family with 3 spent addresses behind a fresh one", () => {
    const urls = [V(1), V(2), V(3), A(1)];
    assert.deepEqual(demoteSpentFamilies(urls, [V(7), V(8), V(9)]), [A(1), V(1), V(2), V(3)]);
  });

  it("order inside each group is preserved", () => {
    const urls = [V(1), A(1), V(2), A(2), V(3), C];
    assert.deepEqual(demoteSpentFamilies(urls, [V(7), V(8), V(9)]), [A(1), A(2), C, V(1), V(2), V(3)]);
  });

  it("several spent families are demoted together", () => {
    const urls = [V(1), A(1), V(2), A(2), V(3), A(3), C];
    assert.deepEqual(demoteSpentFamilies(urls, [V(7), V(8), V(9), A(7), A(8), A(9)]), [
      C,
      V(1),
      A(1),
      V(2),
      A(2),
      V(3),
      A(3),
    ]);
  });

  it("everything demoted returns the original list unchanged", () => {
    const urls = [V(1), V(2)];
    assert.deepEqual(demoteSpentFamilies(urls, [V(7), V(8), V(9)]), urls);
  });

  it("empty evidence and single-candidate lists are no-ops", () => {
    assert.deepEqual(demoteSpentFamilies([V(1), A(1)], []), [V(1), A(1)]);
    assert.deepEqual(demoteSpentFamilies([V(1)], [V(7), V(8), V(9)]), [V(1)]);
  });

  it("the bar is configurable and still counts distinct addresses", () => {
    const urls = [V(1), A(1)];
    assert.deepEqual(demoteSpentFamilies(urls, [V(7), V(8)], 2), [A(1), V(1)]);
  });

  it("relayFamily groups the whole Vercel fleet and splits the rest by host", () => {
    assert.equal(relayFamily(V(1)), relayFamily(V(2)));
    assert.notEqual(relayFamily(A(1)), relayFamily(C));
  });
});

describe("probeIsWorthIt", () => {
  // The probe only saves the cost of uploading the body, so a small body must
  // never pay for one: 8-token requests paid probe + real on every call and sat
  // at 9.1-11.0s while the same body answered in 0.6-1.2s directly.
  it("never probes a small body, however many refusals are known", () => {
    assert.equal(probeIsWorthIt(2_000, 40, true), false);
    assert.equal(probeIsWorthIt(0, 40, true), false);
  });

  it("probes a large body once refusals are evidence for this row", () => {
    assert.equal(probeIsWorthIt(200_000, 3, true), true);
    assert.equal(probeIsWorthIt(200_000, 2, true), false);
  });

  it("never probes a target that is not per-request metered", () => {
    assert.equal(probeIsWorthIt(200_000, 40, false), false);
  });
});
