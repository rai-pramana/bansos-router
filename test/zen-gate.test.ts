import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

// The zen-gate module reads BANSOS_DIR at import time, so the marker lives
// under a temp HOME for these tests.
const TMP_HOME = fs.mkdtempSync(path.join(os.tmpdir(), "zen-gate-test-"));
process.env.BANSOS_DIR = path.join(TMP_HOME, ".bansos");

const {
  noteZenQuotaExhausted,
  noteZenQuotaExhaustedForModel,
  noteZenQuotaRecovered,
  nextUtcMidnight,
  zenQuotaClosedForMs,
  zenQuotaClosedForModel,
  zenQuotaReasonForModel,
  zenRowPrefix,
} = await import("../src/daemon/zen-gate");

const MARKER = path.join(process.env.BANSOS_DIR!, "logs", ".zen-quota.json");

function readMarker(): Record<string, unknown> {
  return JSON.parse(fs.readFileSync(MARKER, "utf8"));
}

test("a quota rejection closes the probe lane for the upstream's own window", () => {
  noteZenQuotaExhausted(6 * 60 * 60_000, "test exhaustion");
  const marker = readMarker();
  assert.equal(marker.freeze, false);
  assert.equal(marker.source, "bansosd");
  // The window is CLAMPED to the next UTC refill, so the only honest assertion is that
  // it is closed and that it never outlives the refill. A fixed "> 5.9h" from a 6h
  // request really asserted the wall clock: it failed for the last ~6 hours of every UTC
  // day, when the clamp is shorter than the request.
  const remaining = Number(marker.until) * 1000 - Date.now();
  assert.ok(remaining > 0, `the lane must be closed, got ${remaining}ms`);
  assert.ok(
    remaining <= 6 * 60 * 60_000 + 1_000,
    `the window must not exceed what was asked, got ${remaining}ms`,
  );
  assert.ok(
    remaining <= nextUtcMidnight() + 2_000,
    `the window must never outlive the UTC refill, got ${remaining}ms`,
  );
});

test("the marker uses epoch SECONDS so zen_quota_gate.py can read it", () => {
  // A fresh marker: the rule "a shorter window never shortens an existing one"
  // would otherwise keep the 6h window from the previous test.
  fs.rmSync(MARKER, { force: true });
  noteZenQuotaExhausted(60_000);
  const marker = readMarker();
  // zen_quota_gate.py compares marker["until"] against `date +%s` (seconds).
  const delta = Number(marker.until) - Math.floor(Date.now() / 1000);
  assert.ok(delta > 30 && delta <= 61, `until must be epoch seconds ~60s ahead, got ${delta}`);
});

test("a later, longer window wins and a shorter one never shortens it", () => {
  // A LONGER request only wins when it fits before the refill; past that the clamp makes
  // both requests land on the same instant, so asserting "12h > 6h" was really asserting
  // the wall clock. Compare against the clamp, not against a fixed number of hours.
  noteZenQuotaExhausted(6 * 60 * 60_000);
  const long = Number(readMarker().until);
  noteZenQuotaExhausted(60_000);
  assert.equal(Number(readMarker().until), long, "a shorter window must not shorten the gate");
  // Whatever the clamp leaves, a shorter notice can never move it, and a longer one may
  // only extend it up to the refill ceiling.
  noteZenQuotaExhausted(12 * 60 * 60_000);
  const extended = Number(readMarker().until);
  assert.ok(extended >= long, "a longer window never shortens the gate");
  assert.ok(
    extended * 1000 - Date.now() <= nextUtcMidnight() + 2_000,
    "but it still never outlives the UTC refill",
  );
});

test("a successful zen request reopens the lane", () => {
  noteZenQuotaExhausted(60_000);
  assert.ok(fs.existsSync(MARKER));
  noteZenQuotaRecovered();
  assert.equal(fs.existsSync(MARKER), false, "the marker is removed so the lane is open again");
});

test("a deliberate freeze is never touched by the daemon", () => {
  fs.mkdirSync(path.dirname(MARKER), { recursive: true });
  fs.writeFileSync(
    MARKER,
    JSON.stringify({ until: 4102444800, freeze: true, reason: "human freeze" }),
  );
  noteZenQuotaExhausted(60_000);
  assert.equal(readMarker().freeze, true, "the freeze survives an exhaustion notice");
  assert.equal(readMarker().reason, "human freeze");
  noteZenQuotaRecovered();
  assert.equal(readMarker().freeze, true, "the freeze survives a recovery notice");
  assert.ok(fs.existsSync(MARKER));
});

test("nextUtcMidnight lands on the next 00:00 UTC", () => {
  const now = Date.UTC(2026, 9, 24, 23, 30, 0);
  const delta = nextUtcMidnight(now);
  assert.equal(delta, 30 * 60_000);
  const iso = new Date(now + delta).toISOString();
  assert.equal(iso, "2026-10-25T00:00:00.000Z");
});

test("the closed window is readable so a restart does not forget the park", () => {
  // The daemon's per-model park lives in memory; only this window survives a
  // restart. It must report the REMAINING time, so boot code can re-park for
  // exactly what is left instead of starting from zero (a wasted round trip)
  // or from a fresh full day (a park that outlives the real refill).
  // Prior tests can leave a FROZEN marker behind, which deliberately makes an
  // exhaustion notice a no-op; start from a clean, unfrozen lane.
  fs.rmSync(MARKER, { force: true });
  noteZenQuotaExhausted(6 * 60 * 60_000, "restart test");
  const remaining = zenQuotaClosedForMs();
  // `until` is stored as ceil(epoch seconds), so a fresh window can read up to
  // one second PAST the requested length; anything meaningfully longer would
  // mean the window was re-stamped from now instead of from the refill moment.
  // The window is CLAMPED to the next UTC refill, so a fixed "> 5.9h" from a 6h request
  // asserted the wall clock and failed for the last ~6 hours of every UTC day.
  assert.ok(remaining > 0, `the lane must be closed, got ${remaining}`);
  assert.ok(remaining <= 6 * 60 * 60_000 + 1_000, `unexpected window ${remaining}`);
  assert.ok(remaining <= nextUtcMidnight() + 2_000, `the window must never outlive the refill, got ${remaining}`);

  // Past the deadline it reports open, so the lane cannot stay closed forever.
  assert.equal(zenQuotaClosedForMs(Date.now() + 7 * 60 * 60_000), 0);

  // No marker at all is an open lane, not an error.
  noteZenQuotaRecovered();
  assert.equal(zenQuotaClosedForMs(), 0);
});

test("a human freeze leaves the closed-window question to the human", () => {
  fs.mkdirSync(path.dirname(MARKER), { recursive: true });
  fs.writeFileSync(MARKER, JSON.stringify({ until: 4102444800, freeze: true, reason: "human freeze" }));
  // A freeze is a human decision, not a measured refill moment: reporting it as
  // a closed window would let boot code re-park every zen model indefinitely.
  assert.equal(zenQuotaClosedForMs(), 0);
  noteZenQuotaRecovered();
  fs.unlinkSync(MARKER);
});

// The upstream meters (egress IP, the model's FIRST TWO CHARACTERS) as
// separate daily rows, so "bi" and "ne" are different budgets with different
// refill states.
//
// A single global window closed every zen model when ANY one of them was
// spent. That was not merely conservative - it was functionally broken:
//
//   while the lane was closed the daemon never re-probed production, so the
//   per-prefix spent evidence for that row was never collected, so the daemon
//   could not learn the row was closed, so it walked the dead addresses again
//   on every request (measured 2026-10-31: a 24s walk for a row the upstream
//   had already reported as spent).
test("a spent row closes only ITS OWN row, not the whole lane", () => {
  fs.rmSync(MARKER, { force: true });
  noteZenQuotaExhaustedForModel("nemotron-3.5-lightning-free", 6 * 60 * 60_000, "ne row spent");

  // The exhausted row is closed. The window is clamped to the UTC refill, so assert the
  // contract (closed, and no longer than the refill) rather than a fixed number of hours,
  // which for a 6h request only holds for the first ~18 hours of each UTC day.
  const rowLeft = zenQuotaClosedForModel("nemotron-3.5-lightning-free");
  assert.ok(rowLeft > 0, "the exhausted row must be closed for the upstream's window");
  assert.ok(
    rowLeft <= nextUtcMidnight() + 2_000,
    `the closed window must never outlive the refill, got ${rowLeft}`,
  );

  // A DIFFERENT row is untouched: it still has its own budget.
  assert.equal(
    zenQuotaClosedForModel("big-pickle"),
    0,
    "another row must not be closed by a different row's exhaustion",
  );
  assert.equal(
    zenQuotaClosedForModel("muse-spark-1.3-contributor-free"),
    0,
    "another row must not be closed by a different row's exhaustion",
  );

  // The reason travels with the row that carries it.
  assert.equal(zenQuotaReasonForModel("nemotron-3.5-lightning-free"), "ne row spent");
  assert.equal(zenQuotaReasonForModel("big-pickle"), undefined);
});

test("the row prefix is the model's first two characters", () => {
  assert.equal(zenRowPrefix("big-pickle"), "bi");
  assert.equal(zenRowPrefix("beam-free"), "be");
  assert.equal(zenRowPrefix("nemotron-3.5-lightning-free"), "ne");
  // Two ids sharing a prefix are ONE upstream row.
  assert.equal(zenRowPrefix("big-pickle"), zenRowPrefix("big-pickle-v2"));
});

test("a success on one row reopens only that row", () => {
  fs.rmSync(MARKER, { force: true });
  noteZenQuotaExhaustedForModel("big-pickle", 6 * 60 * 60_000, "bi spent");
  noteZenQuotaExhaustedForModel("nemotron-3.5-lightning-free", 6 * 60 * 60_000, "ne spent");

  noteZenQuotaRecovered("big-pickle");

  assert.equal(zenQuotaClosedForModel("big-pickle"), 0, "the recovered row is open again");
  assert.ok(
    zenQuotaClosedForModel("nemotron-3.5-lightning-free") > 0,
    "a success on one row must not reopen a row the upstream still reports as spent",
  );
});

test("the legacy global window still closes the whole lane", () => {
  // A human's "close the whole lane" (zen_quota_gate.py set) must keep
  // working: the per-prefix entries are an ADDITION, not a replacement.
  fs.rmSync(MARKER, { force: true });
  noteZenQuotaExhausted(6 * 60 * 60_000, "manual whole-lane close");
  assert.ok(zenQuotaClosedForModel("big-pickle") > 0, "the global window applies to every row");
  assert.ok(zenQuotaClosedForModel("nemotron-3.5-lightning-free") > 0);
});
