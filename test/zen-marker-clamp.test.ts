
/**
 * The ON-DISK zen gate marker must never hold a row past the upstream's refill.
 *
 * Measured 2026-11-20 on the live marker: `de` was stamped 00:50 UTC and `fl` 00:41 UTC
 * while the daily counter resets at 00:00 UTC - 41-51 minutes of real capacity per row,
 * per day, held closed by a Retry-After header that drifts upward with repeated hits.
 * The in-memory park was already clamped; the marker was the fourth path that was not,
 * so every external prober that reads it (zen_quota_gate.py check --prefix) stayed quiet
 * through the best part of the window.
 *
 * A SHORTER header must still win: that one is genuinely telling us to wait.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import os from "node:os";

// The marker path is resolved from BANSOS_DIR at import time, so point it at a
// scratch dir BEFORE importing the module.
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "zen-gate-"));
process.env.BANSOS_DIR = dir;

const { noteZenQuotaExhausted, noteZenQuotaExhaustedForModel, nextUtcMidnight, zenGateMarkerPath } =
  await import("../src/daemon/zen-gate.js");

const HOUR = 60 * 60_000;

function readMarker(): { until?: number; prefixes?: Record<string, { until: number }> } {
  return JSON.parse(fs.readFileSync(zenGateMarkerPath(), "utf8"));
}

test("a whole-lane close is clamped to the refill instant", () => {
  fs.rmSync(zenGateMarkerPath(), { force: true });
  const before = Date.now();
  // Ask for a day: the header overshoots the real reset.
  noteZenQuotaExhausted(30 * HOUR);

  const { until } = readMarker();
  assert.ok(typeof until === "number", "the marker must carry a deadline");
  const askedMs = until! * 1000 - before;
  const toReset = nextUtcMidnight(before);
  assert.ok(
    askedMs <= toReset + 5_000,
    `marker must not outlive the refill: stamped ${askedMs}ms, reset in ${toReset}ms`,
  );
  assert.ok(askedMs > 60_000, "but it must still close the lane");
});

test("a per-row close is clamped to the refill instant too", () => {
  fs.rmSync(zenGateMarkerPath(), { force: true });
  const before = Date.now();
  noteZenQuotaExhaustedForModel("deepseek-v4.1-flash-free", 30 * HOUR);

  const marker = readMarker();
  const row = marker.prefixes?.de;
  assert.ok(row, "the de row must be recorded");
  const askedMs = row!.until * 1000 - before;
  const toReset = nextUtcMidnight(before);
  assert.ok(
    askedMs <= toReset + 5_000,
    `row must not outlive the refill: stamped ${askedMs}ms, reset in ${toReset}ms`,
  );
});

test("a SHORTER window is honoured as given, not inflated to the reset", () => {
  fs.rmSync(zenGateMarkerPath(), { force: true });
  const before = Date.now();
  noteZenQuotaExhaustedForModel("beam-free", 5 * 60_000);

  const row = readMarker().prefixes?.be;
  assert.ok(row, "the be row must be recorded");
  const askedMs = row!.until * 1000 - before;
  assert.ok(askedMs <= 5 * 60_000 + 5_000, `a short window must not be inflated, got ${askedMs}ms`);
  assert.ok(askedMs > 3 * 60_000, `and must keep its length, got ${askedMs}ms`);
});

test("a row that is already closed keeps the LONGER window", () => {
  fs.rmSync(zenGateMarkerPath(), { force: true });
  noteZenQuotaExhaustedForModel("beam-free", 5 * HOUR);
  const first = readMarker().prefixes?.be!.until;
  // a later retry carrying a shorter header must not shorten the promise
  noteZenQuotaExhaustedForModel("beam-free", 2 * 60_000);
  const second = readMarker().prefixes?.be!.until;
  assert.equal(second, first, "the window is never shortened by a later, smaller answer");
});
