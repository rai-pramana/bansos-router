
/**
 * A stage that refuses a model id must not be asked again on every request.
 *
 * Measured 2026-11-20: `deepseek-v4.1-flash-free` is listed by the stage's
 * /zen/v1/models and then rejected with a 400 on every chat call. Each request paid
 * 1.2-5.7s of stage round trip to re-learn it, on a row whose production bucket was
 * already parked. The memo is per id, in memory, and expires so a stage deploy that
 * adds support is discovered instead of hidden.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

process.env.BANSOS_DIR = fs.mkdtempSync(path.join(os.tmpdir(), "zen-stage-"));
const { createZenStage } = await import("../src/upstreams/zen-stage.js");

test("a refused id is remembered and reported", () => {
  const stage = createZenStage({ baseUrl: "https://dev.opencode.ai" });
  assert.equal(stage.refused("deepseek-v4.1-flash-free"), false, "nothing is refused yet");
  stage.noteRefused("deepseek-v4.1-flash-free");
  assert.equal(stage.refused("deepseek-v4.1-flash-free"), true, "the refusal must stick");
  assert.equal(stage.refused("big-pickle"), false, "the memo is per id");
});

test("the memo expires so a stage deploy is discovered", () => {
  const stage = createZenStage({ baseUrl: "https://dev.opencode.ai" });
  stage.noteRefused("mimo-v2.6-flash-free");
  const realNow = Date.now;
  try {
    // 7h later the memo must be gone: a stage deploy can add support for an id,
    // and a permanent memo would hide it forever.
    Date.now = () => realNow() + 7 * 60 * 60_000;
    assert.equal(stage.refused("mimo-v2.6-flash-free"), false, "a 7h-old memo must expire");
  } finally {
    Date.now = realNow;
  }
});
