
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

// A refusal must survive a restart, or the catalogue re-advertises a dead id on every
// boot and the first caller pays the round trip again. Measured 2026-11-21: the id was
// listed in /v1/models after each restart and answered 400 in 2.2-3.7s.
test("a refusal survives a restart", async () => {
  const first = createZenStage({ baseUrl: "https://dev.opencode.ai" });
  first.noteRefused("deepseek-v4.1-flash-free");
  // The write is queued behind a promise chain; let it land.
  await new Promise((r) => setTimeout(r, 50));

  const second = createZenStage({ baseUrl: "https://dev.opencode.ai" });
  assert.equal(second.refused("deepseek-v4.1-flash-free"), true,
    "a fresh process must remember the refusal, so the catalogue stays honest");
  assert.equal(second.refused("big-pickle"), false, "and only that id");
});

// The persisted file must not outlive the TTL: a stage deploy that adds support has to
// be discovered.
test("a persisted refusal older than the TTL is forgotten on load", async () => {
  const stage = createZenStage({ baseUrl: "https://dev.opencode.ai" });
  const file = path.join(process.env.BANSOS_DIR!, "zen-stage-refused.json");
  fs.writeFileSync(file, JSON.stringify({
    at: { "mimo-v2.6-flash-free": Date.now() - 7 * 60 * 60_000 },
  }));
  const reloaded = createZenStage({ baseUrl: "https://dev.opencode.ai" });
  assert.equal(reloaded.refused("mimo-v2.6-flash-free"), false,
    "a 7h-old persisted refusal must be dropped on load");
});
