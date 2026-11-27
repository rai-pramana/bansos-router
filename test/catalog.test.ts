import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { RuntimeCatalog } from "../src/daemon/catalog";
import { CATALOG_FILE } from "../src/daemon/state";
import { createLogger } from "../src/logger";
import { modelDef, type Upstream } from "../src/upstreams/types";

function devNull(): NodeJS.WritableStream {
  return { write: () => true } as unknown as NodeJS.WritableStream;
}

function model(id: string) {
  return modelDef({
    id,
    name: id,
    source: "zen",
    reasoning: false,
    contextWindow: 4096,
    maxTokens: 1024,
    input: ["text"],
    compat: { supportsDeveloperRole: false, supportsReasoningEffort: false },
  });
}

test("concurrent refresh() calls share a single in-flight pass", async () => {
  let calls = 0;
  let release: () => void;
  const gate = new Promise<void>((r) => {
    release = r;
  });
  const upstream: Upstream = {
    id: "zen",
    kind: "remote-keyless",
    relayAllowed: false,
    chatUrl: "https://example.invalid/chat/completions",
    async fetchCatalog() {
      calls++;
      await gate;
      return [model("zen/m1")];
    },
    requestHeaders: () => ({}),
  };
  const catalog = new RuntimeCatalog([upstream], createLogger({ level: "error" }));

  const first = catalog.refresh();
  const second = catalog.refresh();
  const third = catalog.refresh();

  // let the async bodies reach the gate; only one fetch may have started
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(calls, 1);

  release!();
  const [r1, r2, r3] = await Promise.all([first, second, third]);
  assert.equal(r1.checked, 1);
  assert.equal(r1.alive, 1);
  assert.equal(r2.alive, 1);
  assert.equal(r3.alive, 1);

  // a later refresh after completion runs a fresh pass
  const after = await catalog.refresh();
  assert.equal(calls, 2);
  assert.equal(after.alive, 1);
});
test("rate-limit cooldown expires on its own and is capped", () => {
  const cat = new RuntimeCatalog([], createLogger({ out: devNull() }));
  const t0 = Date.now();

  cat.markRateLimited("a", 5_000);
  assert.equal(cat.isCoolingDown("a", t0 + 4_000), true);
  assert.equal(cat.isCoolingDown("a", t0 + 6_000), false, "expires without anyone clearing it");

  // no Retry-After: a flat minute
  cat.markRateLimited("b");
  assert.equal(cat.isCoolingDown("b", t0 + 59_000), true);
  assert.equal(cat.isCoolingDown("b", t0 + 61_000), false);

  // A Retry-After inside a DAY is honoured, not floored at 15 minutes.
  //
  // The old rule capped every 429 at a quarter hour, which was wrong in both directions:
  // an hourly limit reopened 45 minutes early, and a YEARLY one (measured 2026-11-21:
  // OVH states x-ratelimit-limit-year: 1 and retry-after 3 512 942s) reopened every 15
  // minutes forever against a model that could not answer until the year turned.
  cat.markRateLimited("c", 6 * 60 * 60_000);
  assert.equal(cat.isCoolingDown("c", t0 + 16 * 60_000), true,
    "a 6h window must not be shortened to 15 minutes");
  assert.equal(cat.isCoolingDown("c", t0 + 7 * 60 * 60_000), false, "it still expires on its own");

  // Longer than a day is a spent QUOTA window, not a burst: the park takes the quota
  // path and is clamped to the next UTC refill, never to the raw 40-day header.
  cat.markRateLimited("d", 3_512_942_000);
  assert.equal(cat.isQuotaParked("d"), true, "a yearly budget is a quota park");
  assert.equal(cat.isCoolingDown("d", t0 + 25 * 60 * 60_000), false,
    "clamped to the next UTC refill, never past a day");

  assert.equal(cat.isCoolingDown("never-limited"), false);
});

test("refresh queries upstreams in parallel, not one after another", async () => {
  const slow = (id: string, ms: number): Upstream => ({
    id,
    kind: "remote-keyless",
    relayAllowed: true,
    chatUrl: `http://${id}`,
    async fetchCatalog() {
      await new Promise((r) => setTimeout(r, ms));
      return [model(`${id}-a`)];
    },
    requestHeaders() {
      return {};
    },
  });

  const cat = new RuntimeCatalog(
    [slow("zen", 120), slow("kilo", 120), slow("llm7", 120)],
    createLogger({ out: devNull() }),
  );
  const started = Date.now();
  await cat.refresh();
  const elapsed = Date.now() - started;

  // serial would be ~360ms; allow generous slack for slow CI
  assert.ok(elapsed < 300, `expected a parallel pass, took ${elapsed}ms`);
  assert.equal(cat.models.length, 3);
});

test("a refused model is parked far longer than a rate-limited one", () => {
  const cat = new RuntimeCatalog([], createLogger({ out: devNull() }));
  const t0 = Date.now();

  cat.markRateLimited("limited");
  cat.markRefused("refused");

  assert.equal(cat.isCoolingDown("limited", t0 + 2 * 60_000), false, "rate limit clears in a minute");
  assert.equal(cat.isCoolingDown("refused", t0 + 2 * 60_000), true);
  assert.equal(cat.isCoolingDown("refused", t0 + 29 * 60_000), true);
  assert.equal(cat.isCoolingDown("refused", t0 + 31 * 60_000), false, "but never permanent");
});

test("a live pass survives a reboot via the catalog snapshot (no egress at boot)", async () => {
  const upstream = (id: string, live: ReturnType<typeof model>[] | null): Upstream => ({
    id,
    kind: "remote-keyless",
    relayAllowed: true,
    chatUrl: `http://${id}`,
    async fetchCatalog() {
      return live;
    },
    requestHeaders() {
      return {};
    },
  });

  const warm = new RuntimeCatalog([upstream("zen", [model("zen/live-1")])], createLogger({ out: devNull() }));
  await warm.refresh();
  const saved = JSON.parse(fs.readFileSync(CATALOG_FILE, "utf8")) as { models: { id: string }[] };
  assert.deepEqual(saved.models.map((m) => m.id), ["zen/live-1"]);

  // cold boot, upstream unreachable: the pins load first, the snapshot wins
  const cold = new RuntimeCatalog([upstream("zen", null)], createLogger({ out: devNull() }));
  cold.seed([model("zen/retired-pin")]);
  assert.equal(cold.loadSnapshot(), true);
  const report = await cold.refresh();
  assert.deepEqual(report.degraded, ["zen"]);
  assert.deepEqual(
    cold.models.map((m) => m.id),
    ["zen/live-1"],
    "the snapshot replaces the zen pins instead of piling up beside them",
  );
});

test("refresh reports which upstreams were unreachable, so boot can retry", async () => {
  let attempts = 0;
  const flaky: Upstream = {
    id: "zen",
    kind: "remote-keyless",
    relayAllowed: false,
    chatUrl: "https://example.invalid/chat/completions",
    async fetchCatalog() {
      attempts++;
      // the network is not up yet on the first pass, as after a reboot
      return attempts === 1 ? null : [model("zen/m1")];
    },
    requestHeaders: () => ({}),
  };
  const catalog = new RuntimeCatalog([flaky], createLogger({ level: "error" }));
  catalog.seed([model("zen/seeded")]);

  const first = await catalog.refresh();
  assert.deepEqual(first.unreachable, ["zen"], "a null catalog is reported, not just logged");
  assert.equal(first.degraded.length, 1);
  assert.ok(catalog.resolve("zen/seeded"), "the seeded model stays while the upstream is down");

  const second = await catalog.refresh();
  assert.deepEqual(second.unreachable, [], "a reachable pass clears the retry signal");
  assert.ok(catalog.resolve("zen/m1"));
});
