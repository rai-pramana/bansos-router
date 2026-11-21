/**
 * A park is a PREDICTION, and a wrong prediction must not hide a healthy model.
 *
 * The daemon used to answer every request to a parked model with a synthetic 429 and never
 * ask the upstream again, so a model that had RECOVERED stayed invisible until its
 * deadline — up to a day, now that a yearly budget parks to the next UTC refill. Only a zen
 * quota park had an escape hatch (the on-disk marker); nothing else did.
 *
 * This drives the whole path over HTTP against a stub upstream that flips from 429 to 200:
 * the park must be half-open, the probe must reach the upstream exactly once per interval,
 * and once the upstream answers the model must be plain traffic again.
 */
process.env.BANSOS_PARK_PROBE_MS = "400";

import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { createLogger } from "../src/logger";
import { modelDef, type Upstream } from "../src/upstreams/types";

const { createServer } = await import("../src/daemon/server");
const { RuntimeCatalog } = await import("../src/daemon/catalog");
const { RateLimiter } = await import("../src/daemon/rate-limit");

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function stubUpstream() {
  const state = { mode: "429" as "429" | "200", hits: 0 };
  const server = http.createServer((req, res) => {
    state.hits += 1;
    if (state.mode === "429") {
      res.writeHead(429, { "content-type": "application/json", "retry-after": "60" });
      res.end(JSON.stringify({ error: { message: "API rate limit exceeded", type: "rate_limit" } }));
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({
      model: "stub/model",
      choices: [{ index: 0, message: { role: "assistant", content: "ok from stub" }, finish_reason: "stop" }],
      usage: { prompt_tokens: 5, completion_tokens: 2, total_tokens: 7 },
    }));
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
  const { port } = server.address() as { port: number };
  return { state, url: `http://127.0.0.1:${port}`, close: () => new Promise<void>((r) => server.close(() => r())) };
}

test("a parked model that recovered is served again once the probe interval passes", async () => {
  const stub = await stubUpstream();
  const log = createLogger({ level: "error" });
  const upstream: Upstream = {
    // "zen" is a real UpstreamSource id; the model must be seeded under a source the
    // catalog knows, and the stub only needs to be the place requests land.
    id: "zen",
    // local-openai is the honest kind here: a stub on loopback, no relay ladder to walk.
    kind: "local-openai",
    relayAllowed: false,
    chatUrl: `${stub.url}/v1/chat/completions`,
    async fetchCatalog() { return null; },
    requestHeaders: () => ({}),
  };
  const catalog = new RuntimeCatalog([upstream], log);
  catalog.seed([
    modelDef({
      id: "stub/model",
      name: "stub/model",
      source: "zen",
      reasoning: false,
      contextWindow: 4096,
      maxTokens: 1024,
      input: ["text"],
      compat: { supportsDeveloperRole: false, supportsReasoningEffort: false },
    }),
  ]);
  const server = createServer({
    catalog,
    rateLimiter: new RateLimiter({ limit: 1000, windowMs: 60_000 }),
    port: 0,
    log,
    startedAt: Date.now(),
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
  const { port } = server.address() as { port: number };

  const ask = async () => {
    const started = Date.now();
    const res = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "stub/model", messages: [{ role: "user", content: "hi" }], max_tokens: 8 }),
    });
    await res.text();
    return { status: res.status, ms: Date.now() - started };
  };

  try {
    // 1. the upstream itself refuses -> the model is parked with the upstream's window
    const first = await ask();
    assert.equal(first.status, 429);
    assert.equal(stub.state.hits, 1, "the first request really went upstream");
    assert.equal(catalog.isCoolingDown("stub/model"), true, "a 429 parks the model");
    assert.equal(catalog.isQuotaParked("stub/model"), false, "against its own 1-year row it is a burst");

    // 2. while parked, the answer is synthetic: the upstream is not asked at all
    const parked = await ask();
    assert.equal(parked.status, 429);
    assert.equal(stub.state.hits, 1, "a parked model must not cost an upstream request");
    assert.ok(parked.ms < 100, `the parked answer is local, took ${parked.ms}ms`);

    // 3. the upstream recovers, but we are still inside the probe interval
    stub.state.mode = "200";
    const tooSoon = await ask();
    assert.equal(tooSoon.status, 429, "one probe per interval, not one per request");
    assert.equal(stub.state.hits, 1);

    // 4. the interval passes -> ONE probe goes upstream and the model serves
    await sleep(600);
    const probed = await ask();
    assert.equal(probed.status, 200, "a recovered model must be served, not hidden until the deadline");
    assert.equal(stub.state.hits, 2, "exactly one probe was spent");

    // 5. and it is plain traffic again: no park, no probe clock
    const after = await ask();
    assert.equal(after.status, 200);
    assert.equal(stub.state.hits, 3, "the very next request goes upstream normally");
    assert.equal(catalog.isCoolingDown("stub/model"), false, "the park was cleared by the answer");
  } finally {
    await new Promise<void>((r) => server.close(() => r()));
    await stub.close();
  }
});
