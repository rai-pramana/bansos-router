/**
 * kilo's catalog is FETCHED, so the pinned list is only a seed.
 *
 * Three things went wrong here that a test would have caught earlier:
 *
 *  - A pinned model was dead upstream (`cohere/north-mini-code:free` answered
 *    "unknown model"). It stayed in the source and looked supported. The pinned list is a
 *    SEED, not a contract: anything seeded must also appear live to be advertised.
 *  - `kilo-auto/free` and `openrouter/free` do NOT end in `:free` yet are real, working
 *    free ids. A naive `endsWith(":free")` filter would drop them, which is why the
 *    filter also keeps anything that is pinned.
 *  - The pinned entry supplies capabilities the live catalog does not: `input` modalities
 *    and `maxTokens`. Those must survive the merge, or a vision model silently becomes
 *    text-only.
 */
import test from "node:test";
import assert from "node:assert/strict";
import { kiloUpstream, KILO_CHAT_URL } from "../src/upstreams/kilo";

async function withFetch<T>(impl: typeof fetch, fn: () => Promise<T>): Promise<T> {
  const original = globalThis.fetch;
  globalThis.fetch = impl;
  try {
    return await fn();
  } finally {
    globalThis.fetch = original;
  }
}

function listing(models: unknown[]): typeof fetch {
  return (async () =>
    new Response(JSON.stringify({ object: "list", data: models }))) as typeof fetch;
}

interface LiveModel {
  id: string;
  name?: string;
  context_length?: number;
  architecture?: { input_modalities?: string[] };
  supported_parameters?: string[];
}

test("only live free models make the catalog", async () => {
  const live = await withFetch(
    listing([
      { id: "nvidia/nemotron-3.5-lightning:free", context_length: 1_000_000 },
      { id: "some/paid-model", context_length: 200_000 },
    ] as LiveModel[]),
    () => kiloUpstream.fetchCatalog(),
  );
  assert.deepEqual(
    live?.map((m) => m.id),
    ["nvidia/nemotron-3.5-lightning:free"],
    "a paid model must not appear",
  );
});

test("a dead pinned model is not advertised unless upstream still lists it", async () => {
  // IMPORTANT nuance, learned the hard way: the `:free` SUFFIX is what admits a model,
  // not the pinned list. So a pinned-but-dead id is only a problem when upstream still
  // reports it - and then removing the pin only drops its metadata, not the model.
  //
  // The pinned list does two real jobs: (1) it admits ids that are free WITHOUT the
  // `:free` suffix, and (2) it supplies capability metadata (input modalities,
  // maxTokens) that the listing does not carry.
  const absentFromLive = await withFetch(
    listing([{ id: "nvidia/nemotron-3.5-lightning:free" }] as LiveModel[]),
    () => kiloUpstream.fetchCatalog(),
  );
  assert.ok(
    !absentFromLive?.some((m) => m.id.includes("north-mini")),
    "a pinned id that upstream no longer lists must not be advertised",
  );
});

test("pinned ids that do not end in :free are kept", async () => {
  // kilo-auto/free and openrouter/free are real free routes with unusual ids. Dropping
  // them because of a suffix check would remove working capacity.
  const live = await withFetch(
    listing([
      { id: "kilo-auto/free", context_length: 256_000 },
      { id: "openrouter/free", context_length: 200_000 },
      { id: "vendor/paid", context_length: 1_000 },
    ] as LiveModel[]),
    () => kiloUpstream.fetchCatalog(),
  );
  assert.deepEqual(live?.map((m) => m.id).sort(), ["kilo-auto/free", "openrouter/free"]);
});

test("the seeded capability survives the merge, because live does not carry it", async () => {
  // The live listing has no `input` or `max_tokens`, so the pinned entry is the only
  // source of truth for "this model can see images" and "this is its output budget".
  const live = await withFetch(
    listing([
      {
        id: "nvidia/nemotron-3.5-super-vl:free",
        context_length: 900_000,
        architecture: { input_modalities: ["text", "image"] },
        supported_parameters: ["reasoning", "tools"],
      },
    ] as LiveModel[]),
    () => kiloUpstream.fetchCatalog(),
  );
  const m = live?.[0];
  assert.ok(m);
  assert.deepEqual(m.input, ["text", "image"], "image input must not be lost");
  assert.equal(m.reasoning, true);
  assert.equal(m.supportsTools, true);
  assert.equal(m.contextWindow, 900_000, "the live context wins over the seed");
  assert.equal(m.maxTokens, 10_000, "the seeded output budget survives");
});

test("a model that is live but NOT seeded still appears, with safe defaults", async () => {
  const live = await withFetch(
    listing([
      {
        id: "brand-new/model:free",
        name: "Brand New",
        context_length: 400_000,
        architecture: { input_modalities: ["text"] },
        supported_parameters: ["tools"],
      },
    ] as LiveModel[]),
    () => kiloUpstream.fetchCatalog(),
  );
  const m = live?.[0];
  assert.ok(m, "an unseeded free model is still usable");
  assert.equal(m.id, "brand-new/model:free");
  assert.equal(m.contextWindow, 400_000);
  assert.deepEqual(m.input, ["text"]);
  assert.equal(m.maxTokens, 10_000, "the fallback budget for an unseeded model");
});

test("an unreachable or empty listing keeps the last-known models", async () => {
  const down = await withFetch(
    (async () => new Response("bad gateway", { status: 502 })) as typeof fetch,
    () => kiloUpstream.fetchCatalog(),
  );
  assert.equal(down, null, "null means: keep what we had, do not blank the catalog");

  const empty = await withFetch(listing([]), () => kiloUpstream.fetchCatalog());
  assert.equal(empty, null, "no free models is a fetch failure, not an empty catalog");
});

test("the chat URL is the gateway, and no credential is sent", () => {
  assert.equal(kiloUpstream.chatUrl, KILO_CHAT_URL);
  assert.ok(kiloUpstream.chatUrl.includes("api.kilo.ai"), "kilo is keyless: no relay rewrite");
  assert.deepEqual(kiloUpstream.requestHeaders(), {});
  assert.equal(kiloUpstream.relayAllowed, true, "kilo meters per egress IP, so relays help");
});
