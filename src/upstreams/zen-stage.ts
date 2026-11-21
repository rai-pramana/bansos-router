import { ZEN_MODELS, zenUpstream } from "./zen";
import type { ModelDef, Upstream } from "./types";
import path from "node:path";
import { BANSOS_DIR, readJson, writeJsonAtomic } from "../daemon/state";

// The stage's id list survives a restart on disk. Without it a cold boot that
// reaches systemd before DNS is up publishes NOTHING under the `zen-stage`
// label and every slot pointing at it answers "unknown model" until the first
// successful refresh, which nothing triggers on its own. Measured 2026-11-04:
// daemon up at 00:20:27 with an empty list, labels appeared at 00:50 only after
// an unrelated request forced a refetch.
const IDS_FILE = path.join(BANSOS_DIR, "zen-stage-ids.json");

// The ids the stage itself REFUSED at the model level, with the instant of the refusal.
//
// "It is in the catalogue" is not "it can answer": the stage lists ids it then rejects
// with a 400 whose body reads "The supported API...". Measured 2026-11-20:
// `deepseek-v4.1-flash-free` is listed by /zen/v1/models and rejected on every chat
// call.
//
// Persisted, unlike the routing memo below, because the CATALOGUE has to be honest on
// the first request after a boot. In memory only, every restart re-advertised the dead
// id and the first caller paid 2.2-3.7s learning the same 400 again. The 6h TTL is the
// same window either way, so persisting it hides a newly fixed id for no longer than
// not persisting it did.
const REFUSED_FILE = path.join(BANSOS_DIR, "zen-stage-refused.json");

// The zen STAGE deployment.
//
// opencode.ai runs the same console code on several stages. Upstream
// infra/stage.ts maps them:
//
//     production -> opencode.ai
//     dev        -> dev.opencode.ai
//     <other>    -> <other>.dev.opencode.ai
//
// Every stage is a separate SST app with its own database (sst.config.ts
// picks the "opencode-dev" AWS profile for every non-production stage), so
// every stage has its OWN free-tier bucket.
//
// Why production is exhausted while the stage still answers:
// the upstream limiter keys the daily bucket on the request's `x-real-ip`
// header (util_handler.ts:99 -> util_ipRateLimiter.ts:22), falling back to
// the literal "unknown" only when that header is ABSENT. The fleet handler
// strips x-real-ip from the inbound request (bansos-relay/api/index.js:30),
// so the edge stamps the RELAY's own egress address there
// (inference-ip.ts: cf-connecting-ip). One relay = one address = one bucket.
//
// Measured 2026-10-29:
//   * 160 relay URLs -> 159 distinct egress addresses;
//   * one relay URL -> one stable egress address (100.52.203.58, 60/60 calls
//     on it), so a relay is a bucket, not a lottery;
//   * address A answered 2446 requests then 429'd while address B was
//     polled 193 times in the same window and kept answering 200 - so the
//     rows are PER ADDRESS;
//   * the bucket is also split PER MODEL, keyed by the FIRST TWO CHARACTERS
//     of the id (util_ipRateLimiter.ts:25), so "deepseek-*" ids share one
//     row and "bi" (big-pickle) / "be" (beam-free) are different rows;
//   * the row resets at 00:00 UTC (retry-after points there).
//
// So production is not a single shared bucket - it is 159 buckets that each
// fill up. The stage is the same thing with a different database, so its
// buckets are a separate row set entirely.
//
// The stage is the SAME product and the SAME model ids (big-pickle,
// muse-spark-1.3-contributor-free). It is a transport change, not a provider
// change, so it keeps the zen lane pure: a zen id is still answered by
// opencode's own console, never by a different provider under that id.
//
// What it is NOT: a way to get more model ids. The stage publishes its own
// catalog, and an id it does not carry answers "Model is unavailable" (400).
// Only the ids the stage actually serves are usable there.

export interface ZenStageConfig {
  // base url of the stage deployment, e.g. "https://dev.opencode.ai"
  baseUrl: string;
  // how long the stage's model list stays trusted before it is refetched
  ttlMs?: number;
}

export interface ZenStageHandle {
  upstream: Upstream;
  // resolve the stage's model list (network call, cached); call before using
  ready(): Promise<void>;
  // does the stage serve this model id?
  serves(id: string): boolean;
  // the stage's ids that this daemon already knows (the ones it may publish)
  ids(): string[];
  // the catalog entry for a stage-served id
  describe(id: string): ModelDef | undefined;
  // Has the stage already REFUSED this id at the model level?
  //
  // "It is in the catalog" is not "it can answer": the stage lists ids it then
  // rejects with a 400 whose body reads "The supported API..." - measured
  // 2026-11-20, `deepseek-v4.1-flash-free` is listed by /zen/v1/models and then
  // rejected on every chat call. Without this memo the daemon paid 1.2-5.7s per
  // request to re-learn the same refusal, on every request, forever.
  refused(id: string): boolean;
  // Record a model-level refusal (a 400/404 for this id, not a 429).
  noteRefused(id: string): void;
}

// The ids this daemon already has a registry entry for. A stage id outside
// this set is not published: the daemon would have no metadata (context
// window, modalities, wire) for it.
const KNOWN = new Map(ZEN_MODELS.map((m) => [m.id, m]));

export function createZenStage(cfg: ZenStageConfig): ZenStageHandle {
  const base = cfg.baseUrl.replace(/\/+$/, "");
  const ttl = cfg.ttlMs ?? 10 * 60_000;
  let served = new Set<string>();
  let fetchedAt = 0;
  let inflight: Promise<void> | null = null;

  // Seed from the last known list so the label is publishable on the very first
  // tick after a restart. Stale ids are harmless: the stage answers 400 for an
  // id it no longer carries, and the next refresh replaces this set.
  const cached = readJson<{ ids?: string[] }>(IDS_FILE);
  for (const id of cached?.ids ?? []) if (KNOWN.has(id)) served.add(id);

  async function refresh(): Promise<void> {
    try {
      // The catalog lookup is quota-free (it answers 200 even when the pool
      // is empty), so it is safe to call on a timer.
      const res = await fetch(`${base}/zen/v1/models`, {
        headers: zenUpstream.requestHeaders(),
        signal: AbortSignal.timeout(10_000),
      });
      if (!res.ok) return;
      const data = (await res.json()) as { data?: Array<{ id?: string }> };
      const ids = new Set((data.data ?? []).map((m) => m.id ?? "").filter(Boolean));
      if (ids.size === 0) return;
      served = ids;
      fetchedAt = Date.now();
      try {
        writeJsonAtomic(IDS_FILE, { savedAt: fetchedAt, ids: [...ids] }, 0);
      } catch {
        // a cache write failure must not fail the refresh itself
      }
    } catch {
      // keep the last known list: an unreachable stage must not unpublish
      // the ids it served a minute ago
    }
  }

  async function ready(): Promise<void> {
    if (Date.now() - fetchedAt < ttl && served.size > 0) return;
    if (inflight) return inflight;
    inflight = refresh().finally(() => {
      inflight = null;
    });
    return inflight;
  }

  // Ids the stage itself refused at the model level, with the instant the memo
  // expires. Kept in memory only: a stage deploy can add support for an id, and
  // a memo that survived restarts would hide it until the file aged out.
  //
  // 6h, not the daily refill: the refusal is about the stage's own routing table,
  // not about a quota, so it changes when the stage is deployed - not at midnight.
  const REFUSAL_TTL_MS = 6 * 60 * 60_000;
  const refusedAt = new Map<string, number>();
  const cachedRefusals = readJson<{ at?: Record<string, number> }>(REFUSED_FILE);
  for (const [id, at] of Object.entries(cachedRefusals?.at ?? {})) {
    // Drop entries already past the TTL: a stage deploy may have fixed the id, and a
    // file that never forgets would hide it forever.
    if (typeof at === "number" && Date.now() - at < REFUSAL_TTL_MS) refusedAt.set(id, at);
  }
  let refusalWriteChain: Promise<void> = Promise.resolve();
  const persistRefusals = (): void => {
    // Serialised: two refusals in flight must not interleave into a corrupt file.
    refusalWriteChain = refusalWriteChain.then(() => {
      const at: Record<string, number> = {};
      for (const [id, when] of refusedAt) at[id] = when;
      try {
        writeJsonAtomic(REFUSED_FILE, { at }, 0);
      } catch {
        // a cache write failure must not fail the request that learned the refusal
      }
    });
  };
  const isRefused = (id: string): boolean => {
    const at = refusedAt.get(id);
    if (at === undefined) return false;
    if (Date.now() - at < REFUSAL_TTL_MS) return true;
    refusedAt.delete(id);
    return false;
  };

  const upstream: Upstream = {
    id: "zen-stage",
    kind: "remote-keyless",
    // The stage IS reachable through the relay fleet, and that is the point.
    //
    // The upstream limiter keys its daily bucket on the request's x-real-ip
    // (util_ipRateLimiter.ts:22) and the edge stamps the RELAY's egress
    // address there when the client does not send x-real-ip itself
    // (inference-ip.ts). The fleet handler strips x-real-ip, so every relay
    // gets its OWN bucket.
    //
    // The stage is a SEPARATE deployment with its own database, so those
    // buckets are virgin: measured, the same relay answered 429 on
    // opencode.ai and 200 with billing_source=free on dev.opencode.ai in the
    // same minute. Routing the stage through the fleet therefore turns one
    // bucket into 166.
    relayAllowed: true,
    chatUrl: `${base}/inference/openai/v1/chat/completions`,
    responsesUrl: `${base}/inference/openai/v1/responses`,

    async fetchCatalog(): Promise<ModelDef[] | null> {
      // The stage decides WHICH ids it can serve; it does not publish new
      // models. An id the daemon does not know is not usable here.
      const out: ModelDef[] = [];
      for (const id of served) {
        const known = KNOWN.get(id);
        if (known) out.push(known);
      }
      return out.length > 0 ? out : null;
    },

    requestHeaders(model, callerHeaders) {
      // The stage speaks the same console contract as production: same
      // session identity, same fingerprint headers, same body shape.
      return zenUpstream.requestHeaders(model, callerHeaders);
    },

    transformRequestBody(body, model) {
      return zenUpstream.transformRequestBody!(body, model);
    },
  };

  return {
    upstream,
    ready,
    serves: (id) => served.has(id),
    // Publish only what the stage ACTUALLY answers.
    //
    // "In the catalog" is not "can answer": the stage lists ids it then rejects with a
    // 400 whose body reads "The supported API...". Measured 2026-11-21:
    // `deepseek-v4.1-flash-free` was listed by /zen/v1/models, advertised as
    // `zen-stage/deepseek-v4.1-flash-free`, and answered 400 on every call (2.2-3.7s
    // each). The refusal memo already stopped the ROUTING from retrying, but the id
    // stayed in /v1/models, so a caller could still pick a model that is guaranteed to
    // fail. Withholding it is the honest catalogue.
    ids: () => [...served].filter((id) => KNOWN.has(id) && !isRefused(id)),
    describe: (id) => KNOWN.get(id),
    refused: isRefused,
    noteRefused: (id) => {
      refusedAt.set(id, Date.now());
      persistRefusals();
    },
  };
}
