import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import { promisify } from "node:util";
import { BANSOS_DIR, RELAY_STATE_FILE, readJson, writeJsonAtomic } from "../daemon/state";
import {
  WARP_PROXY_URL,
  egressOrder,
  noteNonWarpServed,
  noteWarpLatency,
  noteWarpServed,
  resetWarpCache,
  rotateWarpInBackground,
  warpAvailable,
} from "./warp.js";
import {
  allProxies,
  freeProxyCount,
  isFreeProxy,
  isUrProxy,
  noteProxyFailed,
  noteProxyServed,
  pickProxies,
  proxyEgressAvailable,
  urProxyCount,
} from "./proxy-egress.js";

// only known keyless upstream origins may be targeted via the relay; each entry must equal an upstream chatUrl origin
// must match each upstream's base-URL origin: LLM7_BASE_URL is
// https://api.llm7.io/v1, so the allowlist entry has to be the api host —
// a bare "https://llm7.io" silently routes llm7 direct (relayFetch's
// origin check misses and falls through to fetch). test/relay-targets.test.ts
// asserts this invariant against the real base URLs.
export const ALLOWED_TARGETS = [
  "https://opencode.ai",
  // The zen STAGE deployment. It is a SEPARATE opencode app with its own
  // database, so the per-IP daily bucket is a different row set than
  // production's. The fleet's egress addresses have never been counted
  // there, so a relay that is spent on production still has room on the
  // stage.
  "https://dev.opencode.ai",
  "https://api.kilo.ai",
  "https://api.llm7.io",
  "https://api.beatapi.io",
];

export interface KnownRelay {
  url: string;
  label?: string;
  addedAt?: string;
}

export interface RelayState {
  enabled: boolean;
  url: string;
  relays: KnownRelay[];
}

// bansos-opt3: loadRelayState runs on the chat path; cache it and stat the file
// per call, re-parsing only when mtime/size changed
let _relayCache: RelayState | null = null;
let _relayCacheKey = "";

export function loadRelayState(): RelayState {
  let st: fs.Stats | null = null;
  try {
    st = fs.statSync(RELAY_STATE_FILE);
  } catch {
    st = null;
  }
  const key = st ? `${st.mtimeMs}:${st.size}` : "missing";
  if (_relayCache !== null && _relayCacheKey === key) return _relayCache;

  const s = readJson<RelayState>(RELAY_STATE_FILE);
  const out: RelayState = {
    enabled: Boolean(s?.enabled),
    url: typeof s?.url === "string" ? s.url : "",
    relays: Array.isArray(s?.relays) ? s.relays : [],
  };
  _relayCache = out;
  _relayCacheKey = key;
  return out;
}

export function saveRelayState(state: RelayState): void {
  writeJsonAtomic(RELAY_STATE_FILE, state);
  _relayCache = null; // bansos-opt3: drop cache on every in-process write
}

function ensureRelay(state: RelayState, url: string, label?: string): void {
  const clean = url.trim();
  if (!clean || state.relays.some((r) => r.url === clean)) return;
  state.relays.push({ url: clean, label, addedAt: new Date().toISOString() });
}

// zen meters its free tier per CLIENT IP (its own egress address) and per model
// prefix, and the limit is a server-side secret that moves with capacity. Two
// consequences drive this file:
//
//   - A relay that answers 429 is NOT broken: its egress IP's daily allowance is
//     spent. The response carries Retry-After pointing at the next UTC reset,
//     so that relay is skipped until then instead of being probed again.
//   - The relay's egress IP is shared with every other customer of the same
//     platform (all Vercel functions of that account region land in one NAT
//     pool), so a fleet of relays can be exhausted together while the machine's
//     OWN address still has allowance. The direct fetch is therefore a real
//     fallback with its own bucket, not a degraded path.
//
// Two pieces of state make that cheap enough to sit on the hot path:
//   _penalty  — a relay that just answered 429/5xx is skipped for a while instead
//               of being preferred again on the next request.
//   _preferred — the relay that actually served the last retry. Without it every
//               request would pay the dead relay's round-trip first.
const RETRY_STATUS = new Set([429, 502, 503, 504]);
const PENALTY_MS = 5 * 60_000;
// A quota answer (429 + FreeUsageLimitError) means "this egress IP is spent
// until the reset", not "this relay is broken". Honour the upstream Retry-After
// so the relay is not re-probed for the rest of the window, but keep the window
// bounded: the limit is dynamic and can recover earlier.
// A provider-side transient 429 ("temporarily rate-limited upstream") closes in
// seconds - measured 9-17s, p50 13s - so it must not be parked like a quota.
//
// 15s covers the measured window without keeping a healthy address out of the walk:
// long enough that the same request does not retry it pointlessly, short enough that
// the next turns use it again.
const TRANSIENT_PENALTY_MS = 15_000;

/**
 * Ceiling for a transient penalty, however long the upstream asks us to wait.
 *
 * A provider that says "retry in 13s" is describing a momentary throttle, and honouring
 * it briefly is right. A provider that says "retry in 3600s" on a TRANSIENT body is not
 * describing a throttle any more - but believing it would bench a healthy relay for an
 * hour on the strength of one line, so the transient verdict is capped here instead.
 */
const TRANSIENT_PENALTY_MAX_MS = 60_000;
/**
 * The pool-wide provider throttle: a 429 that says the PROVIDER is busy, not that this
 * address spent its row. Read the regex directly at each use site; a wrapper function was
 * defined but never called, which is how a helper becomes a lie about the code's shape.
 */
const TRANSIENT_UPSTREAM_429 = /temporarily rate-limited upstream|temporarily rate limited/i;

const QUOTA_PENALTY_MIN_MS = 10 * 60_000;
const QUOTA_PENALTY_MAX_MS = 6 * 60 * 60_000;
const PREFER_MS = 2 * 60_000;
// How long a relay that actually SERVED keeps the head of the candidate list.
//
// _preferred above is a telemetry signal ("the active relay refused real
// traffic") and must expire fast or /bansos/relay cries wolf - which is why it
// lasts 2 minutes and is not renewed when it merely keeps working. That leaves a
// cliff: two minutes after a failover the next request starts again on the
// active relay, pays a round-trip to relearn that its row is spent, and only
// then walks. This map has no telemetry meaning at all - it only orders the
// walk - so it may be sticky for long enough to make the cliff irrelevant.
const LAST_GOOD_MS = 30 * 60_000;
// How many consecutive requests one address may carry before the walk moves on.
//
// A per-address row holds only 6-8 requests (measured), so sticking to one relay
// until it answers 429 costs a guaranteed round-trip every few requests. Rotating
// on EVERY request fixes that but pays a cold start each time - measured
// 2026-11-19: 1.7s sticky vs 3.1s spread. Five keeps the connection warm and
// leaves the row alive.
const IP_BUCKET_STICKY_USES = 5;

/**
 * What counts as a SLOW relay success.
 *
 * Measured 2026-11-19 across the fleet in one minute: 1.5s (hkg1), 2.8s (sin), 3.4s
 * (fra1), 11.4s (syd1), 30.8s (iad1 - a 429 after 30s). The spread is per-request, not
 * per-relay, so a sticky head that pins to whichever address answered last will happily
 * pin to a 10s one while a 1.5s address sits idle.
 *
 * 4s is above a healthy turn (~2s) and below a visibly stalled one, so it does not
 * churn on normal jitter.
 */
/**
 * Read a millisecond budget from the environment, refusing to invent a broken one.
 *
 * `Number(process.env.X ?? 8000)` looks harmless and is not: an empty string becomes 0
 * (so `outOfTime()` is true at t=0 and the walk never runs), and a typo like "8s"
 * becomes NaN (so every `setTimeout(NaN)` fires in 1ms and aborts every attempt). Both
 * turn a small config mistake into a total outage of the thing the timeout protects.
 *
 * An unusable value falls back to the default the code was written around.
 */
function envMs(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === "") return fallback;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

const SLOW_RELAY_MS = envMs("BANSOS_SLOW_RELAY_MS", 4_000);

// Concurrent requests one sticky address may carry. A MoA turn issues 3 at once;
// letting them share the head spends it and forces two of them to walk.
const IP_BUCKET_STICKY_CONCURRENCY = 1;
// Two alternates: enough to cross a dead region, small enough that a global 429
// (every relay spent) does not turn into a stampede of probes per request.
const MAX_ALTERNATES = 2;
// A spread target (the zen STAGE) has one bucket PER RELAY, so a 429 there
// means "this relay's bucket is spent", not "every relay is spent". Trying
// more alternates finds a fresh bucket instead of giving up.
//
// The count is generous because two different things skip a relay: a spent
// bucket (429) and a deployment that does not know the target yet (403). A
// fleet mid-deploy can have several of the latter, so the alternates have to
// be enough to get past them.
const MAX_SPREAD_ALTERNATES = 12;

// Keyless gateways whose limiter is per-EGRESS ADDRESS, not global. Kilo answers
// a guest 429 ("Sign up for free to continue...") once an address has spent its
// short window, and each address' row holds only 6-8 requests (measured
// 2026-11-18/19). They are also in SPREAD_TARGETS, so each request lands on a
// different address and no single row is asked to carry the fleet's traffic.
//
// What remains here is the PARK decision: a 429 from one of these is a statement
// about the ONE address that answered, so the model is parked for 5s instead of
// for the upstream's Retry-After. opencode.ai is spread but NOT in this set - its
// Retry-After really is about the model.
const IP_BUCKET_TARGETS = new Set([
  "https://api.kilo.ai",
  "https://api.llm7.io",
  "https://api.beatapi.io",
]);
// Candidates a per-address gateway may try. Bounds the worst case to ~5 refused
// round-trips instead of the 50s a full 12-wide walk reached.
const IP_BUCKET_WALK_ALTERNATES = 4;

// Distinct addresses that must have refused before the walk starts probing.
//
// Not the majority-of-fleet bar used for parking: that one guards a model-wide
// verdict and needs ~83 addresses, which no ordinary session reaches. This guards a
// per-candidate decision ("is this address worth a big upload?"), where a few
// refusals are already evidence and being wrong costs one round trip.
const PROBE_EVIDENCE_BAR = 3;
// Only a body worth uploading makes a room-check worth paying: below this the
// refused upload costs less than the probe's own round trip (measured 2026-11-21:
// a 2 KB body refused in 0.6-1.2s, while a probe costs 1.5-3.5s).
const PROBE_MIN_UPLOAD_BYTES = 64_000;
/**
 * Ceiling for ONE candidate attempt inside the walk.
 *
 * The first candidate used to run on the whole remaining walk budget (8s), so a
 * single hung or cold relay could spend the entire clock before any other address
 * was tried. Measured 2026-11-21: the first candidate answered 429 after 4.5s while
 * fourteen other candidates were still queued behind it, and the request ended at
 * 9.3s.
 *
 * 3s is above a healthy zen answer (1.4-3.6s p50, so a slow-but-real answer still
 * fits) and far above a refusal (~0.6-1.2s), so it only bites the pathological case.
 */
const PER_CANDIDATE_CEILING_MS = 3_000;

/**
 * Is a cheap room-check worth paying before the real body?
 *
 * Three conditions, all necessary:
 *  - the target meters per request and has already refused this row (else the
 *    first attempt is the cheapest way to find out);
 *  - the body is big enough that a refusal costs more than the probe's round trip
 *    (a 2 KB refusal costs ~0.05s; the probe costs 1.5-3.5s);
 *  - the walk is not on the single-attempt stream path.
 *
 * Exported so the rule is testable without a network: the size half was missing
 * until 2026-11-21, when 8-token requests paid probe + real on every call and
 * answered in 9.1-11.0s against a 0.6-1.2s direct answer.
 */
export function probeIsWorthIt(uploadBytes: number, rejected: number, probeTarget: boolean): boolean {
  return probeTarget && uploadBytes >= PROBE_MIN_UPLOAD_BYTES && rejected >= PROBE_EVIDENCE_BAR;
}

// Wall-clock ceiling for a walk that has already failed once.
//
// Counting candidates was not enough: each refused candidate cost seconds because
// the upstream reads the whole body before answering 429, so five candidates still
// produced 16-29s failures. The caller experiences a clock, not a count.
//
// 8s, and the 4s detour is why: a probe to a HEALTHY relay family costs 2.3-3.8s on
// this host (measured over the 6 families), not the ~0.6s a refusal costs. A 4s
// ceiling therefore covered only ONE candidate after a spent WARP attempt, and real
// traffic started failing at 15:00 - after the 4s build went in and before it was
// reverted. 8s covers two full candidates plus the extra window, which is the
// smallest budget that still walks.
//
// Configurable because it is a CLOCK, and a clock measures the machine as well as the
// network: under CPU load the same eight seconds expire before the same work is done,
// which made the relay tests flake (measured 2026-11-19: 4 failures with four busy
// loops running, 0 without). Tests raise it; production keeps the measured default.
const FAILED_WALK_DEADLINE_MS = envMs("BANSOS_WALK_DEADLINE_MS", 8_000);

/**
 * How many proxy exits one tail attempt may ask.
 *
 * One exit is not a pool: a single hung exit used to consume the whole budget while the
 * other five were never asked (measured 2026-11-20 18:18, an 8005ms 429 on kilo). Two
 * was right for a six-exit paid pool where each needs ~6s to cover its p90.
 *
 * With the free tier in FRONT of the paid pool the same clock also has to reach those
 * exits, so the count is raised to 4. The fair-share loop still divides ONE clock - the
 * per-exit floor guarantees no exit gets an impossible slice, and the tail budget caps
 * the total.
 *
 * Read this together with the budget: 4 is the WANT, and `min(wanted, budget/6s)` is the
 * GOT. On a 20s tail minus the house reserve that is 2 - enough to ask two free exits, not
 * enough to reach the paid pool behind them. That is the intended shape (paid is the last
 * resort, not the workhorse); see test/free-proxy-tier.test.ts for the ladder pinned.
 */
const PROXY_EXITS_PER_ATTEMPT = 4;

/**
 * The ONE budget for the whole post-walk tail.
 *
 * The pool and the house-IP direct fetch run in sequence, and two budgets in sequence
 * are one budget of their sum - the lesson this file has learned four times. Left
 * separate they would let a doomed request pay 20s + 12s AFTER an 8s walk.
 *
 * 20s funds the pool first (~6s per exit, up to two on this clock) and still leaves the
 * house reserve; the house itself answers in ~1.8s when asked.
 */
const TAIL_BUDGET_MS = envMs("BANSOS_TAIL_BUDGET_MS", 20_000);

/**
 * The least time an exit may be given, whatever the division says.
 *
 * A residential exit answers a real kilo turn in p50 4.08s / p90 5.13s (measured
 * 2026-11-20 across all six configured exits, 14 successful calls). An earlier floor of
 * 3s was still too low and would have timed out the entire pool - the slice must cover
 * the measured p90 with headroom, or the pool becomes dead weight that also gets
 * penalised for being slow.
 */
const PROXY_MIN_EXIT_MS = 6_000;

/**
 * The least time a FREE exit may be given.
 *
 * Higher than the paid floor, because the free tier is measurably slower: probed
 * 2026-11-21 against kilo with real chat turns, harvested free exits answered in
 * 6.5-11.2s TTFB while the configured residential exits answered in 3.5-4.4s. Funding a
 * free exit at the paid floor meant the tail gave it 7.5s and the attempt was cut off
 * before the exit could answer at its own measured speed - work paid for, capacity never
 * seen. 10s covers the measured TTFB with headroom, and the selector then asks ONE free
 * exit properly instead of two that cannot finish.
 */
const FREE_PROXY_MIN_EXIT_MS = 10_000;

/**
 * The share of the failure budget the pre-walk identity phase may spend.
 *
 * The phase exists to find a DIFFERENT identity; it is not the fleet walk and must not
 * consume the walk's clock. Measured 2026-11-20 18:30: with the phase drawing on the
 * full 8s deadline, a hung proxy exit left the walk zero time and the request failed at
 * 8851ms without a single relay being asked.
 *
 * Half the budget, because the phase now holds WARP ALONE. The proxy pool used to live
 * here too and needed two thirds of the clock to fund its 4s exits - that is exactly why
 * it made the lane worse and moved to the tail. WARP answers in ~2.4s, so 4s covers it
 * with headroom and the walk keeps the other half.
 *
 * This bounds whether WARP is ALIVE, not how long its answer may take. For a
 * NON-STREAMING request the two are indistinguishable: the response headers only arrive
 * with the last token, so a 4s cap aborts a healthy generation that is still writing.
 * Measured 2026-11-21 on kilo `baidu/ernie-5.5-flash-preview:free`, identical request:
 *
 *   4s budget   -> AbortError at 4007ms          (answer thrown away)
 *   180s budget -> 200 OK at 28419ms, 6 000 tokens (complete)
 *
 * `warpAttempt` therefore lifts this cap for non-stream bodies, where the request
 * ceiling (not this phase budget) is the honest bound.
 */
const IDENTITY_PHASE_MS = Math.floor(FAILED_WALK_DEADLINE_MS / 2);
/**
 * What the FREE proxy tier may spend before the walk.
 *
 * It is the ladder's second rung and it is genuinely free, but it is also the slowest
 * identity this file knows: p50 5.6s, p90 ~11s, and only ~75% reliable when spaced. The
 * rung is therefore funded at the floor one free exit needs to finish, never from the
 * walk's clock, and a total failure marks it spent for a minute.
 */
const FREE_PREWALK_BUDGET_MS = envMs("BANSOS_FREE_PROXY_PREWALK_MS", 10_000);

/**
 * How long the POST-WALK fallbacks may take, measured separately from the walk.
 *
 * The walk deadline bounds the fleet; it says nothing about how long a different
 * identity needs. Sharing one number between them meant the fallbacks inherited an
 * exhausted budget, and a zero budget used to fabricate a 429 without asking anyone.
 *
 * 20s is generous on purpose: this is the LAST identity available, and the cost of
 * waiting is one slow turn, while the cost of giving up is a failed turn on capacity
 * that was actually there. The house IP answers in ~1.8s and WARP in ~2.4s, so the
 * ceiling is only reached when the upstream itself is stalling.
 */
const FALLBACK_BUDGET_MS = envMs("BANSOS_FALLBACK_BUDGET_MS", 20_000);

/**
 * What the tail keeps back for the house IP.
 *
 * The tail ladder is free tier -> paid pool -> house IP, so the pool is asked first and
 * must not be able to spend the clock the house needs. Reserving zero would mean a pool
 * that uses the whole tail leaves the machine's own address exactly zero - the same
 * starvation this file has fixed three times, just one stage further down.
 *
 * The house answers in ~1.8s (measured), so 5s covers it with room and still leaves 15s
 * of a 20s tail for two six-second proxy exits.
 */
const HOUSE_RESERVE_MS = envMs("BANSOS_HOUSE_RESERVE_MS", 5_000);

/**
 * The wall-clock ceiling for one caller's request, across EVERY identity.
 *
 * Each stage has its own budget (walk 8s, each WARP attempt 8s, each fallback 20s) and
 * there are four WARP call sites plus three fallbacks, so the theoretical worst case is
 * ~64s even though no single stage is wrong.
 *
 * It bounds STARTING a new stage, not the length of an answer. That distinction is
 * the whole point of this constant: a NON-STREAMING generation does not return its
 * headers until the last token is written, so a healthy upstream producing a long
 * answer looks identical to a hung one. Measured 2026-11-21 on kilo
 * `baidu/ernie-5.5-flash-preview:free`, same prompt:
 *
 *   max_tokens 3 000 -> 47.1s  3 000 tokens  finish=length   (survived)
 *   max_tokens 6 000 -> 48.0s  502 at the ceiling            (cut)
 *   max_tokens 32 000, direct -> 83.4s  19 109 tokens  finish=stop  (complete)
 *   max_tokens 32 000, via WARP -> 65.2s  14 797 tokens  finish=stop (complete)
 *   max_tokens 32 000, STREAM  -> 101.7s  80 752 chars   [DONE]      (complete)
 *
 * The stream path was always safe (headers land immediately, so the deadline is
 * disarmed). Non-stream answers were being thrown away at 45s. Raised to cover a
 * real long generation; the per-stage budgets still stop a dead walk in ~8s, which
 * is what this ceiling was actually built to guard.
 */
const REQUEST_CEILING_MS = envMs("BANSOS_REQUEST_CEILING_MS", 180_000);

/**
 * Try the request through the WARP egress, and rotate its identity if that IP is
 * spent too.
 *
 * Returns the upstream Response when WARP served it, or null when WARP is not
 * available / produced nothing better than a 429. The caller keeps its own answer
 * in that case, so a missing WARP never turns into a fabricated reply.
 *
 * Costs on the happy path: one cached availability check (60s TTL) and then a
 * single proxied request. Rotation is the expensive branch (~9s) and is
 * rate-limited to once a minute, because one IP carries ~7M tokens of kilo quota.
 */
/**
 * Does this request body ask for a streamed answer?
 *
 * The distinction decides whether a short budget is a liveness check or an answer
 * cut-off: a streaming response returns its headers immediately (so the budget can be
 * small), while a non-streaming one returns them only with the final token.
 *
 * Unparseable bodies are treated as streaming — the conservative choice, because a
 * small budget on a body we do not understand can only cost a slow request, never a
 * discarded answer.
 */
function isStreamingBody(body: RequestInit["body"]): boolean {
  if (typeof body !== "string") return true;
  try {
    const parsed = JSON.parse(body) as { stream?: unknown };
    return parsed?.stream === true;
  } catch {
    return true;
  }
}

async function warpAttempt(
  targetUrl: string,
  init: RequestInit,
  u: URL,
  model: string | undefined,
  budgetMs: number = FAILED_WALK_DEADLINE_MS,
  // A spent WARP IP is worth a fresh registration only where the upstream counts per
  // ADDRESS. On a shared-counter target (zen) a new IP gets the same 429, so rotating
  // there burns a registration to learn nothing.
  rotateOnSpent = true,
): Promise<Response | null> {
  if (!(await warpAvailable())) return null;
  // A NON-STREAMING answer sends its headers only with the last token, so a budget
  // sized for "is this identity alive" (4s) aborts a healthy long generation.
  // Measured 2026-11-21 on kilo: 4s -> AbortError at 4007ms, 180s -> 200 at 28419ms
  // for the identical request. For that shape the honest bound is the request
  // ceiling, not the identity phase's liveness check.
  const nonStreaming = !isStreamingBody(init.body);
  const effectiveBudget = nonStreaming ? Math.max(budgetMs, REQUEST_CEILING_MS) : budgetMs;
  const serve = (res: Response): Response => {
    signalWarpServed(u.origin, model);
    noteWarpServed();
    return markRelayUsed(res, WARP_IDENTITY_LABEL);
  };

  // The WARP attempt runs BEFORE the walk clock is created (line order below), so
  // it has no deadline of its own and a slow Cloudflare edge could take as long as
  // the network allowed. Measured 2026-11-19 21:55:51: durationMs=11243 on a path
  // documented as 8s, with the extra 3s coming from here rather than the walk.
  // Bounded by the same budget, and disarmed on header arrival so a real answer is
  // never cut off mid-stream.
  const proxied = (): Promise<Response> =>
    fetchWithWalkDeadline(targetUrl, { ...init, proxy: WARP_PROXY_URL } as RequestInit & { proxy: string },
      effectiveBudget);

  try {
    const warpStartedAt = Date.now();
    const res = await proxied();
    if (res.status !== 429) {
      // Not a quota verdict: hand it back, the caller counts it as served.
      // Record the measured latency so a degraded tunnel stops being paid for first.
      noteWarpLatency(Date.now() - warpStartedAt);
      return serve(res);
    }
    await res.body?.cancel();
  } catch {
    // Proxy down mid-request: keep the relay's answer — but do NOT keep the
    // cached "available" verdict that said it was up.
    //
    // `warpAvailable()` caches a POSITIVE answer for a full minute. When the
    // tunnel dies after that probe (daemon restart, interface flap, Cloudflare
    // edge drop), every request for the next minute paid the whole identity
    // budget waiting on a proxy that was already gone, and then served from the
    // relay anyway. Measured 2026-11-21: 40/40 kilo requests were served by WARP,
    // so a dead tunnel is the SINGLE point of failure for that lane — it must
    // cost one slow request, not sixty.
    resetWarpCache();
    return null;
  }

  if (!rotateOnSpent) return null;

  // This WARP IP is spent for this row: start a fresh registration BEHIND the
  // request and get out of the way.
  //
  // Rotating here would make the caller wait ~9s for a new IP, when the very next
  // thing the walk does is serve them from a relay. Measured 2026-11-19: a spent
  // WARP IP turned a 1.5s turn into a 9s one with a healthy relay available. The
  // background rotation is usually finished before the next turn, so the latency is
  // paid once, by nobody.
  rotateWarpInBackground();
  return null;
}

/**
 * Try the request through a configured residential proxy.
 *
 * This is the same idea as `warpAttempt` with one difference that matters: the proxy
 * pool has many exits, so a refusal moves to a DIFFERENT exit instead of burning a
 * registration. Measured 2026-11-20 on kilo `baidu/ernie-5.5-flash-preview:free`:
 * the house IP was 429 for 4+ minutes while three distinct residential exits each
 * answered 200 in the same second.
 *
 * Only called for IP_BUCKET_TARGETS. On zen a proxy is pure cost: the pool there is
 * shared across every address (6 residential ASes measured, one counter), so the
 * request would spend bandwidth to receive the same 429.
 *
 * Bounded by the same walk budget as WARP, disarmed on header arrival, so a proxy
 * that accepts the connection and then hangs cannot eat the deadline. That failure
 * mode is real: `164.92.105.30:1080` from a public list answered twice, then hung
 * for 5s on every subsequent request.
 */
async function proxyAttempt(
  targetUrl: string,
  init: RequestInit,
  u: URL,
  model: string | undefined,
  budgetMs: number = FAILED_WALK_DEADLINE_MS,
  // Which rung of the ladder this is. The free tier is asked BEFORE the relay walk and
  // the paid tier only after the house IP, so one function serves both rungs; without the
  // filter the pre-walk call would spend money and the tail call would repeat the free
  // exits it already tried.
  tier: "all" | "free" | "ur" | "paid" = "all",
): Promise<Response | null> {
  // A zero/negative budget means the pre-walk clock is spent: ask nobody rather
  // than fetch with an already-expired signal (which would look like a transport
  // failure and wrongly strike the exit).
  if (!(budgetMs > 0)) return null;
  // The availability probe tests ONE exit (`pickProxy()`), so on a 47-exit harvested pool
  // a single dead pick reports the whole tier dead for the whole negative TTL - measured
  // 2026-11-22 00:00 on kilo: a free exit answered in 2.7s while the tier was skipped and
  // a PAID exit served the same request in 13s. The free tier therefore skips the probe
  // and relies on its own per-exit outcomes; the paid pool keeps it (a fixed, small list).
  if (tier !== "free" && tier !== "ur" && !(await proxyEgressAvailable())) return null;
  // How many exits this attempt can HONESTLY fund.
  //
  // Asking four with only 20s would make the last one's slice shorter than a healthy
  // exit needs, and a truncated attempt is wasted work. The count therefore follows the
  // clock - but the clock each exit needs is NOT the same for both tiers, which is the
  // part this used to get wrong.
  //
  // Measured 2026-11-21 against kilo, real chat turns:
  //   paid residential exits   TTFB 3.5-4.4s
  //   harvested free exits     TTFB 6.5-11.2s   (two of five were already 429)
  //
  // A flat 6s floor gave a free exit 7.5s on a 20s tail: shorter than its own measured
  // TTFB, so the attempt was guaranteed to be cut off before it could answer. It then
  // read as a timeout (correctly, after this file's other fix) and the tail paid the
  // seconds for nothing. Fund one free exit properly instead of two that cannot finish.
  // The row this attempt is spending: an exit's quota bucket is per (address,
  // deployment, model), so its refusal must bench it for THIS row only.
  const scope = { origin: u.origin, model };
  const pickFor = (want: number, available: number): string[] => {
    const chosen: string[] = [];
    let left = available;
    // Free exits first, exactly as the ladder orders them - but each one is only taken
    // when the remaining clock can actually cover its tier's measured answer time.
    // pickProxies already orders free-first; the tier filter chooses WHICH rung this call
    // is funding. Asking for more candidates than exits-per-attempt keeps the limit
    // honest after filtering (a paid-only call would otherwise receive the free heads and
    // discard them all).
    const tierOk = (p: string): boolean =>
      tier === "all"
        ? true
        : tier === "free"
          ? isFreeProxy(p)
          : tier === "ur"
            ? isUrProxy(p)
            : !isFreeProxy(p) && !isUrProxy(p);
    for (const p of pickProxies(allProxies().length, scope).filter(tierOk)) {
      if (chosen.length >= want) break;
      const need = isFreeProxy(p) ? FREE_PROXY_MIN_EXIT_MS : PROXY_MIN_EXIT_MS;
      if (left < need) continue;
      chosen.push(p);
      left -= need;
    }
    return chosen;
  };
  const exits = pickFor(PROXY_EXITS_PER_ATTEMPT, budgetMs);
  if (exits.length === 0) return null;

  // ONE clock across the exits, and each exit gets a FAIR SHARE of it - floored at the
  // time that exit's tier actually needs.
  //
  // Asking a single exit meant a hung one ate the whole budget and the rest of the pool
  // was never tried - measured 2026-11-20 18:18: an 8005ms 429 on kilo while the pool
  // had room. Asking each exit with the full budget would be the opposite mistake (the
  // sum-of-budgets bug this file keeps re-learning): N exits would then cost N x budget.
  //
  // A plain division is not enough either, and the live measurement proved it: 4s of
  // identity budget split three ways is 1.33s per exit, while a healthy residential exit
  // answers a real kilo turn in p50 4.08s / p90 5.13s. That division timed out the ENTIRE
  // pool and left the lane slower than no pool at all - which is why the pool no longer
  // lives in the pre-walk phase. So the share is floored at PROXY_MIN_EXIT_MS (6s, the
  // measured p90 with headroom) and capped by what is genuinely left.
  const deadline = Date.now() + budgetMs;
  const remaining = (): number => Math.max(0, deadline - Date.now());

  for (let i = 0; i < exits.length; i++) {
    const proxy = exits[i]!;
    const left = remaining();
    if (left <= 0) break;
    const exitsLeft = exits.length - i;
    const floor = isFreeProxy(proxy) ? FREE_PROXY_MIN_EXIT_MS : PROXY_MIN_EXIT_MS;
    const share = Math.max(floor, Math.floor(left / exitsLeft));
    const slice = Math.min(left, share);
    // A refusal on ONE exit says nothing about the next one: they are different
    // addresses with their own rows, which is the whole reason the pool exists.
    const proxied = (): Promise<Response> =>
      fetchWithWalkDeadline(targetUrl, { ...init, proxy } as RequestInit & { proxy: string }, slice);

    // Was the slice the thing that ran out, or the exit?
    //
    // A free exit's measured TTFB is 6.5-11.2s (probed 2026-11-21 against kilo, five
    // harvested exits), while the tail funds it 7.5s. So a SLOW exit is indistinguishable
    // from a DEAD one at the call site - and both used to be scored "transport", which
    // strikes it. Three slow turns dropped a working exit permanently, for being slow
    // rather than broken, which is the opposite of what the strike counter is for.
    //
    // The budget clock firing is OUR deadline, not the proxy refusing to route: it earns
    // the transient penalty and no strike, exactly as the relay walk already does
    // (`timedOut` in the transport arm above).
    const startedAt = Date.now();
    try {
      const res = await proxied();
      if (res.status !== 429 && res.status !== 402) {
        noteProxyServed(proxy, Date.now(), scope);
        // Label the tier that actually served: "proxy" vs "proxy-free" vs "proxy-ur" is the
        // only way to read back whether a rung added capacity or just latency.
        return markRelayUsed(res,
          isFreeProxy(proxy)
            ? FREE_PROXY_IDENTITY_LABEL
            : isUrProxy(proxy)
              ? UR_PROXY_IDENTITY_LABEL
              : PROXY_IDENTITY_LABEL);
      }
      // This exit is spent, not broken: penalise briefly and move to the NEXT exit
      // rather than giving up on the pool.
      await res.body?.cancel();
      noteProxyFailed(proxy, "refusal", scope);
    } catch (err) {
      // Out of time is not out of order. Three outcomes, and they are genuinely
      // different measurements:
      //
      //   the slice ran out on a connected exit  -> `timeout`, no strike (it is slow)
      //   the exit never answered at all          -> strike (it is dead)
      //   the exit answered with an error         -> strike (transport)
      //
      // A free exit's measured TTFB is 6.5-11.2s while the tail funds it 10s, so a slow
      // exit is the common case and must not be retired for being slow. But a harvested
      // list also carries black holes that accept the CONNECT and then produce nothing
      // (measured: one exit, 30s twice, zero bytes), and those must be retired or they
      // spend a full slice on every rotation forever.
      const elapsed = Date.now() - startedAt;
      const ranOutOfClock = elapsed >= slice - 250;
      const refusedToConnect = err instanceof Error && /ECONNREFUSED|ENOTFOUND|EHOSTUNREACH|ENETUNREACH|EAI_AGAIN|proxy/i.test(err.message);
      noteProxyFailed(proxy, ranOutOfClock && !refusedToConnect ? "timeout" : "transport");
    }
  }
  return null;
}

/**
 * Mark that a WARP IP is carrying traffic for this (origin, model).
 *
 * Not an optimisation: it records that the freshest identity available for this
 * row is the WARP address, so a later request can go straight there instead of
 * paying a full failed walk first.
 */
const _warpServed = new Map<string, number>();
const WARP_SERVED_MS = 10 * 60_000;

function signalWarpServed(origin: string, model: string | undefined): void {
  _warpServed.set(`${origin}|${model ?? ""}`, Date.now() + WARP_SERVED_MS);
}

/** Is WARP known to have served this row recently? */
export function warpRecentlyServed(origin: string, model?: string): boolean {
  const until = _warpServed.get(`${origin}|${model ?? ""}`);
  return !!until && until > Date.now();
}

/** Test/ops hook. */
export function resetWarpServed(): void {
  _warpServed.clear();
}

/**
 * The smallest body that still asks the same question.
 *
 * A probe must reach the SAME (model, address) row as the real turn, so it keeps
 * the model id and drops everything else. `max_tokens: 1` keeps the upstream's
 * cost of ANSWERING negligible for the one address that says yes.
 *
 * "Everything else" is NOT everything: the OpenCode gate reads the request
 * SHAPE, not just the model. Measured 2026-11-19 through one relay, same minute,
 * on dev.opencode.ai (which had room):
 *
 *     {model, messages:[user "."], max_tokens:1, stream:false}   429 FreeUsageLimitError
 *     {model, messages:[user "hi"], max_tokens:3, stream:true,
 *      tools:[{name:"read"}]}                                    200
 *
 * So a hand-rolled probe body is refused at the GATE, and a refused probe then
 * reads as "this address is spent" - the exact false negative the probe exists
 * to avoid. The daemon already transformed the caller's body into the shape the
 * upstream demands (fingerprint tools, the `<env>` system block, stream:true),
 * so the probe is derived FROM that body: shrink the conversation, keep the
 * frame. Only the content is replaced; `tools`, `tool_choice`, the system
 * message and `stream` travel unchanged.
 *
 * The system message is kept but trimmed to its TAIL when it is large: the
 * `<env>` marker that the gate looks for is appended at the END of it
 * (zen.ts ensureOpencodeSystemPrompt), so a tail slice keeps the marker while a
 * long agent prompt does not turn the probe back into a big upload.
 */
const PROBE_SYSTEM_KEEP = 4_000;

function probeSystemContent(content: unknown): unknown {
  if (typeof content === "string") {
    return content.length <= PROBE_SYSTEM_KEEP ? content : content.slice(-PROBE_SYSTEM_KEEP);
  }
  if (Array.isArray(content)) {
    // The env block is a separate part when the caller sent parts, so keep the
    // parts that carry it. If none does, keep the last one: something must
    // remain, and the marker is what matters, not the wording around it.
    const parts = content.filter(
      (p) => p && typeof p === "object" && typeof (p as { text?: unknown }).text === "string"
        && (p as { text: string }).text.includes("</env>"),
    );
    return parts.length > 0 ? parts : content.slice(-1);
  }
  return content;
}

function probeInit(init: RequestInit, keepShape: boolean): RequestInit {
  let parsed: Record<string, unknown> | null = null;
  try {
    const p = JSON.parse(String(init.body)) as unknown;
    if (p && typeof p === "object" && !Array.isArray(p)) parsed = p as Record<string, unknown>;
  } catch {
    /* not JSON: fall through with no model, the probe is then not worth trying */
  }
  const model = typeof parsed?.model === "string" ? parsed.model : "";
  if (!keepShape) {
    // A keyless per-address gateway (kilo, llm7, beat) has no shape gate: it only
    // wants the model and bytes. A minimal body is what makes a refusal cost 0.6s
    // there instead of the upload of a real turn, and carrying the caller's 22
    // tools would put the weight straight back.
    return {
      ...init,
      body: JSON.stringify({
        model,
        messages: [{ role: "user", content: "." }],
        max_tokens: 1,
        stream: false,
      }),
    };
  }
  const stream = parsed?.stream === true;
  const tools = parsed?.tools;
  const toolChoice = parsed?.tool_choice;
  // The responses wire carries `input` (and `instructions`) instead of `messages`.
  const isResponses = Array.isArray(parsed?.input);

  const probe: Record<string, unknown> = { model, stream };
  if (tools !== undefined) probe.tools = tools;
  if (toolChoice !== undefined) probe.tool_choice = toolChoice;

  if (isResponses) {
    const instructions = parsed?.instructions;
    if (typeof instructions === "string" && instructions.length > 0) {
      probe.instructions = instructions.length <= PROBE_SYSTEM_KEEP
        ? instructions
        : instructions.slice(-PROBE_SYSTEM_KEEP);
    }
    probe.input = [{ role: "user", content: "." }];
    probe.max_output_tokens = 1;
    return { ...init, body: JSON.stringify(probe) };
  }

  const messages = Array.isArray(parsed?.messages) ? (parsed.messages as unknown[]) : [];
  const system = messages.filter(
    (m) => m && typeof m === "object" && (m as { role?: unknown }).role === "system",
  );
  probe.messages = [
    ...system.map((m) => ({ ...(m as Record<string, unknown>), content: probeSystemContent((m as { content?: unknown }).content) })),
    { role: "user", content: "." },
  ];
  probe.max_tokens = 1;
  return { ...init, body: JSON.stringify(probe) };
}

/**
 * A group of relays that present ONE egress identity to the upstream.
 *
 * Measured 2026-11-19, twice, on the Vercel fleet: 5 relays spread across the
 * whole list answered identically in the same second (0/5 fresh) while 4 of 5
 * relays on other hosts were fresh - including both Netlify deployments. Independent
 * rows refill at independent times (32s and 485s on two Vercel relays), so
 * all-of-one-family-simultaneously is not chance: the 161 Vercel relays spend ONE
 * shared bucket upstream.
 *
 * This matters for the walk, not for correctness: when that family is spent, every
 * further Vercel candidate is a guaranteed refusal. Walking them costs the
 * deadline instead of finding a relay that would have answered.
 */
export function relayFamily(url: string): string {
  try {
    const host = new URL(url).hostname;
    if (host.endsWith("vercel.app")) return "vercel";
    return host;
  } catch {
    return url;
  }
}

/** Is this upstream a keyless gateway that meters per egress address? */
export function isIpBucketTarget(url: string | undefined): boolean {
  if (!url) return false;
  try {
    return IP_BUCKET_TARGETS.has(new URL(url).origin);
  } catch {
    return false;
  }
}

// How many candidates may be in flight at once once the first one failed.
//
// The first candidate is always tried alone: on a healthy fleet it answers,
// and racing would spend a request from every other address's budget for
// nothing (a 200 consumes one request of that address's row).
//
// After a failure the fleet may be spent, and a SPENT fleet is the expensive
// case: measured 2026-10-30, a relay answers 429 in ~2.1s, so walking 13
// candidates one by one cost ~27s per request (the daemon log showed 26.5s
// and 29.0s for two ids). The same candidates raced answered in ~1.5s.
//
// The width is bounded so a big fleet cannot stampede the upstream: 6
// concurrent requests is below the point where the upstream starts refusing
// for concurrency rather than for quota (the audit measured 6 workers turning
// healthy relays into 503s, and 2 workers keeping all but one real 404).
const RACE_WIDTH = 6;

// How many candidates a POOL-WIDE verdict races before answering.
//
// The verdict already established that the whole pool refuses (see zenPoolIsGlobal), so
// this is a cross-check, not a search: the first candidate refused AND the guard
// confirmed it, so one more independent address is enough to rule out a single bad relay
// without paying the walk. Measured 2026-11-20: with RACE_WIDTH (6) the first request
// still took 8.4s because six candidates at ~1.4s each consumed the whole budget.
const POOL_WIDE_CONFIRM_WIDTH = 2;

// Is this a free-tier quota rejection (as opposed to a burst rate limit)?
// Both arrive as 429; only the quota one carries a long Retry-After or the
// FreeUsageLimitError body.
//
// There is a THIRD kind, and it used to be misclassified:
//
//   "baidu/ernie-5.5-flash-preview:free is temporarily rate-limited upstream.
//    Please retry"
//
// That is the PROVIDER (Baidu) throttling momentarily, not this address running out
// of allowance. Measured 2026-11-19: such a window closes in 9-17s (p50 13s), and
// during it ALL identities refuse together - two local IPs and six relay hosts - so
// no amount of address rotation helps.
//
// It was falling into the burst branch and parking the address for PENALTY_MS (5
// minutes) instead of seconds. Measured consequence: 9 addresses sat penalised for a
// window that had already closed, so later walks skipped healthy relays and burned
// their deadline knocking on the remaining ones - the 8-9s failures.
//
// A short, body-identified transient gets a SHORT penalty instead.
/**
 * A fetch with an explicit ceiling.
 *
 * The walk's deadline only covers the walk. The direct fallback and the WARP attempt
 * run AFTER it, so on a slow upstream they could take as long as the network allowed.
 *
 * Measured 2026-11-19: a request failed at 10.3s despite FAILED_WALK_DEADLINE_MS = 8s,
    because the post-walk direct fetch had no clock of its own.
 *
 * Whatever remains of the walk budget is the right ceiling: it keeps the total bounded
 * without shortening the walk.
 */
async function fetchBounded(
  targetUrl: string,
  init: RequestInit,
  budgetMs: number,
): Promise<Response> {
  // A NON-STREAMING answer sends its headers only with the last token, so a budget
  // sized to detect a dead identity cuts a healthy long generation instead. The
  // request ceiling is the honest bound for that shape; the small budget stays for
  // streams, where headers land immediately.
  const effective = isStreamingBody(init.body)
    ? budgetMs
    : Math.max(budgetMs, REQUEST_CEILING_MS);
  // A non-positive budget means the CALLER made a mistake, not that the upstream
  // refused. Answering with a synthetic 429 here invented a rate limit for capacity
  // that was never asked - 22 of 98 429s in one three-hour window were fabricated this
  // way. The env parser refuses 0/NaN now, so this is a programming error: throw and
  // let it surface instead of dressing it up as a quota verdict.
  if (!(budgetMs > 0)) {
    throw new RangeError(`fetchBounded: budget must be > 0, got ${budgetMs}`);
  }
  // BOTH signals, not one. `??` used to pick `init.signal` and throw the budget
  // away whenever the caller supplied one — and the daemon always does: it passes
  // a 90 s HEADERS deadline (chatCtl). So the post-walk fallback fetched with a
  // 90 s ceiling while the walk had been capped at 8 s, which is where the
  // 9.5-12.7 s tails on a documented 8 s path came from (measured 2026-11-19,
  // 21:40-21:41). The budget must win even when a caller signal exists; the caller
  // signal is only an additional way to abort.
  return fetchWithWalkDeadline(targetUrl, init, effective);
}

/**
 * Fetch with a deadline that bounds the RESPONSE HEADERS, then stops ticking.
 *
 * AbortSignal.timeout() keeps running after the fetch resolves, so a generation
 * that streams longer than the walk budget would be killed mid-answer — the same
 * truncation the daemon's own chatCtl was built to avoid (measured there: a
 * 1000-word answer cut at 90.009 s, 383 words, no [DONE]). A deadline that guards
 * "did this relay answer at all" must not also be the body's lifespan.
 *
 * The caller's signal is chained for the whole life of the stream (client aborts
 * must still work); only the budget timer is disarmed on header arrival.
 */
export async function fetchWithWalkDeadline(
  targetUrl: string,
  init: RequestInit,
  budgetMs: number,
): Promise<Response> {
  const deadline = new AbortController();
  const timer = setTimeout(() => deadline.abort(), budgetMs);
  const caller = init.signal;
  const onCallerAbort = () => deadline.abort();
  if (caller) {
    if (caller.aborted) deadline.abort();
    else caller.addEventListener("abort", onCallerAbort, { once: true });
  }
  try {
    const signal = caller ? AbortSignal.any([caller, deadline.signal]) : deadline.signal;
    return await fetch(targetUrl, { ...init, signal });
  } finally {
    // Headers are in (or the attempt failed). The budget has done its job: from
    // here the body belongs to the caller's stream and its own deadline.
    clearTimeout(timer);
    // Detach from the caller's signal too. The daemon shares ONE chatCtl across
    // every candidate of a walk, so a listener per attempt would pile up on it
    // (13 candidates = 13 listeners on one signal).
    caller?.removeEventListener("abort", onCallerAbort);
  }
}

/**
 * Is this target's daily quota keyed on something other than the egress address?
 *
 * NOTE ON THE MECHANISM: what follows is the reason recorded in this codebase, not a
 * fresh proof. `SPREAD_TARGETS` below carries the opposite reading ("a relayed request
 * is stamped with the relay's address, so it never touches that row") and calls the
 * shared-unknown theory a misread. Both claims cannot be true. What IS measured, and
 * all this guard needs, is the OUTCOME on 2026-11-19 23:52 WITA: 223/223 relays
 * refused for deepseek-v4.1-flash-free, the house IP and WARP refused too, and every
 * Retry-After pointed at the same 00:00 UTC instant. Whether that is one global row or
 * a fleet-wide throttle at the same reset, no egress identity escapes it - which is the
 * only fact the verdict below is allowed to act on. Resolve the mechanism before
 * extending this predicate to another origin.
 */
function zenPoolIsGlobal(u: URL): boolean {
  return u.origin === "https://opencode.ai";
}

/** Distinct addresses that must have refused before a pool-wide verdict is trusted. */
// A deliberate floor, not a guess: the measured pool-wide state has 223 relays all
// refusing (and 3 independent identities agreeing), while the "one address's bucket
// is spent" case that must NOT be short-circuited has only a handful. Setting this
// too low converted a legitimate "walk finds room at candidate 5" test into a
// closed-pool verdict - which is exactly the wrong-verdict failure this guard has to
// avoid. 8 refuses entries earned across separate requests before the walk is cut.
const POOL_WIDE_EVIDENCE_MIN = 8;

/** A Retry-After at least this long points at a daily refill, not a burst window. */
const POOL_WIDE_MIN_WINDOW_MS = 6 * 60 * 60_000;

/**
 * Does this Retry-After name a DAILY refill moment?
 *
 * A burst throttle answers with seconds and clears on its own, so walking it is
 * correct and shortcutting would hide real capacity. A daily free-tier bucket answers
 * with hours and stays closed until the reset instant.
 *
 * Both header forms are accepted, because the spec allows either and the gate would
 * otherwise mis-read an HTTP-date as "not daily" and silently lose the shortcut:
 * delta-seconds ("28247") and an HTTP-date ("Fri, 20 Nov 2026 00:00:00 GMT").
 *
 * Not shared with `parseRetryAfterMs` in daemon/server.ts: that module imports THIS
 * one, so reaching back for it would be a circular import. The duplication is 6 lines
 * and the two have different contracts anyway - that one returns a duration for the
 * caller's cooldown, this one answers a yes/no about the window.
 */
function retryAfterLooksDaily(header: string | null): boolean {
  if (!header) return false;
  const raw = header.trim();
  let ms: number | undefined;
  const secs = Number(raw);
  if (Number.isFinite(secs)) {
    if (secs <= 0) return false;
    ms = secs * 1000;
  } else {
    const at = Date.parse(raw);
    if (Number.isNaN(at)) return false;
    ms = at - Date.now();
  }
  return ms !== undefined && ms >= POOL_WIDE_MIN_WINDOW_MS;
}

/**
 * Remember that a target's pool refused this request while its daily window is
 * still hours away.
 *
 * The relay layer has no logger, so this counter is how ops tooling can see that a
 * walk was cut short by a pool-wide verdict rather than by its clock.
 */
const _poolWideRefusals = new Map<string, number>();

function notePoolWideRefusal(origin: string, model?: string): void {
  const key = `${origin}|${model ?? ""}`;
  _poolWideRefusals.set(key, (_poolWideRefusals.get(key) ?? 0) + 1);
}

/** Test/ops hook: how many walks a pool-wide verdict ended, per (origin, model). */
export function poolWideRefusalsForTest(): ReadonlyMap<string, number> {
  return _poolWideRefusals;
}

/** Test/ops hook: the pool-wide verdict this refusal would earn. */
export function poolWideVerdictForTest(
  targetUrl: string,
  status: number,
  retryAfterHeader: string | null,
  refusedAddresses: number,
): boolean {
  try {
    const u = new URL(targetUrl);
    return (
      status === 429 &&
      zenPoolIsGlobal(u) &&
      retryAfterLooksDaily(retryAfterHeader) &&
      refusedAddresses >= POOL_WIDE_EVIDENCE_MIN
    );
  } catch {
    return false;
  }
}

/** Test/ops hook: the penalty this 429 would earn. */
export function penaltyForTest(res: Response, bodyText: string): number {
  return quotaPenaltyMs(res, bodyText);
}

function quotaPenaltyMs(res: Response, bodyText: string): number {
  const ra = res.headers.get("retry-after");
  let ms = 0;
  if (ra) {
    const secs = Number.parseInt(ra.trim(), 10);
    if (Number.isFinite(secs) && secs > 0) ms = secs * 1000;
  }
  // The provider throttled momentarily: neither a quota nor a per-address problem.
  //
  // The `ms === 0` guard was wrong: kilo's transient 429s DO carry a Retry-After
  // (measured p50 13s), so the transient verdict only fired when the header was
  // missing - exactly the case that does not happen. Everything else fell through to
  // the 5-minute penalty, which is the park this was written to avoid.
  if (TRANSIENT_UPSTREAM_429.test(bodyText)) {
    return Math.min(ms > 0 ? ms : TRANSIENT_PENALTY_MS, TRANSIENT_PENALTY_MAX_MS);
  }
  const quotaBody = /FreeUsageLimitError|Free usage limit reached/i.test(bodyText);
  if (!quotaBody && ms < QUOTA_PENALTY_MIN_MS) return PENALTY_MS;
  if (ms === 0) ms = QUOTA_PENALTY_MIN_MS;
  return Math.min(Math.max(ms, QUOTA_PENALTY_MIN_MS), QUOTA_PENALTY_MAX_MS);
}

let _preferred: { url: string; until: number; origin?: string } | null = null;
// origin -> the relay that served it most recently, used for walk ORDER only
const _lastGood = new Map<string, { url: string; until: number; count: number }>();
// Requests currently in flight per relay URL.
//
// Sticky is what makes the connection warm, but it is chosen per-request with no
// knowledge of other requests in flight. A MoA turn is THREE concurrent
// requests, so all three picked the same sticky head, one was served and the
// other two spent the same address into a 429 and had to walk - measured
// 2026-11-19: rounds of 3, 2/12 failed taking 17s and 19s.
const _inflight = new Map<string, number>();
// A daemon restart forgets which relay was serving, so the first request after a
// restart starts on the pinned/active relay again and pays a round-trip to
// relearn that its row is spent. The map is small and stable - one entry per
// origin - so it is worth carrying across restarts, exactly like the spent
// evidence already is.
const LAST_GOOD_FILE = path.join(BANSOS_DIR, "relay-last-good.json");
let _lastGoodLoaded = false;
let _lastGoodSavedAt = 0;

function loadLastGood(): void {
  if (_lastGoodLoaded) return;
  _lastGoodLoaded = true;
  try {
    const raw = readJson<{
      origins?: Record<string, { url?: string; until?: number; count?: number }>;
    }>(LAST_GOOD_FILE);
    const now = Date.now();
    for (const [origin, e] of Object.entries(raw?.origins ?? {})) {
      if (e && typeof e.url === "string" && typeof e.until === "number" && e.until > now) {
        _lastGood.set(origin, { url: e.url, until: e.until, count: e.count ?? 0 });
      }
    }
  } catch {
    /* no state yet - a first boot or an unreadable file */
  }
}

function saveLastGood(): void {
  const origins: Record<string, { url: string; until: number; count: number }> = {};
  for (const [origin, e] of _lastGood) {
    if (e.until > Date.now()) origins[origin] = e;
  }
  _lastGoodSavedAt = Date.now();
  try {
    writeJsonAtomic(LAST_GOOD_FILE, { origins }, 0);
  } catch {
    /* a read-only state dir must never break the request path */
  }
}
const _penalty = new Map<string, number>();

/**
 * Proven servers per (origin, relay): the relays that have actually SUCCEEDED for this
 * upstream, with the moment they last did.
 *
 * The scheduler ranking (`rankedRelays`) is built for Vercel's FOT/account budget, so it
 * orders the fleet by an axis that says nothing about whether a relay can serve zen.
 * Measured 2026-11-20 over the month: `hkg1-nyan11` served 1814/1814 zen requests (100%)
 * while sitting at position 81 of 221, behind relays with no zen history at all.
 *
 * This map is deliberately one-sided: it only records SUCCESSES. A relay absent from it
 * keeps its scheduler position, so nothing is ever hidden by a missing record - only
 * promoted by a positive one. Persisted because a restart otherwise relearns the same
 * lesson at the cost of one dead round-trip per request until it does.
 */
const _proven = new Map<string, Map<string, number>>();
const PROVEN_TTL_MS = 6 * 60 * 60_000;
// How many proven relays may jump to the head of a walk. Small on purpose: the walk visits
// ~13 of 223 candidates, and a longer head would stop the fleet from sampling new ones.
const PROVEN_HEAD_LIMIT = 3;
const PROVEN_FILE = path.join(BANSOS_DIR, "relay-proven.json");
let _provenLoaded = false;
let _provenSavedAt = 0;

function loadProven(): void {
  if (_provenLoaded) return;
  _provenLoaded = true;
  try {
    const raw = readJson<{ origins?: Record<string, Record<string, number>> }>(PROVEN_FILE);
    const now = Date.now();
    for (const [origin, relays] of Object.entries(raw?.origins ?? {})) {
      const m = new Map<string, number>();
      for (const [url, at] of Object.entries(relays ?? {})) {
        if (typeof at === "number" && now - at <= PROVEN_TTL_MS) m.set(url, at);
      }
      if (m.size) _proven.set(origin, m);
    }
  } catch {
    /* first boot */
  }
}

function saveProven(): void {
  const origins: Record<string, Record<string, number>> = {};
  const now = Date.now();
  for (const [origin, m] of _proven) {
    const out: Record<string, number> = {};
    for (const [url, at] of m) if (now - at <= PROVEN_TTL_MS) out[url] = at;
    if (Object.keys(out).length) origins[origin] = out;
  }
  _provenSavedAt = Date.now();
  try {
    writeJsonAtomic(PROVEN_FILE, { origins }, 0);
  } catch {
    /* never break the request path for bookkeeping */
  }
}

/** Record that this relay served this origin. */
function noteProvenServed(origin: string | undefined, url: string): void {
  if (!origin) return;
  loadProven();
  let m = _proven.get(origin);
  if (!m) {
    m = new Map();
    _proven.set(origin, m);
  }
  m.set(url, Date.now());
  // Bounded write: the request path already writes last-good at most once a minute.
  if (Date.now() - _provenSavedAt > 60_000) saveProven();
}

/** Relays proven for this origin, freshest first. Empty when nothing is known. */
function provenRelaysFor(origin: string | undefined, now = Date.now()): string[] {
  if (!origin) return [];
  loadProven();
  const m = _proven.get(origin);
  if (!m || m.size === 0) return [];
  return [...m.entries()]
    .filter(([, at]) => now - at <= PROVEN_TTL_MS)
    .sort((a, b) => b[1] - a[1])
    .map(([url]) => url);
}

// The penalty map is keyed by relay URL only, but the quota bucket is NOT:
// the upstream limiter keys it on the request's x-real-ip, and the relay's
// egress address is what the edge stamps there. Production
// (opencode.ai) and the STAGE (dev.opencode.ai) are separate deployments
// with separate databases, so the SAME relay has a separate bucket on each.
//
// A relay spent on production is therefore NOT spent on the stage. Keying
// the penalty by target as well keeps a production outage from hiding the
// stage's fresh buckets - which is the exact situation the stage exists for.
//
// The bucket is ALSO split per model, but not by the whole id: the upstream
// row for a model that carries its own rateLimit is
// YYYYMMDD + modelId.slice(0,2) (util_ipRateLimiter.ts:25), so the row is
// keyed by the FIRST TWO CHARACTERS of the id. Ids sharing a prefix share a
// row: "deepseek-v4.1-flash-free" and "deepseek-v4-flash" both land on "de".
//
// Keying the penalty by the same prefix is what makes the penalty mean
// something upstream agrees with. Keying by the whole id would let the
// daemon keep using an address whose "de" row is already spent, and would
// miss the fact that two different ids are one budget.
//
// Measured 2026-10-29: a 429 on one id must not hide the other ids on the
// same address, but it MUST hide the ids that share its two-character
// prefix.
function penaltyKey(url: string, target: URL, model?: string): string {
  // The prefix is what the upstream keys on. Two characters is what
  // util_ipRateLimiter.ts uses, so "de" is the row for every deepseek-*.
  const prefix = model ? model.slice(0, 2) : "";
  return prefix ? `${target.origin}|${url}|${prefix}` : `${target.origin}|${url}`;
}

// The fleet scheduler (bansos_relay_rotate.sh) publishes the ranking it computed
// each tick: ready for the model in use, under the FOT cap, lowest usage first.
// Honouring it here is what makes the retry and the scheduled rotation agree —
// otherwise a retry picks whatever sits next in relay-state.json, which can be the
// account the scheduler is actively resting (main/neko were 73% and 84% of cap
// while ytk7 idled at 17%).
// Resolved per call, not at import: tests and `bansos doctor` point it elsewhere.
//
// BANSOS_DIR must win over the home directory: a test run with an isolated
// state dir would otherwise read the PRODUCTION ranking and splice live
// relays into the candidate list, so a test that expects "stub A fails,
// stub B answers" would send the second attempt to a real deployment.
function rankFile(): string {
  return process.env.BANSOS_RELAY_RANK
    || (process.env.BANSOS_DIR
      ? path.join(process.env.BANSOS_DIR, "logs", ".relay-rank.json")
      : path.join(os.homedir(), ".bansos", "logs", ".relay-rank.json"));
}
const RANK_MAX_AGE_MS = 30 * 60_000;
let _rankCache: { key: string; urls: string[] } | null = null;

// ── Identity cooldowns
//
// The ladder is now the SAME for every provider: WARP -> free pool -> relay walk ->
// house IP -> paid pool. Uniformity has one cost the per-target gating used to avoid:
// a single-identity rung that is spent answers 429 on every request, and asking it each
// time pays its latency for a verdict we already know.
//
// WARP is the case that matters (zen's bucket is global, so WARP is refused there for
// hours at a time). A refusal marks the identity spent for this (origin, model) row and
// the rung is skipped until the cooldown passes, which keeps "WARP first" honest without
// turning it into "WARP first, then wait, every single request".
const IDENTITY_SPENT_MS = 60_000;
const _identitySpent = new Map<string, number>();
function identityKey(kind: string, origin: string, model?: string): string {
  return `${kind}|${origin}|${model ?? ""}`;
}
function identitySpent(kind: string, origin: string, model?: string): boolean {
  const key = identityKey(kind, origin, model);
  const until = _identitySpent.get(key);
  if (until === undefined) return false;
  if (until <= Date.now()) {
    _identitySpent.delete(key);
    return false;
  }
  return true;
}
function markIdentitySpent(kind: string, origin: string, model?: string): void {
  _identitySpent.set(identityKey(kind, origin, model), Date.now() + IDENTITY_SPENT_MS);
}

// Targets whose upstream counter is shared across addresses: a residential exit there is
// pure cost (the request spends bandwidth to receive the same 429 the house IP got).
// Measured 2026-11-20 on zen: six residential ASes, one counter. The ladder keeps its
// shape for these targets - only the PAID rung is skipped, because it is the one that
// costs money.
const SHARED_POOL_TARGETS = new Set<string>([
  "https://opencode.ai",
  "https://dev.opencode.ai",
]);

function rankedRelays(): string[] {
  try {
    const st = fs.statSync(rankFile());
    const key = `${st.mtimeMs}:${st.size}`;
    if (_rankCache && _rankCache.key === key) return _rankCache.urls;
    const data = JSON.parse(fs.readFileSync(rankFile(), "utf8")) as { at?: number; rank?: unknown };
    const urls = Array.isArray(data.rank) ? data.rank.filter((u): u is string => typeof u === "string") : [];
    const at = typeof data.at === "number" ? data.at * 1000 : 0;
    // A stale ranking is worse than none: it would pin the retry to accounts the
    // hourly FOT refresh has since seen fill up.
    if (urls.length === 0 || (at > 0 && Date.now() - at > RANK_MAX_AGE_MS)) {
      // Drop it: returning the cached copy would keep a stale ranking alive for the
      // rest of the process, which is the exact failure this check exists to avoid.
      _rankCache = null;
      return [];
    }
    _rankCache = { key, urls };
    return urls;
  } catch {
    return [];   // no ranking published yet: fleet order is the fallback
  }
}

function penalized(url: string, now: number, target?: URL, model?: string): boolean {
  // A model-scoped penalty must not hide the address for the other models
  // (the bucket is per address AND per model), and an address-scoped penalty
  // must not hide it for another deployment. So a candidate is skipped when
  // ANY of its keys is live: the unscoped key (deployment-wide), the
  // model-scoped key, and the bare URL (the legacy shape).
  const keys = target
    ? [penaltyKey(url, target), ...(model ? [penaltyKey(url, target, model)] : []), url]
    : [url];
  for (const key of keys) {
    const until = _penalty.get(key);
    if (until === undefined) continue;
    if (until <= now) {
      _penalty.delete(key);
      continue;
    }
    return true;
  }
  return false;
}
// Exposed for `bansos doctor` and tests; not part of the request path.
export function relayRetryState(): { preferred: string; preferredOrigin: string; penalized: string[] } {
  const now = Date.now();
  const live = _preferred && _preferred.until > now ? _preferred : null;
  return {
    preferred: live ? live.url : "",
    // WHICH deployment the preferred relay failed on.
    //
    // The preferred relay is per-ORIGIN: it is stamped when the active relay
    // fails for one target, and a different target's failover says nothing about
    // this one. A consumer that watches a specific upstream (the deepseek healer
    // watches the `de` row on production opencode.ai) must be able to tell its
    // own refusal from unrelated traffic — measured 2026-11-16: a kilo failover
    // set `preferred` with no origin reported, which the deepseek healer read as
    // "the relay I care about refused".
    preferredOrigin: live?.origin ?? "",
    // The penalty keys are "<target origin>|<relay url>" or
    // "<target origin>|<relay url>|<model id>" so a relay spent on production
    // is not hidden from the stage, and a relay spent for one model is not
    // hidden for the others. Report the relay URL alone: that is what a
    // caller wants to know.
    penalized: [..._penalty.entries()]
      .filter(([, u]) => u > now)
      .map(([key]) => key.slice(key.indexOf("|") + 1).split("|")[0] ?? key),
  };
}

// Round-robin cursors, one per (target origin, model).
//
// A relay's upstream bucket is per egress address, so a target that is
// reached through many relays (both opencode deployments: the fleet's
// addresses each land in their own daily row) can serve far more traffic
// when consecutive requests land on DIFFERENT relays. The cursor is what
// makes that happen: without it the first candidate keeps winning and a
// single relay's bucket is the only one ever used.
//
// Per model as well: each model has its own bucket per address, so two
// models must not share one cursor position - they would hit the same
// address together.
const _spreadCursor = new Map<string, number>();

function nextSpreadOffset(origin: string, model: string | undefined, count: number): number {
  if (count <= 0) return 0;
  const key = model ? `${origin}|${model}` : origin;
  const cur = _spreadCursor.get(key) ?? 0;
  _spreadCursor.set(key, (cur + 1) % count);
  return cur % count;
}

// Targets whose upstream quota bucket is per egress address, so spreading
// requests across relays multiplies the allowance.
//
// The bucket key is the request's x-real-ip header (upstream
// util_handler.ts:99 -> util_ipRateLimiter.ts:22), falling back to the
// literal "unknown" when the header is absent. The fleet handler strips
// x-real-ip, so every relay's request arrives WITHOUT it and the upstream
// stamps the RELAY's own egress address there. One address = one bucket.
//
// Verified 2026-10-29 with the canonical contract, same model, same body,
// same minute: relay = 200 billing_source=free, HOME-direct = 429
// FreeUsageLimitError. Two addresses, two buckets. The bucket is also split
// PER MODEL (dailyInterval = YYYYMMDD + modelId.slice(0,2) for a model
// with its own rateLimit) and resets at 00:00 UTC.
//
// So BOTH opencode deployments qualify:
//   * production (opencode.ai) - the fleet's addresses are independent
//     buckets there too. Pinning one relay for 2 minutes drains one bucket
//     and leaves 159 untouched; spreading multiplies the lane's daily
//     capacity by the fleet size.
//   * the STAGE (dev.opencode.ai) - a separate deployment with its own
//     database, so its buckets are a different row set entirely.
//
// The old comment here claimed production "is shared with every anonymous
// client on the internet" and therefore does not qualify. That was the
// misread that kept the fleet pinned to one address: a shared "unknown" row
// exists for requests that arrive with NO x-real-ip, but a relayed request
// is stamped with the relay's address, so it never touches that row.
const SPREAD_TARGETS = new Set<string>([
  "https://opencode.ai",
  // The zen STAGE deployment. It is a SEPARATE opencode app with its own
  // database, so the per-IP daily bucket is a different row set than
  // production's. The fleet's egress addresses have never been counted
  // there, so a relay that is spent on production still has room on the
  // stage.
  "https://dev.opencode.ai",
  // The keyless per-address gateways. Their limiter is keyed on the egress
  // address, so ONE relay carrying all the traffic is the worst possible
  // arrangement: its row (6-8 requests, measured) drains and the caller gets a
  // 429 it did not have to get. Spreading costs nothing - the bytes are the same
  // either way (gzip is on) and FOT is metered PER ACCOUNT, so spreading is what
  // keeps each of the 8 Hobby accounts under its 10 GB.
  "https://api.kilo.ai",
  "https://api.llm7.io",
  "https://api.beatapi.io",
]);

// A relay can refuse a target it has not been taught about: the fleet's
// allowlist is per deployment, so a relay deployed before a new target was
// added answers 403 "forbidden: target not allowlisted".
//
// That is a property of THAT relay, not of the target: another relay in the
// fleet may well forward it. So a refusal must move on to the next relay
// instead of ending the request - otherwise one stale deployment turns into
// a fleet-wide failure for that target.
//
// Only 403 qualifies. A 400 is the UPSTREAM rejecting the request body, and
// the upstream will reject the same body through every relay, so retrying it
// just multiplies the round trips.
function isRelayRefusal(status: number): boolean {
  return status === 403;
}

function isSpreadTarget(origin: string): boolean {
  return SPREAD_TARGETS.has(origin);
}

/**
 * Does this upstream meter its free tier per (egress ADDRESS, model row)?
 *
 * The caller needs this to size a non-fleet-wide 429 park. Both kinds of target
 * qualify: the keyless per-address gateways (kilo, llm7, beat) and the opencode
 * deployments (production and stage), whose limiter keys its row on the request's
 * `x-real-ip` - which the fleet strips, so the relay's own egress address lands in
 * the row (inference-ip.ts / ipRateLimiter.ts).
 *
 * It is deliberately NOT `isIpBucketTarget`: that one is the narrower
 * "one address already holds only 6-8 requests" set, which is why production is
 * excluded from it. Parking, by contrast, only needs to know whether a 429 speaks
 * about ONE address or about the model, and for every target here it speaks about
 * one address.
 */
export function isPerAddressMetered(url: string | undefined): boolean {
  if (!url) return false;
  try {
    const origin = new URL(url).origin;
    return IP_BUCKET_TARGETS.has(origin) || SPREAD_TARGETS.has(origin);
  } catch {
    return false;
  }
}

export function resetRelayRetryState(): void {
  _preferred = null;
  _lastGood.clear();
  // The proven map has to be cleared with the rest: it promotes relays to the head of the
  // walk, so a record surviving a reset leaks one test's fleet into the next one's order.
  // (Measured: 7 tests failed on relay ORDER until this line existed.) The file is left
  // alone for the same reason as the spent evidence - it is the live daemon's state.
  _proven.clear();
  _provenLoaded = false;
  _provenSavedAt = 0;
  // Forget in memory only: the file is the "previous process" and must survive,
  // exactly like the spent evidence. Clearing the flag makes the next call
  // re-read it, which is what a restart does.
  _lastGoodLoaded = false;
  _lastGoodSavedAt = 0;
  _penalty.clear();
  _spreadCursor.clear();
  _quotaRejected.clear();
  _quotaUntil.clear();
  // The on-disk evidence is NOT deleted. It is the live daemon's state: the
  // knowledge of which addresses are spent for this UTC day, which is what
  // keeps a closed lane failing in 1ms instead of walking 13 dead relays.
  //
  // Deleting it used to be the intent ("reset the fleet from scratch"), but
  // the function is called by the TEST SUITE, and the tests run against
  // BANSOS_DIR - which is the real ~/.bansos unless the isolate.ts preload
  // is loaded. On 2026-10-31 a test file was run without that preload and
  // deleted ~/.bansos/quota-evidence.json: the daemon restarted into an
  // empty map and lost the whole shortcut.
  //
  // The file now expires on its own (the upstream's row refills at 00:00
  // UTC), so nothing needs to delete it.
}

// Test seam: reset the spread rotation cursor.
//
// The cursor makes consecutive requests start on a DIFFERENT address, so a
// test that wants to prove "this address is not chosen again" has to pin the
// start. Without this, the proof depends on the rotation's phase.
export function resetSpreadCursorForTest(): void {
  _spreadCursor.clear();
}

// Test seam: make every penalty look expired.
//
// The penalty map's lifetime (10min-6h) is SHORTER than the spent evidence's
// (until 00:00 UTC), so a test needs to be able to expire the penalties while
// keeping the evidence - that is the state the walk used to mishandle.
//
// The deadline is moved to the PAST relative to now, because penalized()
// compares `until <= now` against the current clock.
export function expirePenaltyForTest(now = Date.now()): void {
  for (const [key, until] of _penalty) {
    if (until > now) _penalty.set(key, now - 1);
  }
}

// Test seam: reload the persisted spent evidence into the in-memory counter,
// exactly as module load does. Lets a test stage pre-existing evidence the
// way a long-running daemon accumulates it across requests.
export function restoreQuotaEvidenceForTest(): void {
  restoreQuotaEvidence();
}

// A loopback relay never puts the credential on a wire, so the cleartext rule
// does not apply to it. Everything else over plain http is a real leak risk and a
// wasted round-trip (the remote http relays refuse keyed traffic outright).
function isLoopbackRelay(u: string): boolean {
  return /^http:\/\/(127\.0\.0\.1|localhost|\[::1\])(:\d+)?(\/|$)/i.test(u);
}

function relayCandidates(state: RelayState, now: number, target?: URL, model?: string, keyed = false): string[] {
  loadLastGood();
  const out: string[] = [];
  const push = (u: string) => {
    if (!u || out.includes(u) || penalized(u, now, target, model)) return;
    // A request that carries an upstream credential must not be tunneled through
    // a cleartext hop. Relay hosts that are reachable over plain http guard
    // themselves (the Nodaroo relay answers 401 "keyed traffic is not accepted on
    // this relay"), so trying one only burns a round-trip; and if it did accept,
    // the key would cross the wire in the clear. Skip them for keyed traffic and
    // keep them for the keyless lanes (kilo, llm7).
    if (keyed && !u.startsWith("https://") && !isLoopbackRelay(u)) return;
    out.push(u);
  };
  // The preferred relay is only pinned when it is NOT a per-egress-bucket
  // target. Both opencode deployments qualify now: the upstream bucket is
  // keyed on the request's x-real-ip, and the fleet strips that header, so
  // the relay's own egress address lands in the row. Sticking to one relay
  // throws away the other ~159 buckets.
  const spread = target ? isSpreadTarget(target.origin) : false;
  if (!spread && _preferred && _preferred.until > now && (!target || !_preferred.origin || _preferred.origin === target.origin)) {
    push(_preferred.url);
  }
  // A relay that served this origin recently is the cheapest first guess: on a
  // per-egress-address gateway its row still has room, while the active relay's
  // may not. ORDER ONLY - the pin, the penalties and the telemetry above are
  // untouched, and a spread target keeps its own rotation.
  // A per-address gateway keeps ONE relay for a few requests instead of rotating
  // on every call: sticking until the row dies pays a guaranteed round-trip every
  // few requests, while rotating always pays a cold start every time (1.7s vs
  // 3.1s, measured 2026-11-19). Five uses keeps the connection warm and leaves the
  // row alive. opencode's lanes keep rotating per request - their rows are deep.
  const ipBucket = target ? IP_BUCKET_TARGETS.has(target.origin) : false;
  const lastGood = target ? _lastGood.get(target.origin) : undefined;
  // Concurrency-aware sticky: one address serves one request at a time.
  //
  // Without this the sticky head collects every concurrent request from the same
  // turn (MoA sends 3), and all but one spend it into a 429. Above the cap the
  // list simply falls through to the rotation below, so the second and third
  // concurrent requests land on different addresses.
  const stickyBusy = lastGood ? (_inflight.get(lastGood.url) ?? 0) >= IP_BUCKET_STICKY_CONCURRENCY : false;
  if (
    (!spread || ipBucket) &&
    lastGood &&
    lastGood.until > now &&
    !stickyBusy &&
    (ipBucket || lastGood.count < IP_BUCKET_STICKY_USES) &&
    state.relays.some((r) => r.url === lastGood.url)
  ) {
    push(lastGood.url);
  }
  push(state.url);
  // A relay that has PROVEN it can serve this origin goes first.
  //
  // The scheduler ranking above is built for Vercel's FOT/account budget, not for this
  // upstream's health: measured 2026-11-20 over the month, `hkg1-nyan11` was 1814/1814
  // (100%) for zen yet sat at position 81 of 221, behind relays that had never served a
  // single zen request. Ranking by the wrong axis buries the addresses that actually work.
  //
  // This map only ever holds relays that SUCCEEDED for this origin, so it can promote but
  // never hide: a relay with no history keeps its scheduler position, and a refused one is
  // already excluded by `penalized`. Order only - the pin, penalties and telemetry are
  // untouched.
  // proven list is a HINT, not a bypass: it must go through push() like everything else
  //
  // NOT applied to a spread target, and that is the whole point of the distinction. On a
  // per-egress-block upstream the ROTATION is what finds capacity: pinning the walk to the
  // relay that worked last drains one block while ~200 others sit untouched - the exact
  // anti-pattern this file already documents ("pinning one relay for 2 minutes drains one
  // bucket and leaves 159 untouched"). Measured 2026-11-20: promoting the proven relay on a
  // spread target stopped the fleet from ever sampling a new address, which also starved
  // the spent-evidence that the race depends on.
  //
  // Where it IS useful: a keyless per-address gateway, where one relay is a complete answer
  // and re-learning which one works costs a round-trip per request.
  const proven = spread ? [] : provenRelaysFor(target?.origin, now).slice(0, PROVEN_HEAD_LIMIT);
  for (const u of proven) push(u);
  const ranked = rankedRelays();
  for (const u of ranked) push(u);
  for (const r of state.relays) push(r.url);
  // One address, one request at a time.
  //
  // A relay URL is one egress address, and the upstream bucket is keyed on that
  // address, so two concurrent requests through the SAME relay spend one row
  // twice and the second one walks. Measured 2026-11-20 on the pinned self-hosted
  // relay (0.5 vCPU, single thread): success fell 77.6% -> 56.4% -> 47.8% -> 30.6%
  // as in-flight requests went 1 -> 2 -> 3 -> 4+, and it burned 720s of pure
  // waiting in six hours (40% of all time spent there). WARP, which spreads over
  // its own tunnel, stayed at 99.7-100% at every level - so this is the address,
  // not the load.
  //
  // The sticky head already refuses to collect a MoA turn (IP_BUCKET_STICKY_CONCURRENCY).
  // This is the same rule applied to the WHOLE list: a busy candidate is not
  // dropped (it may be the only capacity left) - it is simply tried last, after
  // every idle address has had its chance.
  const idle: string[] = [];
  const busy: string[] = [];
  for (const u of out) ((_inflight.get(u) ?? 0) > 0 ? busy : idle).push(u);
  const free = idle.concat(busy);
  const stickyHead =
    ipBucket && lastGood && lastGood.until > now && !stickyBusy && lastGood.count < IP_BUCKET_STICKY_USES;
  if (spread && !stickyHead && free.length > 1) {
    // Rotate the list so consecutive requests start on a different relay.
    // The cursor is per (origin, model): each model has its own daily bucket
    // per address, so two different models must not share one rotation
    // position - they would land on the same address together and drain it
    // twice as fast.
    const off = nextSpreadOffset(target!.origin, model, free.length);
    const rotated = free.slice(off).concat(free.slice(0, off));
    // Interleave FAMILIES at the head.
    //
    // The 161 Vercel relays spend ONE shared bucket upstream (measured twice
    // 2026-11-19), while the Netlify/Cloady/Abasthan/Workers relays each have
    // their own. Plain rotation put ~160 Vercel URLs ahead of a working Netlify
    // relay, so a walk spent its whole deadline on one family and reported a 429
    // that a ready relay could have served.
    //
    // Round-robin by family, so the first N candidates are N different egress
    // identities. Cost when Vercel is healthy: nothing - the head is still a
    // Vercel relay, and the sticky window still applies.
    //
    // Interleaved in TWO passes so the family round-robin cannot drag a busy
    // address back in front of an idle one - that would undo the partition above.
    const idleSet = new Set(idle);
    const rotIdle = rotated.filter((u) => idleSet.has(u));
    const rotBusy = rotated.filter((u) => !idleSet.has(u));
    const ordered = interleaveByFamily(rotIdle).concat(interleaveByFamily(rotBusy));
    // A family that already answered 429 for this model goes last: its siblings
    // share the upstream egress and are refusals the walk was paying one by one.
    const spent = target ? [...quotaSpentAddresses(target, model)] : [];
    return demoteSpentFamilies(ordered, spent);
  }
  return free;
}

/**
 * Reorder so the head contains one candidate per relay family.
 *
 * Order within a family is preserved, and so is the relative order of families
 * (the first family still comes first), so a healthy fleet behaves exactly as
 * before - this only matters once the first family turns out to be spent.
 */
export function interleaveByFamily(urls: string[]): string[] {
  if (urls.length < 2) return urls;
  const queues = new Map<string, string[]>();
  for (const u of urls) {
    const f = relayFamily(u);
    const q = queues.get(f);
    if (q) q.push(u);
    else queues.set(f, [u]);
  }
  if (queues.size < 2) return urls;
  const order = [...queues.keys()];
  const out: string[] = [];
  let added = true;
  while (added) {
    added = false;
    for (const f of order) {
      const q = queues.get(f)!;
      const next = q.shift();
      if (next) {
        out.push(next);
        added = true;
      }
    }
  }
  return out;
}

/**
 * Move the candidates of an already-spent FAMILY behind the fresh ones.
 *
 * `penalized()` drops the addresses that answered 429 for this (deployment,
 * model), but one address answering does not remove its siblings: the 161 Vercel
 * relays present ONE upstream egress, so the next Vercel candidate is a
 * guaranteed refusal that costs a round-trip before the walk reaches a family
 * that still has room.
 *
 * Measured 2026-11-21 on a spent model: the walk paid 6-7 refusals per request,
 * so the SAME request took 9.1-11.0s on five consecutive calls and never
 * converged, while the head of a fresh family answered in 1.4s.
 *
 * A DEMOTION, not a skip. The family skip stays off for zen on purpose (there the
 * shared bucket behaves like a throttle window, and a relay refusing now may
 * serve a minute later), so the tail keeps every candidate reachable - this only
 * stops paying six refusals before trying them.
 *
 * `bar` is 3 distinct spent addresses, so one throttled relay cannot demote a
 * whole family on its own.
 */
export function demoteSpentFamilies(urls: string[], spent: Iterable<string>, bar = 3): string[] {
  if (urls.length < 2) return urls;
  const per = new Map<string, number>();
  for (const u of spent) {
    const f = relayFamily(u);
    per.set(f, (per.get(f) ?? 0) + 1);
  }
  if (per.size === 0) return urls;
  const fresh: string[] = [];
  const tail: string[] = [];
  for (const u of urls) ((per.get(relayFamily(u)) ?? 0) >= bar ? tail : fresh).push(u);
  return tail.length === 0 ? urls : fresh.concat(tail);
}

// The model id in a request body, when the body is a JSON string.
//
// The upstream counts a request against a daily bucket keyed by (egress
// address, model), so the penalty and the spread rotation must know which
// model is being asked for. The body is a string on this path (the daemon
// passes a JSON string so a retry can replay it), and a non-JSON or
// stream body simply yields undefined - the penalty then stays
// deployment-scoped, which is the conservative choice.
function bodyModel(body: BodyInit | null | undefined): string | undefined {
  if (typeof body !== "string") return undefined;
  // A cheap pre-check: the model id is always inside a JSON object, so a
  // body that cannot contain it is skipped without parsing.
  if (!body.includes('"model"')) return undefined;
  try {
    const parsed = JSON.parse(body) as { model?: unknown };
    return typeof parsed.model === "string" && parsed.model ? parsed.model : undefined;
  } catch {
    return undefined;
  }
}

// relay-aware fetch: direct when disabled, else POST via the relay, falling back
// to the next relay on a retryable status and finally to a direct fetch on
// a transport error. `init.body` must be replayable (server.ts passes a string).
export async function relayFetch(
  state: RelayState,
  targetUrl: string,
  init: RequestInit = {},
  relayPermitted = true,
): Promise<Response> {
  if (!relayPermitted || !state.enabled || !state.url) return fetch(targetUrl, init);

  const u = new URL(targetUrl);
  if (!ALLOWED_TARGETS.includes(u.origin)) return fetch(targetUrl, init);

  // A keyed request (an upstream credential in Authorization) is never tunneled
  // through a cleartext relay: the http relays refuse it by design, and if one
  // did not, the key would cross the wire unencrypted.
  const keyed = new Headers(init.headers as HeadersInit | undefined).has("authorization");

  // A streaming/async body can only be sent once; keep the single-attempt path.
  if (init.body && typeof init.body !== "string" && !(init.body instanceof Uint8Array)) {
    if (keyed && state.url && !state.url.startsWith("https://") && !isLoopbackRelay(state.url)) {
      return fetch(targetUrl, init);
    }
    return relayOnce(state.url!, u, init, null);
  }

  const now = Date.now();
  const spread = isSpreadTarget(u.origin);
  // How many addresses one request may try before the caller gets the 429.
  //
  // Measured over 316 real Ernie 429s: median 0s (a park, not a walk), p90
  // 11.8s, MAX 50s. The tail is the whole problem - a chat turn that hangs 50
  // seconds and then fails is worse than one that fails in 10, because the caller
  // cannot tell it apart from a slow model.
  //
  // A per-address row is shallow (6-8) and the sticky window keeps the head
  // fresh, so five candidates is enough to cross a dry head. opencode's rows are
  // deep but its fleet is often mostly spent, so it keeps the wide walk.
  const maxAlternates = IP_BUCKET_TARGETS.has(u.origin)
    ? IP_BUCKET_WALK_ALTERNATES
    : spread
      ? MAX_SPREAD_ALTERNATES
      : MAX_ALTERNATES;
  // The model id decides WHICH daily bucket the upstream counts this request
  // against (util_ipRateLimiter.ts: dailyInterval = YYYYMMDD +
  // modelId.slice(0,2) for a model with its own rateLimit), so the penalty
  // and the spread cursor are both scoped to it.
  const model = bodyModel(init.body);
  // The FULL candidate list is the denominator for "is this model really
  // exhausted?": the fleet has ~160 addresses, and a 429 on the first 13 of
  // them says nothing about the other 147. The daemon must not park a model
  // fleet-wide on that evidence, or the lane dies while most of the fleet is
  // still fresh.
  const allCandidates = relayCandidates(state, now, u, model, keyed);
  // The walk is bounded at 1 + MAX_SPREAD_ALTERNATES candidates. When the
  // fleet is mostly known-spent for this row, take the FIRST unspent
  // candidate instead of slicing blindly: with a cursor that restarts every
  // daemon boot and ~60 relays already drained on the stage's rows, a blind
  // slice could burn its whole budget on dead addresses while 95 fresh ones
  // sat behind it (measured 2026-10-30: Hermes-shaped traffic — one big body
  // per turn, ~4 requests per turn — drained the stage's bi+mu rows from
  // healthy to 429-instant in half an hour, because each request walked
  // straight into yesterday's spent addresses). A false "spent" here only
  // costs one skipped address; the penalty expires on its own.
  const walkBudget = 1 + maxAlternates;
  let candidates = allCandidates;
  if (spread && allCandidates.length > walkBudget) {
    const nowMs = Date.now();
    // An address is spent if EITHER map says so.
    //
    // penalized() is the penalty map: a short-lived (10min-6h) entry that the
    // upstream's Retry-After sets. _quotaRejected is the distinct-address
    // evidence: it says this address answered 429 for this row TODAY, and it
    // lives until the upstream's row refills at 00:00 UTC.
    //
    // Consulting only the penalty map was the bug. The penalty expires long
    // before the row does, so a spent address came back as a candidate and
    // the walk hit it again: measured 2026-10-31, the stage answered 429 on
    // "muse-spark-1.3-contributor-free" for three consecutive requests
    // (40.9s / 38.8s / 39.5s) while 121 FRESH addresses still answered 200
    // on the same row - the walk was probing known-dead addresses and then
    // paying the production walk for the fallback.
    const spentSet = quotaSpentAddresses(u, model);
    const unspent = allCandidates.filter(
      (url) => !penalized(url, nowMs, u, model) && !spentSet.has(url),
    );
    if (unspent.length > 0) {
      // Keep the rotation order; just start at the freshest address.
      const head = unspent[0]!;
      const i = allCandidates.indexOf(head);
      candidates = allCandidates.slice(i, i + walkBudget);
    } else {
      candidates = allCandidates.slice(0, walkBudget);
    }
  } else {
    candidates = allCandidates.slice(0, walkBudget);
  }
  // Every candidate is currently marked spent: its egress IP's allowance is
  // used up. Do NOT re-probe one of them — go straight to this machine's own
  // address, which is a different client identity with its own allowance.
  if (candidates.length === 0) {
    const res = await fetch(targetUrl, init);
    // This machine's address is spent too, so on a per-IP gateway there is still a
    // THIRD identity left. Checking it here matters: this branch is reached exactly
    // when the daemon believes the whole fleet is out, which is the case most worth
    // rescuing - and it returns early, so without this the WARP path below would
    // never run when it is needed most (measured 2026-11-19: fleet marked spent +
    // house IP 429 answered 429 in 0.4s while a WARP IP was fresh).
    // This branch returns EARLY, before the walk and before the warp-first attempt,
    // so it cannot rely on either having run: every relay is already marked spent and
    // the house IP is the only thing tried. WARP is then the last identity left, and
    // skipping it was a real bug (measured: 0.4s 429 while a WARP IP was fresh).
    if (IP_BUCKET_TARGETS.has(u.origin)) {
      if (res.status === 429) await res.body?.cancel();
      const viaWarp = await warpAttempt(targetUrl, init, u, model);
      if (viaWarp) return viaWarp;
    }
    // The fleet is spent for this model (every relay carries a live penalty),
    // so the verdict still has to travel to the daemon - otherwise the model
    // would never be parked and every request would keep paying for a direct
    // fetch that also fails.
    return markFleetExhausted(res, fleetIsSpent(state, u, model));
  }
  // Compress once and reuse across attempts (a retry must not re-pay the CPU).
  const packed = await packBody(init.body);

  // One candidate's outcome. The body is read BEFORE the response is cancelled:
  // returning a cancelled Response as `last` used to surface as "Body is
  // unusable: Body has already been read" at the caller's res.text() — every
  // exhausted retry turned into a 502 that hid the real upstream status.
  type Attempt =
    | { kind: "ok"; url: string; res: Response; ms: number }
    | { kind: "quota"; url: string; res: Response; text: string }
    | { kind: "retry"; url: string; res: Response; text: string }
    | { kind: "refusal"; url: string; res?: Response; text?: string }
    | { kind: "transport"; url: string; timedOut?: boolean };

  // ONE clock for the whole failure path.
  //
  // The walk and the extra window each had their own 8s deadline, so a doomed
  // request paid first-attempt + 8s + 8s = 19-21s (measured 2026-11-19:
  // durationMs=19247, 21500, 19806). Two budgets that run back to back are one
  // budget of their sum, and the caller sees the sum.
  const failDeadline = Date.now() + FAILED_WALK_DEADLINE_MS;
  const outOfTime = (): boolean => Date.now() > failDeadline;
  // The walk's own clock. It does NOT bound the fallbacks any more - they have
  // FALLBACK_BUDGET_MS of their own, because a spent walk left them a remainder of zero
  // and a zero budget used to fabricate a 429 without asking anyone.
  const remainingWalkBudget = (): number => Math.max(0, failDeadline - Date.now());
  // The whole-request ceiling, across every identity. Each stage's budget is sensible;
  // their SUM is not (4 WARP attempts + 3 fallbacks ≈ 64s theoretically), so this is the
  // one number the caller can rely on. Measured worst FAILED request: 17.2s, so this
  // only bites on a pathological combination.
  const requestStartedAt = Date.now();
  const pastCeiling = (): boolean => Date.now() - requestStartedAt > REQUEST_CEILING_MS;

  // Families that already answered a quota 429 during THIS request.
  //
  // All 161 Vercel relays spend one shared bucket (measured twice, 2026-11-19:
  // 5 relays spread across the whole list uniformly 429 while 4 of 5 relays on
  // other hosts were fresh). Once one Vercel relay reports the bucket spent, the
  // next 160 are guaranteed refusals - walking them burns the deadline and
  // returns nothing, which is exactly how a request fails after 8s while a
  // Netlify relay was ready the whole time.
  const spentFamilies = new Set<string>();

  const attempt = async (url: string, probe = false): Promise<Attempt> => {
    let res: Response;
    // Hoisted so the catch can distinguish OUR deadline from a network fault.
    let budgetCtl: AbortController | null = null;
    const attemptStartedAt = Date.now();
    _inflight.set(url, (_inflight.get(url) ?? 0) + 1);
    try {
      // A probe deliberately sends the SMALLEST possible body for the same model.
      //
      // The upstream reads the whole request before it answers 429, so a refused
      // attempt costs (upload time on the wire), measured 2026-11-19 on one spent
      // relay: 0.56s at 20 tokens, 0.79s at 5k, 1.72s at 77k, 3.27s at 227k.
      // A sequential walk over real 300-890 KB turns therefore spends 16-29s
      // before it either finds room or gives up - the failure mode that looks
      // like "the model stopped being ready".
      //
      // Asking with a tiny body answers the only question the walk needs ("does
      // this address still have room?") in ~0.6s. Once one says yes, the real
      // body goes to THAT address.
      // The shape the probe must keep is decided by the TARGET, not by the walk:
      // the opencode deployments read the request frame (tools, `<env>`, stream),
      // a keyless gateway reads only the model. `spread` is exactly that
      // distinction, and it is already computed above.
      //
      // The attempt is BOUNDED by what is left of the walk clock. The deadline
      // above is checked BEFORE each candidate, which is not the same thing as
      // bounding the attempt itself: a candidate started at 7.9s was allowed to
      // run its full upload and then answer, so the caller saw 9.5-12.7s for a
      // path documented as 8s (measured 2026-11-19, 21:40-21:41, on a 200 KB
      // body). The clock and the count were consistent; the un-bounded in-flight
      // attempt was the part that escaped both.
      const attemptInit = probe ? probeInit(init, spread) : init;
      // Disarmed on header arrival: the budget decides whether this candidate
      // ANSWERS, not how long its body may stream. See fetchWithWalkDeadline.
      //
      // Assigned to the HOISTED variable so the catch can tell "our clock expired"
      // from "the network failed" - that difference decides whether the address is
      // penalised for being slow (transient) or for being broken (full penalty).
      budgetCtl = new AbortController();
      const budgetTimer = setTimeout(() => budgetCtl!.abort(), remainingWalkBudget());
      const attemptSignal = attemptInit.signal
        ? AbortSignal.any([attemptInit.signal, budgetCtl!.signal])
        : budgetCtl!.signal;
      try {
        res = await relayOnce(url, u, { ...attemptInit, signal: attemptSignal }, probe ? null : packed);
      } finally {
        clearTimeout(budgetTimer);
      }
    } catch {
      // Transport failure (dead deployment, DNS, reset). A deadline that fired is
      // reported as `transport`, which is the honest shape: no Response exists, so
      // there is nothing to hand back and the walk continues.
      _inflight.set(url, Math.max(0, (_inflight.get(url) ?? 1) - 1));
      // `budgetCtl` firing is OUR clock expiring, not the relay refusing to route.
      return { kind: "transport", url, timedOut: budgetCtl?.signal.aborted ?? false };
    }
    _inflight.set(url, Math.max(0, (_inflight.get(url) ?? 1) - 1));
    if (!RETRY_STATUS.has(res.status) && !isRelayRefusal(res.status)) {
      return { kind: "ok", url, res, ms: Date.now() - attemptStartedAt };
    }
    if (isRelayRefusal(res.status)) {
      // A 403 has TWO owners and they must not be confused.
      //
      //   * The RELAY refusing a target it was never taught: its own allowlist answers
      //     403 with a short JSON body, and the right move is the next relay.
      //   * The UPSTREAM refusing the request: zen answers `403 FreeTierError` for five
      //     different reasons (region block, a broken request-shape gate, auth, a stale
      //     client). Those bodies carry the diagnosis, and the daemon classifies them.
      //
      // Discard only the RELAY's own refusal ("forbidden target"), which is a short
      // plain-text body the relay writes itself. ANY other 403 body came from the
      // upstream and carries a diagnosis the daemon must classify.
      //
      // Measured 2026-11-20 against our own fleet: a relay refusing an unknown target
      // answers 403 with the literal body `forbidden target` and no marker header, so
      // the body is the only discriminator available.
      const text = await res.text().catch(() => "");
      if (/^forbidden( target)?$|target not allowlisted/i.test(text.trim())) {
        return { kind: "refusal", url };
      }
      return { kind: "refusal", url, res, text };
    }
    let text = "";
    try {
      text = await res.text();
    } catch {
      /* body already gone */
    }
    return res.status === 429
      ? { kind: "quota", url, res, text }
      : { kind: "retry", url, res, text };
  };

  // Ask a relay whether it has room, cheaply, without committing the real turn.
  //
  // A probe that ANSWERS is only evidence, never the answer itself: its response
  // is discarded and the real body is then sent to the same address. Returning a
  // probe response to the caller would hand back a 4-token completion as if it
  // were the model's reply.
  const probeFor = async (url: string): Promise<Attempt> => {
    const a = await attempt(url, true);
    if (a.kind === "ok") {
      try {
        await a.res.body?.cancel();
      } catch {
        /* already consumed */
      }
    }
    return a;
  };

  let last: Response | null = null;
  let quotaHit = false;
  // Did the ACTIVE relay (state.url) actually refuse during THIS request?
  //
  // `_preferred` means "the active relay was tried and another one served", which
  // is the only thing the heal tooling may read it as. It must NOT be stamped
  // merely because the winner differs from state.url: a spread target (both
  // opencode deployments) rotates its candidate list, so the winner is USUALLY
  // not the active relay even when the active relay is perfectly healthy and was
  // never contacted. Stamping it there made `/bansos/relay` claim "the active
  // relay refused real traffic" on every stage request — measured 2026-11-16,
  // 285 false alarms in the heal log and a healthy pinned relay marked bad for an
  // hour at a time, which then excluded it from rotation.
  let activeFailed = false;

  // Record one attempt's consequence: the penalty, the spent evidence, and the
  // preferred relay. Kept in one place so the sequential attempt and the raced
  // attempts cannot drift apart.
  const record = (a: Attempt): void => {
    if (process.env.BANSOS_WALK_TRACE) {
      // Off unless asked: the walk is on the hot path, and this is a diagnostic for
      // "the request took 9s and nobody knows why", not a log line for production.
      // eslint-disable-next-line no-console
      console.error(`[walk] ${a.kind} ${a.url}${"ms" in a ? ` ${a.ms}ms` : ""}`);
    }
    if (a.url === state.url && a.kind !== "ok") activeFailed = true;
    if (a.kind === "ok") {
      if (a.url !== state.url) {
        if (activeFailed) {
          _preferred = { url: a.url, until: Date.now() + PREFER_MS, origin: u.origin };
        }
      } else {
        _preferred = null;
      }
      // This address answered: its bucket still has room, so it is not part of
      // the spent evidence for this (deployment, model).
      noteQuotaServed(u, model, a.url);
      // ...and it PROVED it can serve this origin, so later requests may start here
      // instead of walking into a relay with no zen history at all.
      noteProvenServed(u.origin, a.url);
      // ...and remember it, so the next request starts where the last one
      // succeeded instead of re-probing a spent address.
      {
        const prev = _lastGood.get(u.origin);
        const same = prev && prev.url === a.url && prev.until > Date.now();
        // A SLOW success is not a good relay to stay on.
        //
        // Measured 2026-11-19: one relay answered in 1.5s and another in 30.8s within
        // the same minute, and a sticky head that kept the slow one turned 13
        // consecutive requests into 11.5s each while a fast address was available. The
        // stickiness exists to avoid a cold start, which is worth ~1s - not worth
        // repeating a 10s answer five times.
        //
        // So a slow success resets the counter: the next request may still start here
        // (it is the freshest known-good address), but it will not STAY after a second
        // slow answer.
        const slow = a.ms > SLOW_RELAY_MS;
        _lastGood.set(u.origin, {
          url: a.url,
          until: Date.now() + LAST_GOOD_MS,
          count: slow ? IP_BUCKET_STICKY_USES : same ? prev!.count + 1 : 1,
        });
        // Persist when the address changed, or once a minute to keep `until`
        // fresh across a restart. Not on every request: the file is tiny but the
        // write is still disk I/O on the request path.
        if (!prev || prev.url !== a.url || Date.now() - _lastGoodSavedAt > 60_000) {
          saveLastGood();
        }
      }
      return;
    }
    if (a.kind === "transport" || a.kind === "refusal") {
      // A caller-side abort is not the relay's fault: penalising the address
      // would throw away a healthy relay because the client hung up.
      if (a.kind === "transport" && init.signal?.aborted) return;
      // An UPSTREAM 403 is not the relay's fault either. It arrived THROUGH a working
      // relay and says something about our request (or our region), so benching that
      // address throws away healthy capacity - and on a fleet where every relay is
      // equally able to deliver it, the walk would simply do the same thing 13 times.
      if (a.kind === "refusal" && a.res && a.text !== undefined) {
        last = new Response(a.text, { status: a.res.status, headers: a.res.headers });
        return;
      }
      // A TIMEOUT is not evidence that the address is spent.
      //
      // Measured 2026-11-19: the same relay answered in 1.5s and 30.8s within one
      // minute - the spread is per-REQUEST, so one slow answer says almost nothing about
      // the address. Benching it for the full 5 minutes removed healthy capacity from
      // the fleet, so a timeout earns the transient penalty instead.
      const slowOnly = a.kind === "transport" && a.timedOut;
      _penalty.set(penaltyKey(a.url, u), Date.now() + (slowOnly ? TRANSIENT_PENALTY_MS : PENALTY_MS));
      return;
    }
    // A quota 429 (free allowance spent on that egress IP) is not a relay
    // failure: park the relay until the upstream Retry-After instead of the flat
    // 5 minutes, so the next call does not pay the same dead round-trip again.
    //
    // The park is scoped to (address, model): the upstream counts each request
    // against a bucket keyed by the egress address AND the model id, so an
    // address that is spent for one id still has room for the others. Measured
    // 2026-10-29: deepseek-v4.1-flash-free answered 200 on 10/160 addresses
    // in the same minute that four other ids answered 429 on 160/160.
    //
    // A NON-quota 429 (a burst limit) stays deployment-scoped: it is not
    // evidence about the model's bucket, and hiding the address for every
    // model would throw away the fleet.
    const penalty = quotaPenaltyMs(a.res, a.text);
    if (a.kind === "quota" && penalty > PENALTY_MS) quotaHit = true;
    const quotaScoped = a.kind === "quota" && penalty > PENALTY_MS && model;
    if (quotaScoped) noteQuotaRejected(u, model, a.url);
    _penalty.set(
      quotaScoped ? penaltyKey(a.url, u, model) : penaltyKey(a.url, u),
      Date.now() + penalty,
    );
    // `a.text` is the DECODED body, so the original headers are no longer true of it:
    // `content-encoding: gzip` and the old `content-length` describe bytes that were
    // consumed and thrown away. Copying them made every quota 429 unreadable to any
    // caller that trusts the header - verified: 83 plaintext bytes declared as 55 gzip
    // bytes, so the client's decode fails with Z_DATA_ERROR. The caller then cannot read
    // the retry-after reason it is being parked on.
    //
    // Drop the two headers that lie and let the runtime recompute the length.
    const lastHeaders = new Headers(a.res.headers);
    lastHeaders.delete("content-encoding");
    lastHeaders.delete("content-length");
    last = new Response(a.text, { status: a.res.status, headers: lastHeaders });
  };

  // WARP FIRST (default): it is the cheapest identity for this gateway and the only
  // one that spends no Vercel FOT.
  //
  // Measured 2026-11-19, kilo with the Vercel bucket spent - probe / real 227k turn:
  //   WARP 1.72s / 7.20s | worker 2.79s / 9.49s | abasthan 3.88s / 7.64s
  //   netlify 2.90s / 16.43s | clody 3.63s / 20.77s
  // WARP wins on both axes, so paying a relay walk first buys nothing but latency.
  //
  // Safe to put first because it is still only ONE request: if WARP has no room it
  // answers 429 immediately and the fleet walk proceeds exactly as before. Set
  // BANSOS_EGRESS_ORDER=relay-first to restore the fleet-first order.
  // ONE clock for the pre-walk identities - and it is the WALK's clock, not a
  // second one that starts later.
  //
  // WARP and the proxy pool each carried their own FAILED_WALK_DEADLINE_MS and run
  // back to back, so a doomed request paid 8s + 8s BEFORE the walk even started.
  // Measured 2026-11-20, right after the pool went in: kilo failures of 14519,
  // 15000, 15119, 16906ms on a row that used to fail in ~0.4s once its bucket was
  // spent. Two budgets that run in sequence are one budget of their sum - the same
  // mistake the walk clock was introduced to fix (19247/21500/19806ms on 2026-11-19).
  //
  // `failDeadline` (not `now + FAILED_WALK_DEADLINE_MS`): the identity phase starts
  // AFTER that deadline was stamped, so a fresh stamp made the phase outlive the
  // walk's clock entirely and the walk then had zero time left - measured 2026-11-20
  // 18:30, an 8851ms failure where the pool ate the whole budget and the fleet was
  // never walked.
  //
  // WARP goes first: it is cheap (~2.4s when it answers) and spends no Vercel FOT.
  //
  // The PROXY POOL is deliberately NOT here. It was, and the measurement said no:
  // a residential exit answers a real kilo turn in p50 4.08s / p90 5.13s (14 successful
  // calls across all six exits, measured 2026-11-20), so funding it from the walk clock
  // stole two thirds of the budget from the fleet. Measured on the same 16-request
  // burst: pool pre-walk 13/16 (81%) with a 9.06s tail, pool off 16/16 (100%) at p50
  // 1.94s. A slow identity in front of a fast walk is a regression, not capacity.
  //
  // So the pool moved to the TAIL (after the fleet and the house IP), where it has its
  // own FALLBACK_BUDGET_MS and cannot starve anything.
  const identityDeadline = Math.min(failDeadline, Date.now() + IDENTITY_PHASE_MS);
  const identityBudget = (): number => Math.max(0, identityDeadline - Date.now());

  // ── The ladder, identical for every provider ────────────────────────────────
  // WARP -> free pool -> relay walk -> house IP -> paid pool.
  //
  // It used to fork on the target class: zen skipped WARP and the pool entirely, the
  // per-address gateways got everything. The asymmetry was justified per target but left
  // no single answer to "what is my identity order", and it made a rung that WAS usable
  // on the other class unreachable (WARP healthy while zen walked 160 relays). One ladder
  // now, with per-identity "spent" cooldowns so a rung that has nothing for today's row
  // costs one refusal per minute instead of one per request.
  let warpTried = false;
  if (egressOrder() === "warp-first" && !identitySpent("warp", u.origin, model)
      && await warpAvailable()) {
    warpTried = true;
    const viaWarp = await warpAttempt(targetUrl, init, u, model, identityBudget(),
      !SHARED_POOL_TARGETS.has(u.origin));
    if (viaWarp) return viaWarp;
    // Refused: remember it for this row so the next requests walk straight to the free
    // pool. Only a refusal reaches here - `warpAvailable()` above already separated "our
    // tunnel is down" from "the upstream said no", and the former must NOT bench the rung.
    markIdentitySpent("warp", u.origin, model);
  }

  // Free proxy tier, before the walk: it costs nothing and the list refreshes hourly.
  // A free exit that is spent carries its own 12s penalty inside the pool, so an
  // exhausted free tier returns in one cheap check rather than trying each exit again.
  // The free tier gets its OWN clock, not the walk's: a harvested exit answers in
  // p50 5.6s / p90 ~11s, while the identity phase is only half the walk budget (4s). Gating
  // it on `identityBudget()` therefore skipped the rung on every request - measured
  // 2026-11-21 23:57, three zen turns at 1.1-1.9s, all served by relays, free pool never
  // asked. Two clocks in sequence is a real cost, so the rung is bounded AND remembered:
  // one failed attempt marks it spent for a minute, instead of 10s on every request.
  if (freeProxyCount() > 0 && !pastCeiling() && !identitySpent("free", u.origin, model)) {
    const freeBudget = Math.min(FREE_PREWALK_BUDGET_MS,
      Math.max(0, REQUEST_CEILING_MS - (Date.now() - requestStartedAt)));
    if (freeBudget >= FREE_PROXY_MIN_EXIT_MS) {
      // No spent-marker here: the pool has ~47 harvested exits, each with its own 12s
      // penalty, so an exhausted tier already answers this call in one cheap pass. Marking
      // the whole tier on the way out is what turned ONE dead exit into "the free pool is
      // unusable" for a minute.
      const viaFree = await proxyAttempt(targetUrl, init, u, model, freeBudget, "free");
      if (viaFree) return viaFree;
      // A free exit answers in p50 5.6s / p90 ~11s, so THIS rung is the most expensive
      // thing the ladder owns before the walk. Bench it for a minute once it has had a
      // real turn - otherwise every request pays its budget again to be told the same
      // thing, which is what put the p95 at 25.4s (measured 2026-11-22 00:19 over 30
      // minutes). The marker is per row, and it is set AFTER the attempt, not instead of
      // it: a probe failure must never bench the tier (that bug cost 13s vs 2.7s).
      markIdentitySpent("free", u.origin, model);
    }
  }

  // URnetwork rung: after the harvested list, before the walk - but ONLY on targets that
  // meter per egress address (kilo and friends). Measured 2026-11-22 on zen production:
  // four distinct URnetwork residential exits each answered 429 FreeUsageLimitError in
  // the same minutes our relays answered 200, so on zen this rung buys latency and
  // nothing else. On kilo the same exits answered 200 in 3.7-4.1s. It keeps the free
  // tier's discipline: its own clock, and benched for a minute after a real attempt.
  if (IP_BUCKET_TARGETS.has(u.origin) && urProxyCount() > 0 && !pastCeiling()
      && !identitySpent("ur", u.origin, model)) {
    const urBudget = Math.min(FREE_PREWALK_BUDGET_MS,
      Math.max(0, REQUEST_CEILING_MS - (Date.now() - requestStartedAt)));
    if (urBudget >= PROXY_MIN_EXIT_MS) {
      const viaUr = await proxyAttempt(targetUrl, init, u, model, urBudget, "ur");
      if (viaUr) return viaUr;
      markIdentitySpent("ur", u.origin, model);
    }
  }

  // The FIRST candidate goes alone: on a healthy fleet it is the one that
  // answers, and racing would spend a request from every other address's
  // budget for nothing.
  // The first attempt is bounded too. Without it a single slow or hung relay could
  // consume the whole FAILED_WALK_DEADLINE_MS before the walk even started - the
  // deadline would guard nothing on the request that needs it most.
  //
    // It reports `transport`, which is the honest shape: the relay did not answer in
    // time, so it carries no Response and the walk continues to the next candidate.
  // Is a cheap room-check worth paying before the real body?
  //
  // A REFUSED attempt costs its whole upload - measured 2026-11-20 on this host with a
  // 200 KB body: 2.50s full body vs 0.47s probe against the same spent relay, a 5x
  // difference. A probe that SUCCEEDS costs an extra round trip (probe + real = 5.58s
  // vs 2.46s real-only, measured 2026-11-19), so it is only worth paying once refusals
  // have actually been observed for this row.
  //
  // The UPLOAD SIZE decides too, and that half was missing: the probe only saves the
  // cost of uploading the body, so on a small body it is pure loss. Measured 2026-11-21
  // on 8-token requests (~2 KB): the walk paid probe + real on every call and answered
  // in 9.1-11.0s, while the same upstream answered a 2 KB body in 0.6-1.2s directly.
  // A 2 KB refusal costs ~0.05s, and the probe round trip costs 1.5-3.5s.
  //
  // Computed HERE, before the first candidate, because the first candidate used to
  // send the full body unconditionally - on a spent row that is the single most
  // expensive step of the whole request.
  const uploadBytes =
    typeof init.body === "string"
      ? init.body.length
      : init.body instanceof Uint8Array
        ? init.body.byteLength
        : 0;
  const probeLabelled = probeIsWorthIt(
    uploadBytes,
    quotaRejectedCount(u, model),
    IP_BUCKET_TARGETS.has(u.origin) || spread,
  );

  let firstTimer: ReturnType<typeof setTimeout> | undefined;
  // The race cannot cancel its loser, so the loser's work has to be adopted.
  //
  // `Promise.race` leaves the slow attempt running. If the timer wins and that attempt
  // then lands a 200, nobody holds the Response: an upstream generation is billed and
  // its socket stays open until GC. So keep a handle on the attempt and, when the race
  // resolves without it, cancel whatever it eventually returns.
  //
  // A late attempt is not wasted silently: its verdict is still evidence, so a quota
  // refusal is recorded (it tells us the address is spent), while a late SUCCESS is
  // simply cancelled - we cannot serve it to the caller any more.
  let lateAttempt: Promise<Attempt> | null = probeLabelled ? probeFor(candidates[0]!) : attempt(candidates[0]!);
  let first: Attempt;
  try {
    first = await Promise.race<Attempt>([
      lateAttempt.finally(() => {
        if (firstTimer) clearTimeout(firstTimer);
      }),
      new Promise<Attempt>((resolve) => {
        // The first candidate belongs to the WALK, so it runs on the WALK's clock.
        // A fresh FAILED_WALK_DEADLINE_MS here re-opened the budget the identity
        // phase had already spent, which is the same "two budgets in sequence are
        // one budget of their sum" mistake fixed twice already in this file.
        // Measured 2026-11-20 17:47 on kilo: 19318ms = 8s identity phase + 8s first
        // candidate + 3.3s house fallback, on a row that is refused in ~0.4s.
        firstTimer = setTimeout(
          () => resolve({ kind: "transport", url: candidates[0]!, timedOut: true }),
          Math.max(1, Math.min(remainingWalkBudget(), PER_CANDIDATE_CEILING_MS)),
        );
      }),
    ]);
  } catch {
    first = { kind: "transport", url: candidates[0]!, timedOut: false };
  }
  // Did the race resolve without the attempt? Then it is still in flight: adopt it.
  const attemptSettled = first.kind !== "transport" || !first.timedOut;
  if (!attemptSettled) {
    void lateAttempt
      .then(async (late) => {
        if (late.kind === "ok") {
          // Nobody can use this answer: release the body so the connection closes.
          await late.res.body?.cancel().catch(() => {});
        } else if (late.kind === "quota") {
          // The address is spent after all: record it so the walk skips its siblings.
          if (IP_BUCKET_TARGETS.has(u.origin)) spentFamilies.add(relayFamily(late.url));
        }
      })
      .catch(() => {
        /* a failed late attempt is just a slow relay: nothing to record */
      });
  }
  lateAttempt = null;
  record(first);
  // The first attempt's family counts too: it is the one that usually finds the
  // bucket spent, and the walk must not re-try its 160 siblings.
  if (first.kind === "quota" && IP_BUCKET_TARGETS.has(u.origin)) {
    spentFamilies.add(relayFamily(candidates[0]!));
  }
  // A PROBE that answered is only evidence, never the answer: its body is a 4-token
  // completion for a 1-token prompt. Sending the real body to that same address is
  // what turns "this relay has room" into an actual reply. Returning the probe
  // response here would hand the caller a truncated non-answer that LOOKS successful.
  if (first.kind === "ok") {
    if (!probeLabelled) return markRelayUsed(first.res, first.url);
    try {
      await first.res.body?.cancel();
    } catch {
      /* already consumed */
    }
    const real = await attempt(candidates[0]!);
    record(real);
    if (real.kind === "ok") return markRelayUsed(real.res, real.url);
    first = real;
  }

  // Does the refusal already prove the WHOLE pool is closed?
  //
  // Some upstreams meter a bucket no egress identity can escape, and zen production
  // behaves that way on the evidence below. (The MECHANISM is contested inside this
  // file - see the note on `zenPoolIsGlobal`; only the measured outcome is relied on.)
  //
  // Measured 2026-11-19 23:52 WITA, model deepseek-v4.1-flash-free:
  //   * all 223 relays answered 429 (222 quota bodies, 1 x 503) - ZERO 200s;
  //   * the house IP answered 429 in 0.43s, WARP in 0.63s, SAME Retry-After;
  //   * every Retry-After pointed at 2026-11-20 00:00:00 UTC (daily refill);
  //   * 56 relay x model combinations across three families: zero 200s.
  // So no egress identity can escape that bucket, and walking the other twelve
  // candidates re-learns the same fact. Measured cost of not knowing it: 55 of 70
  // requests paid a full 8.4s walk (473s of dead time) while one candidate had
  // already answered in ~0.5s.
  //
  // The guard stays narrow on purpose - a wrong "closed" hides real capacity, the
  // exact failure this lane was already fixed for once:
  //   * a QUOTA refusal only (a transient/burst 429 clears in seconds and those DO
  //     recover, so walking them is correct - see the NOTE below);
  //   * Retry-After must point at a DAILY refill (>= POOL_WIDE_MIN_WINDOW_MS);
  //   * at least POOL_WIDE_EVIDENCE_MIN distinct addresses refused for this row, so
  //     one unlucky candidate is never enough.
  // The walk is cut short on evidence, and the model is then parked - see the
  // `fleetExhausted` arm at the end of this function.
  const poolWide =
    first.kind === "quota" &&
    zenPoolIsGlobal(u) &&
    retryAfterLooksDaily(first.res.headers.get("retry-after")) &&
    quotaRejectedCount(u, model) + 1 >= POOL_WIDE_EVIDENCE_MIN;
  // Racing the rest is the right response, NOT skipping it.
  //
  // A refusal is free upstream (the limiter's check() throws before track(), so a
  // rejected request spends no budget), and on a GLOBAL bucket every candidate
  // shares the same row - so probing twelve of them costs exactly one row, the one
  // they all share. On a per-address gateway racing would spend twelve rows, which
  // is why the plain walk exists; on a global pool there is no such cost.
  //
  // Skipping outright was wrong and the suite caught it: a test where candidate 5
  // answers 200 turned into a 429 because the walk had been cut. Racing keeps that
  // 200 reachable while still bounding the wait to one round of RACE_WIDTH.
  const zenPoolWide = poolWide;
  if (zenPoolWide) notePoolWideRefusal(u.origin, model);
  // A transient pool 429 on the first candidate is a verdict about the POOL, not about
  // that address: measured 2026-11-19, when the first candidate answered
  // "temporarily rate-limited upstream", 4 of 4 other families answered 429 in the
  // same round (2/2 rounds where the first was 429). Probing the rest then buys
  // nothing and only spends the deadline - the 6-8s failures users saw.
  //
  // The direct fetch and the WARP attempt still run: they are a DIFFERENT identity,
    // and on kilo they are usually the ones that still have room.
  // NOTE: this used to short-circuit the walk whenever the first candidate answered
  // the pool-wide "temporarily rate-limited upstream" 429. Reverted on evidence:
  // over 3 rounds where the first candidate was 429, the other families answered 200
  // in 1 of them - the 429 is a hint about that address, not a verdict on the fleet.
  // Skipping the walk would have converted a 200 into a 429.

  // WARP already proved it can serve this row: go straight there instead of
  // paying a walk we can predict.
  //
  // The walk is bounded but not free - it probes candidate after candidate and the
  // caller waits. When a quota 429 on the FIRST candidate follows a recent WARP
  // serve for the same (origin, model), the freshest identity is known and the
  // fleet is known to be refusing, so retrying the fleet first only buys latency.
  if (
    first.kind === "quota" &&
    IP_BUCKET_TARGETS.has(u.origin) &&
    warpRecentlyServed(u.origin, model)
  ) {
    const viaWarp = await warpAttempt(targetUrl, init, u, model);
    if (viaWarp) return viaWarp;
  }

  // A QUOTA 429 means the fleet may be spent, so the REST of the candidates can
  // be raced instead of walked one by one.
  //
  // Racing is safe here and only here: a quota 429 is FREE upstream (the
  // limiter's check() throws before track(), so a rejected request consumes no
  // budget) and the next candidate is a DIFFERENT egress address with its own
  // row. A 5xx or a transport error is NOT free — a 200 from the raced
  // candidate would spend that address's budget on a request nobody asked for
  // — so those keep the sequential walk.
  //
  // Racing is also only worth it when the fleet is ALREADY known to be spent
  // for this model. Otherwise the sequential walk finds the next address with
  // room after one round-trip (~2.1s), while racing would spend one request
  // from up to RACE_WIDTH addresses that all had room. So the race is gated on
  // the spent-evidence counter, which is exactly the condition under which the
  // daemon is about to fall through to the stage anyway.
  //
  // The bar is the same majority-of-the-fleet rule the daemon's park uses, so
  // the two agree: the daemon parks the model (and the stage takes over) only
  // after a majority of the fleet has answered 429, and the race opens at the
  // same point. A fixed bar would desynchronise them - with 160 addresses, a
  // bar of 12 would race on the very first request, spending one request from
  // up to 6 healthy addresses on every call.
  const fleetKnownSpent =
    quotaRejectedCount(u, model) >= fleetSpentThreshold(state.relays.length);
  // A LOWER bar for deciding to probe.
  //
  // fleetKnownSpent answers "may the daemon park this model?", which needs a majority
  // of ~166 addresses - so on any ordinary session it is false, and gating the probe
  // on it meant the probe never ran (measured: 0 tiny bodies out of a full walk).
  //
  // The question the walk actually asks is narrower: "have the addresses I am about
  // to try already shown they refuse?" A handful of recent refusals is enough
  // evidence for that, and it is cheap to be wrong - a probe on a healthy family
  // costs one extra round trip, while no probe on a spent one costs a full 890 KB
  // upload per candidate.
  //
  // `probeWorthIt` is computed ABOVE (before the first candidate) so the same
  // decision covers the head of the walk and its tail; it is not recomputed here.
  // A pool-wide verdict needs only a CONFIRMATION, not a search.
  //
  // The guard already proved the whole pool is refusing (223/223 measured, plus house IP
  // and WARP). Six concurrent candidates would spend the full 8s budget to re-learn it,
  // which is what kept the first request at 8.4s even after the verdict fired. Two
  // candidates cross-check the head without paying for a fleet sweep.
  //
  // A normal race keeps the wide width: there the fleet may genuinely have room and the
  // width is what finds it.
  const raceWidth = zenPoolWide ? POOL_WIDE_CONFIRM_WIDTH : RACE_WIDTH;
  //
  // It looks free to race a per-address 429 - the refusal itself costs nothing -
  // but every candidate that ANSWERS spends one request of that address' row, and
  // a row is shallow: measured 2026-11-18, one Vercel address went 429 after 8
  // requests and recovered in 32s. Six workers would spend six rows to serve one
  // caller. Walking one at a time spends exactly the one that answers.
  const raceable = first.kind === "quota" && (fleetKnownSpent || zenPoolWide);
  // A raced candidate must PROBE when the row is known to be refusing, for the same
  // reason the sequential walk does: a refused candidate pays its whole upload
  // before it answers 429 (0.56s at 20 tokens vs 3.27s at 227k), and on a 338 KB zen
  // turn racing thirteen full bodies is the exact cost this gate exists to avoid.
  const raceProbes = probeLabelled;
  const rest = candidates.slice(1);
  if (rest.length > 0 && raceable) {
    const attempts: Attempt[] = [];
    let next = 0;
    let served = false;
    const worker = async (): Promise<void> => {
      while (!served) {
        const i = next++;
        if (i >= rest.length) return;
        // Probe first when the row is known to be refusing, then hand the real body
        // to an address that said yes - the same two-step the sequential walk uses.
        if (raceProbes) {
          const p = await probeFor(rest[i]!);
          record(p);
          if (p.kind === "ok") {
            const real = await attempt(rest[i]!);
            attempts.push(real);
            record(real);
            if (real.kind === "ok") served = true;
            continue;
          }
          attempts.push(p);
          continue;
        }
        const a = await attempt(rest[i]!);
        attempts.push(a);
        record(a);
        if (a.kind === "ok") served = true;
      }
    };
    const width = Math.min(raceWidth, rest.length);
    await Promise.all(Array.from({ length: width }, () => worker()));
    const winner = attempts.find((a) => a.kind === "ok");
    if (winner && winner.kind === "ok") return markRelayUsed(winner.res, winner.url);
  } else {
    // Not a quota rejection: walk the rest one by one. Each step keeps the
    // old semantics, including the direct fallback when the fleet is exhausted.
    //
    // Probing is only worth it when the fleet is KNOWN to be mostly spent.
    //
    // The rationale for a probe is that a REFUSED attempt costs its upload (0.56s at
    // 20 tokens vs 3.27s at 227k). True - but a probe that SUCCEEDS pays a full round
    // trip (relay cold start plus the upstream generating a token) and then the real
    // body goes to the same relay anyway. Measured 2026-11-19 over the 6 families:
    //
    //   probe + real : 5.58s average
    //   real only    : 2.46s average
    //
    // so on a healthy family the probe is a 3.12s LOSS, paid on every request. It
    // only wins where the family is genuinely spent, which is exactly what
    // fleetKnownSpent already tracks - so use the evidence we have instead of
    // probing unconditionally.
    //
    // The walk still runs under a hard deadline: a bounded candidate COUNT produced
    // 16-29s failures because each candidate cost seconds, and the caller
    // experiences a clock, not a count.
    //
    // A PROBE walk is not only for the keyless per-address gateways. Both
    // opencode deployments meter per (egress address, model row) just the same,
    // and their bodies are the LARGEST this daemon ever sends (a zen turn carries
    // the whole agent prompt: measured p90 218k tokens on production). A refused
    // candidate there pays that upload before it answers 429 - measured on this
    // host at 3.27s for 227k tokens against 0.56s for 20 tokens.
    //
    // So the evidence gate below, not the target, decides: `probeWorthIt` needs
    // PROBE_EVIDENCE_BAR distinct addresses already refused for this row, which
    // keeps the 3.12s probe tax off a healthy family (probe+real 5.58s vs real
    // only 2.46s) and pays it only where refusals have already been observed.
    const probeWalk = probeLabelled;
    // The FAMILY skip is a different claim from probing, and for the opencode
    // deployments it is not supported by measurement.
    //
    // On the keyless gateways one egress address holds 6-8 requests, so a whole
    // Vercel family sharing a bucket is plausible and was measured. On zen
    // production it was NOT: measured 2026-11-19, the SAME ten relays yielded
    // egress addresses answering 200 for the same model in one minute while their
    // siblings refused. A shared family bucket there is a THROTTLE WINDOW, not a
    // bucket, so skipping the remaining 200-odd relays of that family trades a real
    // answer for a guess.
    //
    // Probing stays everywhere (it is evidence-gated and pays for itself on a large
    // upload); family skipping stays on the shallow-row gateways only.
    const skipSpentFamilies = IP_BUCKET_TARGETS.has(u.origin);
    for (let i = 0; i < rest.length; i++) {
      if (outOfTime()) break;
      const url = rest[i]!;
      // Skip a spent family, but keep the LAST candidate: it is the one that
      // decides whether the caller gets an upstream answer or a fabricated one.
      if (probeWalk && skipSpentFamilies && spentFamilies.has(relayFamily(url)) && i < rest.length - 1) continue;
      if (probeWalk) {
        // Cheap room check, then hand the real body to an address that said yes.
        const p = await probeFor(url);
        if (p.kind === "ok") {
          const real = await attempt(url);
          record(real);
          if (real.kind === "ok") return markRelayUsed(real.res, real.url);
          if (real.kind === "quota") spentFamilies.add(relayFamily(url));
          continue;
        }
        if (p.kind === "quota") spentFamilies.add(relayFamily(url));
        record(p);
        continue;
      }
      const a = await attempt(url);
      record(a);
      if (a.kind === "ok") return markRelayUsed(a.res, a.url);
      if (a.kind === "transport" || a.kind === "refusal") {
        // An UPSTREAM 403 travels through every relay identically: it is a verdict on
        // our request shape or our region, not on the address. Walking the rest would
        // ask 12 more relays the same question and get the same 403 - so stop here and
        // let the daemon classify the body it carries.
        if (a.kind === "refusal" && a.res && a.text !== undefined) {
          return markFleetExhausted(last ?? a.res, false);
        }
        if (i === rest.length - 1) {
          // No relay in the fleet forwards this target. Fall back to direct.
          return fetch(targetUrl, init);
        }
      }
    }
  }
  // One more window, but only on a per-address gateway.
  //
  // The first window is deliberately short so a dry fleet fails fast instead of
  // hanging 50s (measured max). That makes the walk give up while perfectly good
  // addresses are still untried, so a single extra window buys most of the
  // success rate back at a bounded cost: two windows, never the whole fleet.
  //
  // Only a quota answer earns the extra pass. A transport error or a refusal says
  // something about the route, not about a row, and repeating it would just pay
  // the same timeout twice.
  if (IP_BUCKET_TARGETS.has(u.origin) && first.kind === "quota") {
    const lastTried = candidates[candidates.length - 1];
    const from = lastTried ? allCandidates.indexOf(lastTried) + 1 : walkBudget;
    const extra = allCandidates
      .slice(from, from + walkBudget)
      .filter((c) => !penalized(c, Date.now(), u, model));
    // The extra window shares the SAME clock. It exists to rescue a request, not
    // to extend a doomed one - a second budget of its own made the failure
    // 19-21s, which is the number this whole change is trying to remove.
    for (const c of extra) {
      if (outOfTime()) break;
      // This whole window is already per-address-gateway only, so the family skip
      // always applies here (see skipSpentFamilies in the walk above).
      if (spentFamilies.has(relayFamily(c)) && c !== extra[extra.length - 1]) continue;
      const p = await probeFor(c);
      if (p.kind === "ok") {
        const real = await attempt(c);
        record(real);
        if (real.kind === "ok") return markRelayUsed(real.res, real.url);
        if (real.kind === "quota") spentFamilies.add(relayFamily(c));
        continue;
      }
      if (p.kind === "quota") spentFamilies.add(relayFamily(c));
      record(p);
    }
  }
  // Every relay failed. Two ways out remain before the caller sees the error, and
  // both are a DIFFERENT client identity:
  //
  //   1. this machine's own address (its own bucket), and
  //   2. the WARP egress (a third IP, and a fresh registration is a fourth).
  //
  // kilo meters per egress IP (measured 2026-11-19: the house IP answered 429 while
  // a WARP IP answered 200 in the same second), so both are real capacity.
  //
  // The direct fetch is gated on `quotaHit` - a relay that answered `transport` or
  // `refusal` says nothing about a quota, so paying a direct round-trip would be
  // guesswork. The WARP fallback is reached on ANY failure on a per-IP gateway,
  // because the walk can also die from transport errors while every quota is fine.
  //
  // That last sentence was the DOCUMENTED intent and not what the code did: the whole
  // block below used to sit inside `if (quotaHit)`, and `quotaHit` requires a penalty
  // longer than PENALTY_MS (5 min). A per-IP gateway parks its row for ~5 SECONDS
  // (IP_BUCKET_TARGETS), so quotaHit stayed false and neither the house IP nor the pool
  // was EVER asked on kilo. Measured 2026-11-20 19:2x: 56 requests, zero proxy log
  // lines, while the pool sat configured and healthy. The tail is now reached on any
  // failure for a per-IP gateway, which is what the comment always promised.
  const tailWorthAsking = quotaHit || IP_BUCKET_TARGETS.has(u.origin);
  if (tailWorthAsking) {
    // ONE clock for the whole tail.
    //
    // The house-IP direct fetch and the pool are two budgets in SEQUENCE, and two
    // budgets in sequence are one budget of their sum - the lesson this file has now
    // learned four times (walk clock, identity phase, first candidate, and here). Left
    // separate they would let a doomed request pay 20s + 12s AFTER an 8s walk.
    //
    // So the tail gets TAIL_BUDGET_MS once, the direct fetch takes what a house IP
    // actually needs from it, and the pool gets the remainder. A request that fails
    // everywhere still costs one bounded tail, not two.
    const tailDeadline = Date.now() + TAIL_BUDGET_MS;
    const tailLeft = (): number => Math.max(0, tailDeadline - Date.now());
    // The ladder is free tier -> paid pool -> house IP, so the pool is asked FIRST and
    // must not be allowed to spend the clock the house needs.
    //
    // This used to reserve for the pool and ask the house first, which put the most
    // expensive-to-lose identity (the machine's own address, ~1.8s, no Vercel FOT) ahead
    // of identities that are rented or borrowed. Ordering the pool last meant a spent
    // pool could not be reached until the house had already failed, and on a per-IP
    // gateway the house is usually the one that answers - so the pool sat configured and
    // idle. Reserved the other way round, the pool draws on (tail - HOUSE_RESERVE_MS)
    // and the house is guaranteed its budget no matter how long the pool takes.
    // The HOUSE IP comes before the paid pool now: the ladder is
    // WARP -> free pool -> relay walk -> house -> paid pool, so the machine's own
    // address (free, ~1.8s, no meter, no FOT) is asked before an exit that costs money.
    // The budget reserve survives the flip, pointing the other way: the house draws
    // first and the paid rung only receives what is genuinely left, so a slow exit can
    // never starve the cheapest identity in the tail.

    try {
      // The fallback gets its OWN budget, not what is left of the walk.
      //
      // Spending the remainder was wrong in a way that produced fake 429s: after a walk
      // that used its whole 8s, the remainder is 0, and `fetchBounded` answered with a
      // synthetic 429 ("egress budget exhausted") WITHOUT ASKING THE HOUSE IP AT ALL.
      // Measured 2026-11-19: 22 of 98 429s were fabricated that way - a real capacity
      // source reported as a rate limit, which is exactly the failure this work exists
      // to remove. The house IP answers in ~1.8s, so a bounded attempt is affordable and
      // infinitely more honest than refusing to ask.
      // Never start a fallback once the whole-request ceiling has passed: at that point
      // the honest thing is to answer with what we already have, not to add another stage.
      if (pastCeiling()) return last ?? new Response(
        JSON.stringify({ error: { message: "request ceiling reached", type: "timeout_error" } }),
        { status: 504, headers: { "content-type": "application/json" } },
      );
      const direct = await fetchBounded(targetUrl, init,
        Math.min(FALLBACK_BUDGET_MS, Math.max(HOUSE_RESERVE_MS, tailLeft())));
      if (direct.status !== 429) {
        // The house IP served while the fleet refused: the strongest possible
        // per-IP evidence, and the WARP rotator needs it. Without this stamp the
        // rotator only saw RELAY successes, so on a session where the house IP was
        // the one serving (measured 89% WARP, then relays, house rarely) it could
        // refuse to rotate for lack of a signal it never looked at.
        noteNonWarpServed();
        return direct;
      }
      await direct.body?.cancel();
    } catch {
      /* transport failure on the direct path: keep the relay's answer */
    }

    // Paid pool, the LAST rung: reached only when the walk, the free tier and the house
    // IP all refused. Skipped on shared-counter targets (zen), where an exit would spend
    // bandwidth to receive the same 429 the house IP just got.
    try {
      if (!SHARED_POOL_TARGETS.has(u.origin) && !pastCeiling() && tailLeft() > 0) {
        const viaPaid = await proxyAttempt(targetUrl, init, u, model, tailLeft(), "paid");
        if (viaPaid) return viaPaid;
      }
    } catch {
      /* the paid pool threw: hand back the upstream's own refusal below */
    }
  }
  // The post-walk fallback only when the order is relay-first. With warp-first the
  // identity was already tried above, and repeating it would pay the same 429 twice.
  if (!warpTried && IP_BUCKET_TARGETS.has(u.origin)) {
    const viaWarp = await warpAttempt(targetUrl, init, u, model);
    if (viaWarp) return viaWarp;
  }
  // `last` is the upstream's own refusal, which is the honest answer to hand back.
  // Only when NO attempt produced a response (all transport errors) is a direct fetch
  // needed - and it gets the same own budget as the fallback above, for the same reason:
  // a zero budget here fabricated a 429 instead of asking.
  const final = last ?? (pastCeiling()
    ? new Response(
        JSON.stringify({ error: { message: "request ceiling reached", type: "timeout_error" } }),
        { status: 504, headers: { "content-type": "application/json" } },
      )
    : await fetchBounded(targetUrl, init, FALLBACK_BUDGET_MS));
  // Did the WHOLE fleet run out, or only the addresses this request happened
  // to try? The caller parks the model fleet-wide on a quota 429, so it must
  // know the difference: a 429 on 13 of 160 addresses is not exhaustion.
  //
  // Two pieces of evidence, and the stronger one wins:
  //   * every relay carries a live penalty for this deployment and model;
  //   * every address a single request can WALK has answered a quota 429.
  //
  // The second is the one that works in practice: the walk is bounded, so
  // the penalty map only covers the addresses that request touched. The
  // counter accumulates across requests, so a genuinely closed deployment is
  // recognised after a handful of requests instead of never.
  //
  // Until then the model stays alive and the NEXT request lands on another
  // address.
  // A pool-wide verdict IS fleet exhaustion, and must be reported as such.
  //
  // The daemon parks a model only when this header says the whole fleet is spent,
  // and the park is what stops the next request from paying the walk again. Without
  // this arm the walk shortcut below was cosmetic: it cut each request from 8s to
  // ~7s but every request still paid a round-trip, because the model was never
  // parked. Measured 2026-11-20 00:40: six consecutive requests averaged 7.37s for
  // a condition that lasts until 08:00 WITA.
  //
  // Measured evidence that the fleet verdict is the right answer here (see the
  // measurement block at the top of this function): 223/223 relays refused, house
  // IP and WARP refused with the same Retry-After, all pointing at 00:00 UTC.
  const fleetExhausted =
    zenPoolWide ||
    (quotaHit && (fleetIsSpent(state, u, model) || fleetIsEssentiallySpent(state, u, model)));
  return markFleetExhausted(final, fleetExhausted);
}

// Is EVERY relay in the fleet spent for this deployment and model?
//
// This is the question the daemon needs answered before it parks a model
// for the whole upstream refill window: the upstream counts each request
// against a daily bucket keyed by (egress address, model), and the fleet
// has ~160 addresses with their own rows. A 429 on the addresses one
// request happened to try says nothing about the rest, so the model must
// stay alive and the NEXT request must land on another address.
//
// An address counts as spent when it carries a live penalty for this
// deployment and this model.
function fleetIsSpent(state: RelayState, target: URL, model?: string): boolean {
  if (!state.relays.length) return false;
  const now = Date.now();
  return state.relays.every((r) => penalized(r.url, now, target, model));
}

// How many DISTINCT addresses have answered a quota 429 for this
// (deployment, model) since the last reset.
//
// This is the cross-request evidence that the penalty map alone cannot give:
// the penalty map is keyed by relay URL, and the fleet-exhaustion test asks
// whether EVERY relay carries a live penalty. But the penalty map is only
// populated for the addresses a request actually touched, and one request
// touches 13 of the ~160, so the fleet never looks exhausted on its own.
//
// Counting distinct quota-rejected addresses gives a real answer: production
// opencode.ai was measured at 429 on all 160 relays for all 8 anonymous-free
// ids, so the fleet IS exhausted there, and the daemon should park the model
// and fall through to the stage instead of paying the dead round-trips on
// every request.
//
// The counter is per (deployment, model ROW) and resets as soon as an address
// answers with anything else, so a deployment that recovers is noticed.
const _quotaRejected = new Map<string, Set<string>>();

// How many (deployment, model row) pairs are tracked at once. The catalog is
// small, but relayFetch takes the model id from the request body, so an
// unbounded key space is reachable from outside. The cap keeps a flood of
// one-off ids from growing the map without limit; the oldest entries go
// first, and a real lane's entry is refreshed on every use.
const MAX_QUOTA_TRACK_KEYS = 256;

// The spent evidence is written to disk so a daemon restart does not have to
// relearn it.
//
// Measured 2026-10-29: the first request after a restart paid ~26s of dead
// production round-trips before the stage answered, because the evidence was
// in memory only. The upstream's daily row refills at 00:00 UTC, so the
// evidence is valid for the rest of the UTC day - exactly as long as the
// upstream's own penalty.
const QUOTA_EVIDENCE_FILE = path.join(BANSOS_DIR, "quota-evidence.json");

// How long one address's "spent" mark stays trusted.
//
// The mark is keyed by RELAY URL, but the bucket it stands for is keyed by the
// relay's EGRESS ADDRESS - and that address does not belong to the relay: it
// rotates per request behind the deployment's edge. So a URL-level mark is only
// an observation about a moment, not a property of the relay.
//
// Holding it for the whole UTC day was measured to be actively wrong on
// 2026-11-01: 90 of 164 relays carried a same-day "spent" mark for
// dev.opencode.ai|mu - above the 82-address threshold - so
// deploymentEssentiallySpent() short-circuited BOTH deployments and every
// request answered 429 in 7ms. Probing those exact 90 relays with the canonical
// contract answered 200 on all 90.
//
// A short window keeps the shortcut useful (a genuinely spent moment is not
// re-paid on the very next request) without turning a stale observation into a
// dead lane. It is overridable so an operator can widen it if their fleet ever
// gets stable egress.
const SPENT_EVIDENCE_TTL_MS = Math.max(
  60_000,
  Number.parseInt(process.env.BANSOS_SPENT_TTL_MS ?? "", 10) || 15 * 60_000,
);

interface QuotaEvidenceFile {
  // "<origin>|<prefix>" -> { spent: string[]; until: epochMs }
  rows: Record<string, { spent: string[]; until: number; spentAt?: Record<string, number> }>;
}

function quotaEvidenceUntil(now = Date.now()): number {
  // The upstream's row refills at 00:00 UTC, so the evidence cannot outlive
  // the UTC day it was collected in.
  const nextMidnight = Date.UTC(
    new Date(now).getUTCFullYear(),
    new Date(now).getUTCMonth(),
    new Date(now).getUTCDate() + 1,
  );
  return nextMidnight;
}

// Seconds until the upstream's daily row refills (00:00 UTC). The daemon uses
// it to answer a closed deployment with a 429 that carries the deadline,
// instead of letting an older 400 ("Model is unavailable") reach the client:
// a 400 tells the caller nothing about when to come back, so it retries a
// request that can never be served.
export function quotaRefillInSeconds(now = Date.now()): number {
  return Math.max(0, Math.ceil((quotaEvidenceUntil(now) - now) / 1000));
}

// The spent evidence is collected PER UTC DAY: the upstream's daily row
// refills at 00:00 UTC, so an address that answered 429 yesterday may have
// room again today.
//
// The on-disk copy carries that deadline ("until"), but the IN-MEMORY map
// carried none: a daemon that ran across midnight kept yesterday's spent
// addresses forever. The consequence was a lane that could not recover on
// its own - the majority verdict stayed true, the daemon kept the model
// parked, and the stage kept being skipped as "known spent", while the
// upstream's rows were actually fresh again.
//
// So the deadline is kept IN MEMORY too, and every read prunes what has
// expired. Pruning on read (not on a timer) means there is no background
// work to keep alive and no window in which a stale verdict is served.
const _quotaUntil = new Map<string, number>();

// When each marked address was LAST observed spent (`relayUrl` -> epochMs).
//
// The row's deadline above is the upstream's refill moment, which is the right
// lifetime for "this row is closed". It is the WRONG lifetime for "this relay is
// spent": the relay's egress address rotates, so the mark goes stale long before
// the row refills. This map carries the observation time so a mark can expire on
// its own TTL while the row's deadline stays intact.
const _spentAt = new Map<string, number>();

// Drop the rows whose UTC day has passed. A row that expires must be
// forgotten, not carried into the next day: the upstream's allowance is
// back, so the addresses are candidates again.
function pruneQuotaEvidence(now = Date.now()): void {
  let changed = false;
  for (const [key, until] of _quotaUntil) {
    if (until > now) continue;
    _quotaUntil.delete(key);
    _quotaRejected.delete(key);
    changed = true;
  }
  // A per-address mark older than the TTL is dropped even while its row is
  // still inside the UTC day: the egress identity behind a relay URL rotates,
  // so yesterday's (or this morning's) observation says nothing about now.
  for (const [url, at] of _spentAt) {
    if (now - at <= SPENT_EVIDENCE_TTL_MS) continue;
    _spentAt.delete(url);
    for (const set of _quotaRejected.values()) set.delete(url);
    changed = true;
  }
  if (changed) persistQuotaEvidence(now);
}

// Test seam: expire the in-memory evidence as if the UTC day had passed,
// without waiting for midnight. The on-disk copy keeps its own deadline, so
// this only moves the in-memory verdict.
export function expireQuotaEvidenceForTest(now = Date.now()): void {
  for (const key of [..._quotaUntil.keys()]) {
    _quotaUntil.set(key, now - 1);
  }
  pruneQuotaEvidence(now);
}

// Test seam: age the per-address marks without touching the ROW deadline.
//
// This is the state the over-sticky evidence produced: the row is still inside
// its UTC day, but the observations behind the marks are old enough that the
// egress identity has rotated away from them. Pruning must drop the marks and
// keep the row, so a request probes the fleet again instead of short-circuiting.
export function ageSpentEvidenceForTest(ageMs: number, now = Date.now()): void {
  for (const url of [..._spentAt.keys()]) _spentAt.set(url, now - ageMs);
  pruneQuotaEvidence(now);
}

// Test seam: the TTL the prune uses.
export function spentEvidenceTtlMs(): number {
  return SPENT_EVIDENCE_TTL_MS;
}

function collectQuotaRows(
  now: number,
): Record<string, { spent: string[]; until: number; spentAt?: Record<string, number> }> {
  const rows: Record<string, { spent: string[]; until: number; spentAt?: Record<string, number> }> = {};
  const until = quotaEvidenceUntil(now);
  for (const [key, set] of _quotaRejected) {
    if (set.size === 0) continue;
    // Carry the observation time per address, so a restart honours the TTL
    // instead of re-trusting a mark that was already stale in memory.
    const spentAt: Record<string, number> = {};
    for (const url of set) {
      const at = _spentAt.get(url);
      if (at !== undefined) spentAt[url] = at;
    }
    rows[key] = { spent: [...set], until, ...(Object.keys(spentAt).length ? { spentAt } : {}) };
  }
  return rows;
}

function persistQuotaEvidence(now = Date.now()): void {
  try {
    writeJsonAtomic(QUOTA_EVIDENCE_FILE, { rows: collectQuotaRows(now) }, 0);
  } catch {
    // A failed write only costs the next restart its shortcut.
  }
}

function restoreQuotaEvidence(): void {
  const file = readJson<QuotaEvidenceFile>(QUOTA_EVIDENCE_FILE);
  if (!file || typeof file.rows !== "object" || file.rows === null) return;
  const now = Date.now();
  for (const [key, entry] of Object.entries(file.rows)) {
    if (!entry || typeof entry.until !== "number" || entry.until <= now) continue;
    // An address whose observation is older than the TTL is not restored: the
    // egress identity behind a relay URL rotates, so the mark is about a past
    // moment, not about the relay.
    //
    // A legacy entry with NO timestamp is dropped too. It was written by a build
    // that trusted marks for the whole UTC day, so its age is unknown and it is
    // exactly the shape that closed the lane for a live fleet (2026-11-01).
    // Forgetting them costs a few relay probes once; trusting them costs a day.
    const at = entry.spentAt ?? {};
    const set = new Set<string>(
      (entry.spent ?? []).filter((u) => {
        if (typeof u !== "string") return false;
        const seen = at[u];
        return typeof seen === "number" && now - seen <= SPENT_EVIDENCE_TTL_MS;
      }),
    );
    if (set.size) {
      _quotaRejected.set(key, set);
      _quotaUntil.set(key, entry.until);
      for (const url of set) _spentAt.set(url, at[url]!);
    }
  }
}

function quotaTrackKey(target: URL, model?: string): string {
  // The upstream row is keyed by the FIRST TWO CHARACTERS of the id
  // (util_ipRateLimiter.ts:25), so two ids sharing a prefix are ONE budget.
  // The tracker uses the same key, otherwise "deepseek-v4.1-flash-free" and
  // "deepseek-v4-flash" would each look like their own row and the spent
  // evidence would be undercounted.
  const prefix = model ? model.slice(0, 2) : "";
  return prefix ? `${target.origin}|${prefix}` : target.origin;
}

function noteQuotaRejected(target: URL, model: string | undefined, url: string): void {
  const now = Date.now();
  pruneQuotaEvidence(now);
  const key = quotaTrackKey(target, model);
  let set = _quotaRejected.get(key);
  if (!set) {
    set = new Set<string>();
    _quotaRejected.set(key, set);
    // The row's deadline is the end of the UTC day the evidence was collected
    // in: that is when the upstream's own allowance comes back.
    _quotaUntil.set(key, quotaEvidenceUntil(now));
    // Bound the key space: the oldest key is dropped when the cap is hit.
    while (_quotaRejected.size > MAX_QUOTA_TRACK_KEYS) {
      const oldest = _quotaRejected.keys().next();
      if (oldest.done) break;
      _quotaRejected.delete(oldest.value);
      _quotaUntil.delete(oldest.value);
    }
  }
  set.add(url);
  _spentAt.set(url, now);
  persistQuotaEvidence(now);
}

function noteQuotaServed(target: URL, model: string | undefined, url: string): void {
  const now = Date.now();
  pruneQuotaEvidence(now);
  const key = quotaTrackKey(target, model);
  const set = _quotaRejected.get(key);
  if (!set) return;
  // This address just answered, so it is NOT spent for this row: forget both the
  // mark and its observation time, or the TTL would keep a live relay out of the
  // walk for nothing.
  _spentAt.delete(url);
  if (set.delete(url) && set.size === 0) {
    _quotaRejected.delete(key);
    _quotaUntil.delete(key);
  }
  persistQuotaEvidence(now);
}

// How many DISTINCT addresses are known to be spent for this
// (deployment, model)?
//
// The count drives the per-request probe budget: the more addresses are
// known to be spent, the fewer probes a request should pay for before it
// gives up and lets the daemon fall through to another deployment.
function quotaRejectedCount(target: URL, model?: string): number {
  pruneQuotaEvidence();
  return _quotaRejected.get(quotaTrackKey(target, model))?.size ?? 0;
}

// The addresses known to have answered a quota 429 for this (deployment, model
// row) - the ones whose upstream row is spent until the next UTC midnight.
//
// The caller must treat this as a SET, not a count: the count feeds the
// majority verdict, the set feeds the candidate choice.
function quotaSpentAddresses(target: URL, model?: string): ReadonlySet<string> {
  pruneQuotaEvidence();
  return _quotaRejected.get(quotaTrackKey(target, model)) ?? EMPTY_SPENT;
}

const EMPTY_SPENT: ReadonlySet<string> = new Set<string>();

// Has a MAJORITY of the fleet's addresses answered a quota 429 for this
// (deployment, model)?
//
// A majority - not all - is the threshold, because the fleet is large and
// addresses are heterogeneous: one relay may still have room while the rest
// are spent. But a majority means the deployment is essentially closed, and
// the remaining minority is worth probing only occasionally.
//
// The count is over DISTINCT addresses, so repeating the same relay does not
// manufacture evidence.
function fleetIsEssentiallySpent(state: RelayState, target: URL, model?: string): boolean {
  return deploymentEssentiallySpent(state, target.origin, model);
}

// How many distinct addresses must have answered a quota 429 before the
// deployment counts as closed for that model row.
//
// A MAJORITY of the fleet, not the per-request walk size. The threshold used
// to be MAX_SPREAD_ALTERNATES + 1 = 13, on the reasoning that "the walk visits
// 13 relays, so 13 distinct rejections mean the whole reachable set is
// spent". That reasoning was wrong in a way that cost the lane its whole day:
//
//   * one request only walks 13 of ~160 addresses, so 13 rejections say
//     nothing about the other 147;
//   * the fleet ROTATES the candidates, so the next request's 13 are
//     different addresses. The count climbed slowly but it DID climb: the
//     spent-evidence file on 2026-10-30 held 162 distinct addresses for the
//     "de" row;
//   * the verdict therefore needed ~13 SEPARATE requests to fire, each paying
//     ~27s of dead round-trips. Measured 2026-10-30: beam-free took 26.5s
//     and nemotron-3.5-super-vl-free 29.0s per request.
//
// The floor keeps the verdict from firing on a tiny fleet where one address
// is half the fleet: on a fleet smaller than 26 addresses the walk can cover
// the whole fleet in one request, so 13 rejections already are a majority.
//
// A false "closed" is harmless: the stage-first attempt falls through to the
// normal path when the stage does not serve the model, so a wrong verdict
// costs one wasted stage lookup, not a broken lane.
function fleetSpentThreshold(relayCount: number): number {
  return Math.max(MAX_SPREAD_ALTERNATES + 1, Math.ceil(relayCount / 2));
}

// Is this deployment closed for this model, as far as the daemon can tell?
//
// The daemon needs this BEFORE it sends the request, because a closed
// deployment should not be tried first: the prod path costs ~2s per relay
// and, measured on 2026-10-29, production opencode.ai answered 429 on all
// 160 relays for all 8 anonymous-free ids. Trying it first means every
// request pays ~26s of dead round-trips before the stage - the one
// deployment that still has room - is reached.
//
// A majority - not all - is the threshold, because the fleet is large and
// addresses are heterogeneous: one relay may still have room while the rest
// are spent. But a majority means the deployment is essentially closed, and
// the remaining minority is worth probing only occasionally.
//
// The count is over DISTINCT addresses, so repeating the same relay does not
// manufacture evidence.
export function deploymentEssentiallySpent(
  state: RelayState,
  origin: string,
  model?: string,
): boolean {
  if (!state.relays.length) return false;
  pruneQuotaEvidence();
  const set = _quotaRejected.get(quotaTrackKey(new URL(origin), model));
  if (!set || set.size === 0) return false;
  return set.size >= fleetSpentThreshold(state.relays.length);
}

// The fleet-exhaustion verdict travels on a response header, because the
// response body is the upstream's own error text and the daemon reads it
// verbatim for the client.
export const FLEET_EXHAUSTED_HEADER = "x-bansos-fleet-exhausted";

// WHICH relay actually answered travels the same way.
//
// It cannot be derived by the caller: `relayFetch` fails over INSIDE one request,
// so the relay in the config (`state.url`) is merely the first candidate — often
// not the one that served, and for a spread target (both opencode deployments)
// usually not the one that served. The activity store used to record the config
// value, which made every event claim a relay that had not carried it: measured
// 2026-11-16, `/bansos/usage` attributed 34/34 requests in an hour to the pinned
// relay while the daemon was rotating across the fleet. Anything that reads
// `relay` per event (the watchdog's per-relay attribution, an incident review)
// was reading the wrong relay.
export const RELAY_USED_HEADER = "x-bansos-relay-used";

/**
 * The label used when the WARP egress answered instead of a relay.
 *
 * WARP is a real client identity with its own quota, so attributing its answers to
 * the CONFIGURED RELAY is wrong: it makes `/bansos/relay` and the activity log claim
 * a relay served traffic it never touched, and it hides the fact that WARP is
 * carrying the session (observed 2026-11-19: 15 requests logged as
 * `bansos-relay-yul1-aries` while the WARP path was the one answering).
 */
export const WARP_IDENTITY_LABEL = "warp";

/** A residential proxy exit, used for per-address gateways when both house and WARP are spent. */
export const PROXY_IDENTITY_LABEL = "proxy";

/**
 * A FREE proxy exit, labelled apart from the paid pool.
 *
 * Both tiers answer the same request the same way, so without a distinct label there is
 * no way to tell from the event log which one carried it - and the whole question about
 * the free tier is whether it adds served requests or only latency. Separate labels make
 * that a query instead of an argument.
 */
export const FREE_PROXY_IDENTITY_LABEL = "proxy-free";

/**
 * A URnetwork exit, labelled apart from both other proxy tiers.
 *
 * Its own rung, its own vendor, five exits and a 30 GiB/day account budget: mixing it
 * with "proxy" or "proxy-free" would make the event log unable to show whether the rung
 * paid for itself on kilo or only added seconds.
 */
export const UR_PROXY_IDENTITY_LABEL = "proxy-ur";

/** The house IP's own identity, used when the fleet is spent but this machine is not. */
export const HOUSE_IDENTITY_LABEL = "house";

function markRelayUsed(res: Response, url: string): Response {
  if (!url) return res;
  // A relay served this origin: the per-IP evidence the WARP rotator needs. Without
  // it the rotator cannot tell "this WARP IP is spent" (rotate) from "the whole pool
  // is throttled" (rotating is pointless - measured: a fresh IP answered 429 too).
  if (url !== WARP_IDENTITY_LABEL && url !== PROXY_IDENTITY_LABEL && url !== FREE_PROXY_IDENTITY_LABEL) noteNonWarpServed();
  try {
    const headers = new Headers(res.headers);
    headers.set(RELAY_USED_HEADER, url);
    return new Response(res.body, { status: res.status, statusText: res.statusText, headers });
  } catch {
    // an already-consumed body cannot be re-wrapped; the caller falls back
    return res;
  }
}

// Mark a response as "the whole fleet is spent for this model". The daemon
// reads this to decide whether the model may be parked fleet-wide.
function markFleetExhausted(res: Response, exhausted: boolean): Response {
  if (!exhausted) return res;
  try {
    const headers = new Headers(res.headers);
    headers.set(FLEET_EXHAUSTED_HEADER, "1");
    return new Response(res.body, { status: res.status, statusText: res.statusText, headers });
  } catch {
    // A body that cannot be re-wrapped (already consumed): the verdict is
    // lost, and the caller falls back to the conservative behaviour.
    return res;
  }
}

// bansos-opt4: Vercel's Fast Origin Transfer meter counts bytes on the WIRE, not
// decoded bytes. Measured on a probe function with bodyParser off: the same
// 30.0 MB of JSON cost +36.5 MB of FOT as plain text and +0.1 MB gzipped, because
// the platform hands the function the still-compressed stream.
//
// Real-world ratio is 4x, not 10x: a 1.0 MB body of non-repeating source files and
// diffs lands at 255 KB (0.238) at level 6, and 302 KB at level 1. The 10x figure
// came from a low-entropy probe body. Level 9 buys 1 KB over level 6 for 3 ms more
// CPU, so level 6 stays.
const GZIP_MIN_BYTES = 1024;
const GZIP_LEVEL = 6;
let _gzipEnabled: boolean | null = null;

function gzipEnabled(): boolean {
  if (_gzipEnabled === null) {
    const raw = (process.env.BANSOS_RELAY_GZIP ?? "1").trim().toLowerCase();
    _gzipEnabled = !(raw === "0" || raw === "false" || raw === "off");
  }
  return _gzipEnabled;
}

export function resetGzipCache(): void {
  _gzipEnabled = null;
}

// A relay can only take a compressed body if it decompresses on receipt. The
// Vercel handler does (api/index.js: CommonJS + bodyParser:false + it reads the
// raw stream and gunzips). The Cloudflare worker and the Netlify function hand
// the body through untouched: measured on the worker, the same payload answers
// 429 plain and 400 gzipped, so compressing to a non-Vercel relay turns a quota
// error into a dead relay. Loopback is listed for the local relay (express.json
// inflates gzip) and for the tests. Unknown hosts stay plain — plain always works.
const GZIP_CAPABLE_HOSTS = [".vercel.app", "127.0.0.1", "localhost", "::1"];

function relayTakesGzip(relayUrl: string): boolean {
  let host: string;
  try {
    host = new URL(relayUrl).hostname.toLowerCase();
  } catch {
    return false;
  }
  const override = process.env.BANSOS_RELAY_GZIP_HOSTS;
  const hosts = override === undefined
    ? GZIP_CAPABLE_HOSTS
    : override.split(",").map((h) => h.trim().toLowerCase()).filter(Boolean);
  return hosts.some((h) => (h.startsWith(".") ? host.endsWith(h) : host === h));
}

// The compressed wire body. Node's `BodyInit` type does not accept a bare
// Uint8Array (it models `Iterable<Uint8Array>`, not the buffer itself), so the
// bytes travel in a small wrapper and get one documented cast at the fetch call.
interface PackedBody {
  bytes: Uint8Array;
}

const gzipAsync = promisify(zlib.gzip);

// Compress ONCE per request, not once per relay attempt: relayFetch can try three
// candidates, and a 1.6 MB agent body costs ~11 ms of CPU per pass (4 MB: ~36 ms)
// on the same event loop that streams SSE to the client. zlib.gzip is async for
// the same reason — gzipSync blocks the loop for the whole compression.
async function packBody(body: BodyInit | null | undefined): Promise<PackedBody | null> {
  if (!gzipEnabled() || typeof body !== "string" || body.length < GZIP_MIN_BYTES) return null;
  const buf = await gzipAsync(Buffer.from(body, "utf8"), { level: GZIP_LEVEL });
  return { bytes: new Uint8Array(buf) };
}

// Exported so the threshold and kill switch can be tested without standing up a
// daemon: a real chat body is always >1 KB after transformation, so the small-body
// path is unreachable through the HTTP surface.
export async function gzipBodyForTest(
  body: BodyInit | null | undefined,
): Promise<{ body: BodyInit | null | undefined; gzipped: boolean }> {
  const packed = await packBody(body);
  return packed ? { body: packed.bytes as unknown as BodyInit, gzipped: true } : { body, gzipped: false };
}

// Self-hosted relays can be closed to the world: they answer 401 unless the caller
// sends the shared secret. Send it only to the hosts that expect it — the Vercel
// fleet forwards unknown headers upstream, so a blanket token would leak the secret
// to every provider it proxies.
export function relayTokenFor(relayUrl: string): string | null {
  const token = process.env.BANSOS_RELAY_TOKEN;
  if (!token) return null;
  const hosts = (process.env.BANSOS_RELAY_TOKEN_HOSTS ?? "go.altare.global")
    .split(",")
    .map((h) => h.trim().toLowerCase())
    .filter(Boolean);
  let host = "";
  try {
    host = new URL(relayUrl).hostname.toLowerCase();
  } catch {
    return null;
  }
  return hosts.some((h) => host === h || host.endsWith(`.${h}`)) ? token : null;
}

async function relayOnce(
  relayUrl: string,
  u: URL,
  init: RequestInit,
  packed: PackedBody | null,
): Promise<Response> {
  const headers = new Headers(init.headers);
  headers.set("x-relay-target", u.origin);
  headers.set("x-relay-path", `${u.pathname}${u.search}`);
  const relayToken = relayTokenFor(relayUrl);
  if (relayToken !== null) headers.set("x-relay-token", relayToken);
  const wire = packed !== null && relayTakesGzip(relayUrl) ? packed : null;
  if (wire !== null) {
    // Drop any inbound length/encoding the caller set: the wire body is now gzip.
    headers.set("content-encoding", "gzip");
    // Set the compressed length EXPLICITLY. Without it the request goes out
    // chunked, the Vercel edge buffers the stream and answers 400 with an empty
    // body before the function runs (measured: identical gzip payload is 200
    // when curl sends content-length, 400 when node sends it chunked).
    headers.set("content-length", String(wire.bytes.byteLength));
  }
  return fetch(relayUrl, {
    ...init,
    headers,
    body: wire !== null ? (wire.bytes as unknown as BodyInit) : init.body,
    duplex: "half",
  });
}

export function addRelay(state: RelayState, url: string, label?: string): RelayState {
  ensureRelay(state, url, label);
  return state;
}

export function removeRelay(state: RelayState, url: string): RelayState {
  state.relays = state.relays.filter((r) => r.url !== url);
  if (state.url === url) state.url = "";
  return state;
}

// Restore the spent evidence from disk at module load.
//
// The daemon is restarted often (an install, a config change, a crash), and
// without this every restart pays the full dead-production walk once more:
// measured 2026-10-29, ~26s before the stage answered.
//
// The file is only written by this module, and it expires at 00:00 UTC with
// the upstream's own row, so a stale file cannot close a lane for longer
// than the upstream's own budget lasts.
restoreQuotaEvidence();

/**
 * Try the NON-FLEET identities only: WARP, then this machine's own address.
 *
 * Used when a model is parked. A park is the daemon's own timing, not an upstream
 * verdict, and it used to short-circuit the whole request: measured 2026-11-19, a
 * parked kilo model answered 429 while BOTH the house IP and WARP answered 200 in the
 * same minute. The park only knew that the fleet was spent, and the fleet is not the
 * only capacity on a per-IP gateway.
 *
 * Deliberately does NOT walk the relay fleet: the park exists because that fleet is
 * spent, so repeating it would pay the same refusals again. These two identities are
 * different IPs with different buckets, which is the whole point.
 *
 * Returns null when neither identity produced a usable answer, so the caller keeps
 * its own 429 and its own retry-after.
 */
export async function tryNonFleetIdentities(
  targetUrl: string,
  init: RequestInit,
  model: string | undefined,
): Promise<Response | null> {
  let u: URL;
  try {
    u = new URL(targetUrl);
  } catch {
    return null;
  }
  if (!IP_BUCKET_TARGETS.has(u.origin)) return null;

  const viaWarp = await warpAttempt(targetUrl, init, u, model);
  if (viaWarp) return viaWarp;

  // The house IP: its own bucket, ~1.8s, and the strongest per-IP evidence when it
  // serves while the fleet refuses. `markRelayUsed` stamps `noteNonWarpServed()` for
  // any non-WARP label, so the rotator sees this success.
  try {
    const direct = await fetchBounded(targetUrl, init, FALLBACK_BUDGET_MS);
    if (direct.status !== 429) {
      return markRelayUsed(direct, HOUSE_IDENTITY_LABEL);
    }
    await direct.body?.cancel();
  } catch {
    /* transport failure: fall through to the caller's own answer */
  }
  return null;
}
