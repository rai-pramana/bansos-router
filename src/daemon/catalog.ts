import type { Logger } from "../logger";
import {
  DEFAULT_SECURITY_CONFIG,
  isUpstreamAllowed,
  type SecurityConfig,
} from "../security/policy";
import type { ModelDef, Upstream, UpstreamSource } from "../upstreams/types";
import { CATALOG_FILE, RETIRED_FILE, readJson, writeJsonAtomic } from "./state";
import { nextUtcMidnight } from "./zen-gate";

const DEFAULT_COOLDOWN_MS = 60_000;
// A burst rate limit's ceiling. A provider that answers 429 with a Retry-After longer
// than this is not rate limiting a burst - it is telling us a QUOTA window is spent
// (measured 2026-11-21: OVH's free endpoint meters one request per YEAR per model and
// reports retry-after 3 512 942s). Those take the quota path instead, where the window
// is clamped to the next UTC refill.
const MAX_RATE_LIMIT_COOLDOWN_MS = 24 * 60 * 60_000;
// How long a parked model stays closed before ONE request is let through as a probe.
// Env-tunable so the half-open path can be exercised end-to-end without waiting 30 min.
const PARK_PROBE_INTERVAL_MS = (() => {
  const raw = Number(process.env.BANSOS_PARK_PROBE_MS);
  return Number.isFinite(raw) && raw > 0 ? raw : 30 * 60_000;
})();
// A 429 the FLEET DID NOT UNANIMOUSLY ANSWER is about the addresses this request
// happened to try, not about the model. On a per-egress-address limiter (kilo,
// llm7, beat) the next request would land on a different address with its own
// row - but only if the model is not parked. This is the length of that park:
// long enough to stop a hot loop, short enough that the caller's retry still
// reaches a fresh address. The upstream's own Retry-After belongs to the bucket
// of ONE address and must not be applied to the model as a whole.
//
// 1.5s, not the 5s this started at. The park was sized when a failed walk cost
// ~26s, so re-probing felt expensive and parking felt cheap. The per-address walk
// is now short (IP_BUCKET_WALK_ALTERNATES + one extra window) and spreads over
// many addresses, so the trade flipped: 5s turns one dry head into five seconds
// of instant 429s for every caller - precisely "the model stopped being ready".
export const NON_EXHAUSTED_429_COOLDOWN_MS = 1_500;
// A daily free-tier quota is not a burst limit: the upstream says exactly when
// the bucket refills (Retry-After points at the next UTC midnight, up to 24h).
// Parking such a model for the flat 15 minutes above means the next request
// pays the full round-trip again to relearn the same "spent" answer, and every
// probe/watch tick burns one more request from the bucket that is already
// empty. Honour the upstream window instead — bounded so a wild header cannot
// park a model forever.
const QUOTA_COOLDOWN_MAX_MS = 24 * 60 * 60_000;
// 401/403 is a policy refusal, not a burst limit: back off longer, but not forever
const REFUSED_COOLDOWN_MS = 30 * 60_000;
// a snapshot older than this says nothing about today's catalog
const SNAPSHOT_MAX_AGE_MS = 7 * 24 * 60 * 60_000;

export interface RefreshReport {
  checked: number;
  alive: number;
  dead: number;
  degraded: string[];
  // upstreams that returned no live catalog, so the caller can retry sooner than the interval
  unreachable: string[];
}

export class RuntimeCatalog {
  private byId = new Map<string, ModelDef>();
  private readonly bySource = new Map<string, Upstream>();
  private readonly upstreams: Upstream[];
  private refreshInFlight: Promise<RefreshReport> | null = null;
  private readonly coolUntil = new Map<string, number>();
  // The pinned registry, kept so a model the upstream retired can be
  // published again when a mirror takes it over.
  private readonly pins = new Map<string, ModelDef>();
  // Model ids a free mirror can serve under the SAME id. The upstream may
  // retire such an id (410 ModelDeprecated) while the mirror still answers
  // it, so the catalog keeps publishing it instead of dropping it as
  // unknown. The client asked for this id and the mirror answers under it.
  private readonly mirrored = new Set<string>();
  // The catalog entry used for each mirror-backed id, so a refresh can
  // re-publish it after the upstream dropped it.
  private readonly mirrorDefs = new Map<string, ModelDef>();
  // Model ids the zen STAGE can serve under the SAME id. The stage is
  // opencode's own console on another deployment with its own catalog, so it
  // may carry an id the production catalog does not list (measured:
  // muse-spark-1.3-contributor-free is on the stage and gone from
  // production). Such an id stays published for the same reason a mirrored
  // one does: the client asked for this id and the stage answers under it.
  private readonly staged = new Set<string>();
  // The catalog entry used for each stage-backed id.
  private readonly stageDefs = new Map<string, ModelDef>();
  // Model ids the upstream retired (410 / "Model is unavailable"). Asking
  // that upstream again only buys the same rejection, so the request goes
  // straight to the mirror while the id stays published.
  private readonly retired = new Set<string>();
  // Why a model is parked, so a repeated request to it can repeat the upstream's
  // own rejection (message + status) instead of paying for the same round trip.
  private readonly parkReason = new Map<string, { status: number; message: string }>();
  // When each parked model was last let through as a PROBE.
  //
  // A park is a prediction, never a fact: it comes from a Retry-After header that may
  // drift, a window the provider may lift early, or our own burst timing. Every request
  // to a parked model used to be answered with a synthetic 429 without asking the
  // upstream again, so a model that had RECOVERED stayed hidden until the deadline — up
  // to a day now that a yearly budget parks until the next UTC refill. Zen quota parks
  // have an escape hatch (the on-disk marker); nothing else did.
  //
  // Half-open on demand: after PARK_PROBE_INTERVAL_MS, ONE caller's request is let
  // through instead of being refused. Success serves the model; failure re-stamps
  // nothing and only restarts the clock, so the cost is bounded to two probes an hour.
  private readonly probeAt = new Map<string, number>();
  // Models parked by a DAILY free-tier exhaustion (as opposed to a burst rate
  // limit or a policy refusal). Only these defer to the on-disk refill marker:
  // a burst park is the daemon's own timing and must not be cleared just
  // because no marker exists.
  private readonly quotaParked = new Set<string>();

  constructor(
    upstreams: Upstream[],
    private readonly log: Logger,
    private readonly security: SecurityConfig = DEFAULT_SECURITY_CONFIG,
  ) {
    this.upstreams = upstreams;
    for (const u of upstreams) {
      this.bySource.set(u.id, u);
      if (u.kind === "local-openai") this.bySource.set("local", u);
    }
    // The upstream's retirement verdicts are restored HERE, not by the caller:
    // a catalog that forgets them makes the first request for such an id pay the
    // production round-trip again, and nothing about that depends on which code
    // path constructed the catalog.
    this.loadRetired();
  }

  // upstream that serves a model source (zen/kilo/llm7/local)
  upstreamBySource(source: UpstreamSource): Upstream | undefined {
    return this.bySource.get(source);
  }

  // seed the pinned registry so the daemon works before any network call
  seed(models: ModelDef[]): void {
    for (const m of models) {
      this.byId.set(m.id, m);
      this.pins.set(m.id, m);
    }
  }

  // Declare which ids a free mirror can serve under the same id.
  //
  // A retired upstream id stays published when the mirror takes it over: the
  // mirror answers the SAME id from a different transport with its own quota,
  // so the id is not dead — only that upstream's copy of it is. Any such id
  // the upstream has already dropped is published again from the pins.
  //
  // `describe` supplies the entry for a mirror-only id: one the upstream never
  // listed, so the registry has no pin for it. Without such an entry the id
  // stays unknown and every request for it fails with "unknown model".
  setMirroredModels(ids: Iterable<string>, describe?: (id: string) => ModelDef | undefined): void {
    this.mirrored.clear();
    for (const id of ids) this.mirrored.add(id);
    for (const id of this.mirrored) {
      // The entry is remembered even when the id is already published: a
      // later refresh drops it (the upstream no longer lists it), and the
      // remembered entry is what puts it back.
      const entry = this.byId.get(id) ?? this.pins.get(id) ?? describe?.(id);
      if (!entry) continue;
      this.mirrorDefs.set(id, entry);
      if (!this.byId.has(id)) this.byId.set(id, entry);
    }
  }

  // The ids a mirror can serve, and that are published here.
  get mirroredIds(): string[] {
    return [...this.mirrored].filter((id) => this.byId.has(id));
  }

  // Declare which ids the zen stage can serve under the same id.
  //
  // The stage publishes its own catalog, which can carry an id the production
  // catalog does not list. Such an id must stay published: the stage answers
  // it under the SAME id, so dropping it would turn a working request into
  // "unknown model".
  setStagedModels(ids: Iterable<string>, describe?: (id: string) => ModelDef | undefined): void {
    this.staged.clear();
    for (const id of ids) this.staged.add(id);
    for (const id of this.staged) {
      const entry = this.byId.get(id) ?? this.pins.get(id) ?? describe?.(id);
      if (!entry) continue;
      this.stageDefs.set(id, entry);
      if (!this.byId.has(id)) this.byId.set(id, entry);
    }
  }

  // Publish ONE upstream's models under a deployment label.
  //
  // Why this exists: the stage answers the SAME ids as production, so a single
  // id cannot name both buckets. Without a label the caller has no way to say
  // "spend the stage's quota, not production's", and every request to a
  // stage-available model burns the tiny production budget first.
  //
  // Two things happen per id:
  //   * catalog id  = "<label>/<bare id>"  — what the caller asks for;
  //   * upstreamId  = "<bare id>"          — what goes on the wire.
  // The upstream is registered as well, so routing resolves it by source.
  setLabeledModels(
    label: string,
    upstream: Upstream,
    ids: Iterable<string>,
    describe?: (id: string) => ModelDef | undefined,
  ): string[] {
    this.bySource.set(upstream.id, upstream);
    const published: string[] = [];
    const vouched = new Set<string>();
    for (const id of ids) {
      const entry = describe?.(id) ?? this.byId.get(id) ?? this.pins.get(id);
      if (!entry) continue;
      const labeled = `${label}/${id}`;
      vouched.add(labeled);
      this.byId.set(labeled, {
        ...entry,
        id: labeled,
        upstreamId: id,
        source: upstream.id as ModelDef["source"],
      });
      published.push(labeled);
    }
    // Withdraw labels this call no longer vouches for.
    //
    // Adding alone made the catalogue a one-way ratchet: an id the stage starts
    // REJECTING stayed advertised forever, so a caller could pick a model that is
    // guaranteed to answer 400. Measured 2026-11-21: `zen-stage/deepseek-v4.1-flash-free`
    // was still listed in /v1/models and cost 2.2-3.7s per attempt.
    //
    // Guarded on a non-empty result: an EMPTY id list means the stage catalogue is not
    // known yet (cold boot, network down), not that every model was withdrawn — the
    // seeded-from-disk list covers the normal case, and withdrawing everything on a
    // failed fetch would take the whole stage lane down.
    if (published.length > 0) {
      const prefix = `${label}/`;
      for (const key of [...this.byId.keys()]) {
        if (key.startsWith(prefix) && !vouched.has(key)) this.byId.delete(key);
      }
    }
    return published;
  }

  // The ids the stage can serve, and that are published here.
  get stagedIds(): string[] {
    return [...this.staged].filter((id) => this.byId.has(id));
  }

  // Remember that the upstream retired this id, so the next request skips
  // that upstream instead of paying for the same rejection again.
  //
  // The fact is PERSISTED. It is a property of the upstream's registry, not of
  // this process, and the daemon restarts constantly (an install, a config
  // change, a crash). In memory only, every restart made the first request for
  // the id pay the production round-trip again - measured 2026-11-01: a cold
  // boot paid 1.9s for production's 400 "Model is unavailable" before the stage
  // could answer, on every restart.
  markRetired(id: string): void {
    if (this.retired.has(id)) return;
    this.retired.add(id);
    this.persistRetired();
  }

  isRetired(id: string): boolean {
    return this.retired.has(id);
  }

  // Restore the retirement facts from disk at boot. An entry older than the
  // snapshot window is dropped: upstream registries do re-add ids (that is how
  // muse-spark came back), and a permanent local veto would hide it forever.
  loadRetired(now = Date.now()): void {
    const saved = readJson<{ savedAt?: number; ids?: string[] }>(RETIRED_FILE);
    if (!saved?.ids?.length) return;
    if (typeof saved.savedAt === "number" && now - saved.savedAt > SNAPSHOT_MAX_AGE_MS) {
      this.log.warn("retired-model evidence older than 7 days - ignoring it");
      return;
    }
    for (const id of saved.ids) if (typeof id === "string" && id) this.retired.add(id);
    this.log.info(`retired-model evidence restored: ${this.retired.size} id(s)`);
  }

  private persistRetired(): void {
    try {
      writeJsonAtomic(RETIRED_FILE, { savedAt: Date.now(), ids: [...this.retired] });
    } catch (err) {
      this.log.warn(`retired-model evidence write failed: ${String((err as Error)?.message ?? err)}`);
    }
  }

  // the last live pass is a better offline seed than the build-time pins: a cold
  // boot with no egress otherwise serves catalog entries that upstream retired
  loadSnapshot(now = Date.now()): boolean {
    const saved = readJson<{ savedAt?: number; models?: ModelDef[] }>(CATALOG_FILE);
    if (!saved?.models?.length) return false;
    if (typeof saved.savedAt === "number" && now - saved.savedAt > SNAPSHOT_MAX_AGE_MS) {
      this.log.warn("catalog snapshot older than 7 days - ignoring it");
      return false;
    }
    for (const m of saved.models) this.byId.set(m.id, m);
    // the snapshot speaks for its sources: drop the pins there, or retired ids
    // come back alongside it (muse-spark, space-bunny, ...)
    const covered = new Set(saved.models.map((m) => m.source));
    for (const [id, m] of this.byId) {
      if (covered.has(m.source) && !saved.models.some((s) => s.id === id)) {
        // A mirror-backed id stays: the snapshot predates the retirement, and
        // the mirror still answers this id.
        if (this.mirrored.has(id)) continue;
        // So does a stage-backed id: the stage publishes its own catalog, so
        // an id it carries may never appear in a production snapshot.
        if (this.staged.has(id)) continue;
        this.byId.delete(id);
      }
    }
    this.log.info(`catalog snapshot: ${saved.models.length} model(s) from the last live pass`);
    return true;
  }

  get models(): ModelDef[] {
    return [...this.byId.values()];
  }

  // models whose upstream the security policy lets a request reach
  get servableModels(): ModelDef[] {
    return this.models.filter((m) => isUpstreamAllowed(this.security, this.bySource.get(m.source)?.id ?? m.source));
  }

  get upstreamIds(): string[] {
    return this.upstreams.map((u) => u.id);
  }

  /**
   * Park a 429'd model so the next request skips it; Retry-After sets the time.
   *
   * The window is honoured up to a DAY, not the flat 15 minutes this used to cap at.
   * A 429 is not always a burst: measured 2026-11-21 against OVH, whose free endpoint
   * states its budget in the response itself —
   *
   *   x-ratelimit-limit-year: 1
   *   x-ratelimit-remaining-year: 0
   *   retry-after: 3512942          (40.7 days)
   *
   * One request per YEAR per model. Capped at 15 minutes, the daemon re-probed a model
   * that cannot answer for the rest of the year every quarter hour, forever, and
   * `bansos doctor --lanes` reported "12m left" instead of the truth.
   *
   * A window LONGER than a day is not a rate limit at all — it is a spent quota, and it
   * takes the quota path (clamped to the next UTC refill, same rule as
   * `markQuotaExhausted`, so a drifted header can never hide a model past the moment it
   * actually comes back).
   */
  markRateLimited(id: string, retryAfterMs?: number, reason?: { status: number; message: string }): void {
    if (retryAfterMs !== undefined && retryAfterMs > MAX_RATE_LIMIT_COOLDOWN_MS) {
      this.markQuotaExhausted(id, retryAfterMs, reason);
      return;
    }
    const ms = Math.min(Math.max(retryAfterMs ?? DEFAULT_COOLDOWN_MS, 1_000), MAX_RATE_LIMIT_COOLDOWN_MS);
    this.coolUntil.set(id, Date.now() + ms);
    // A fresh park starts the probe clock: the half-open attempt is due one full
    // interval from now, not immediately (the upstream just said no).
    this.probeAt.set(id, Date.now());
    if (reason) this.parkReason.set(id, reason);
  }

  // park a model whose DAILY free-tier bucket is spent. The upstream's
  // Retry-After points at the exact refill moment (next UTC midnight), so the
  // park lasts that long instead of the flat 15 minutes a burst limit gets:
  // every probe in the meantime would spend another request from the bucket
  // that is already empty, and the fleet would keep marking live relays dead.
  markQuotaExhausted(id: string, retryAfterMs?: number, reason?: { status: number; message: string }): void {
    // Never park PAST the upstream's own daily refill.
    //
    // The escalation timer drifts: measured 2026-11-20 03:27 UTC, the header said
    // retry-after: 75383 (20.94h) while the reset was 20.53h away - 25 minutes of real
    // capacity parked for nothing, per model row, every day. The header is an estimate
    // that grows with repeated hits; the UTC midnight is the actual semaphore the
    // upstream's daily counter resets on.
    //
    // So take the EARLIER of (header, next UTC midnight). A shorter header still wins,
    // because that one is genuinely telling us to wait.
    const toMidnight = nextUtcMidnight();
    const asked = retryAfterMs ?? DEFAULT_COOLDOWN_MS;
    const ms = Math.min(Math.max(Math.min(asked, toMidnight), 1_000), QUOTA_COOLDOWN_MAX_MS);
    this.coolUntil.set(id, Date.now() + ms);
    this.quotaParked.add(id);
    this.probeAt.set(id, Date.now());
    if (reason) this.parkReason.set(id, reason);
  }

  // upstream refused this model (401/403), usually about egress location, not the request
  markRefused(id: string, reason?: { status: number; message: string }): void {
    this.coolUntil.set(id, Date.now() + REFUSED_COOLDOWN_MS);
    this.probeAt.set(id, Date.now());
    if (reason) this.parkReason.set(id, reason);
  }

  /**
   * Park a model for a reason that will NOT fix itself - a region block, a withdrawn
   * model, a permanently invalid credential.
   *
   * Distinct from `markRefused` on purpose: that one is a probe-again-soon window for a
   * transient refusal. Re-probing a region block every 30 minutes spends requests on a
   * refusal that no relay, header or retry can change, so this uses the quota ceiling
   * (still clamped to the next UTC refill by `markQuotaExhausted`) and is not treated as
   * a cheap retry.
   */
  markTerminalRefusal(id: string, reason?: { status: number; message: string }): void {
    this.markQuotaExhausted(id, QUOTA_COOLDOWN_MAX_MS, reason);
  }

  isCoolingDown(id: string, now = Date.now()): boolean {
    const until = this.coolUntil.get(id);
    if (until === undefined) return false;
    if (until <= now) {
      this.coolUntil.delete(id);
      this.parkReason.delete(id);
      this.probeAt.delete(id);
      return false;
    }
    return true;
  }

  // Drop a park whose reason no longer holds (e.g. an expired zen gate marker),
  // so the next request actually probes the upstream again.
  clearPark(id: string): void {
    this.coolUntil.delete(id);
    this.parkReason.delete(id);
    this.quotaParked.delete(id);
    this.probeAt.delete(id);
  }

  // True when this model's park came from a daily free-tier exhaustion, i.e.
  // the on-disk refill marker — not the daemon's own burst timing — is the
  // authority on when it may be probed again.
  isQuotaParked(id: string): boolean {
    return this.quotaParked.has(id);
  }

  /**
   * Should this request be let through to the upstream as a half-open PROBE?
   *
   * A park is a prediction. If the prediction is wrong the model is healthy while the
   * lane refuses it, and nothing would ever discover that: the parked path answers a
   * synthetic 429 without asking anyone. After `PARK_PROBE_INTERVAL_MS` one caller's
   * request goes to the real upstream instead.
   *
   * Returns false for a model that is not parked at all — that request is not a probe,
   * it is ordinary traffic.
   */
  probeDue(id: string, now = Date.now()): boolean {
    if (!this.isCoolingDown(id, now)) return false;
    const at = this.probeAt.get(id) ?? 0;
    return now - at >= PARK_PROBE_INTERVAL_MS;
  }

  // Record that a probe was spent, so the next one waits another interval even when the
  // upstream refuses again. Without this, a still-dead model would be probed by EVERY
  // request once the first interval elapsed.
  noteProbe(id: string, now = Date.now()): void {
    this.probeAt.set(id, now);
  }

  // The upstream rejection that parked this model, when one was recorded.
  parkMessage(id: string): { status: number; message: string } | undefined {
    return this.parkReason.get(id);
  }

  /**
   * Every model parked right now, with why and for how long.
   *
   * The daemon could answer "why did this model refuse" one id at a time
   * (`isCoolingDown`, `parkMessage`), but there was no way to ask "what is parked
   * right now" — so the only way to learn it was to tail journald and reconstruct the
   * parks from log lines. Measured 2026-11-21: the whole fleet looked broken while a
   * single `de*` row was spent, and nothing outside the process could say so.
   *
   * Expired entries are dropped on the way out, same rule as `isCoolingDown`: a park
   * that ran out is not a park, and reporting it would keep the operator chasing a
   * window that already closed.
   */
  parkedModels(now = Date.now()): Array<{
    model: string;
    remainingMs: number;
    until: string;
    kind: "quota" | "cooldown";
    status?: number;
    message?: string;
  }> {
    const out: Array<{
      model: string;
      remainingMs: number;
      until: string;
      kind: "quota" | "cooldown";
      status?: number;
      message?: string;
    }> = [];
    for (const [id, until] of this.coolUntil) {
      if (until <= now) continue;
      const reason = this.parkReason.get(id);
      out.push({
        model: id,
        remainingMs: until - now,
        until: new Date(until).toISOString(),
        kind: this.quotaParked.has(id) ? "quota" : "cooldown",
        ...(reason ? { status: reason.status, message: reason.message } : {}),
      });
    }
    return out.sort((a, b) => a.remainingMs - b.remainingMs);
  }

  /**
   * Re-park every zen model for a window that survived a restart.
   *
   * The per-model park lives in memory; the refill deadline on disk does not.
   * Without this, a daemon restart (including `bansos-install-local`) forgets
   * that the daily bucket is spent until the bucket is spent AGAIN — one paid
   * round trip per model, per restart.
   *
   * Only models that are actually served by zen are touched, and an existing
   * (longer) park is never shortened.
   */
  restoreZenPark(windowMs: number, reason?: string, now = Date.now()): void {
    if (windowMs <= 0) return;
    // Same rule as markQuotaExhausted: the on-disk marker is an ESTIMATE taken from a
    // Retry-After header, and that header drifts past the real refill (measured
    // 2026-11-20: 20.94h asked for a reset 20.53h away). Re-applying it verbatim on boot
    // would park every zen model past a bucket that has already refilled, so the boot
    // restore is clamped to the next UTC midnight too.
    const capped = Math.min(windowMs, nextUtcMidnight() + 1_000);
    for (const model of this.models) {
      if (model.source !== "zen") continue;
      const until = this.coolUntil.get(model.id);
      if (until !== undefined && until >= now + capped) continue;
      this.coolUntil.set(model.id, now + capped);
      this.quotaParked.add(model.id);
      // Carry the recorded reason so a repeat request still explains WHY,
      // instead of falling back to the generic cooldown sentence.
      if (reason) this.parkReason.set(model.id, { status: 429, message: reason });
    }
  }

  /**
   * Restore the zen park PER MODEL ROW.
   *
   * The upstream meters (egress IP, the model's first two characters)
   * separately, so a row that is still open must not be closed by another
   * row's exhaustion. The resolver answers for one model id.
   */
  restoreZenParkPerModel(
    resolve: (modelId: string) => { windowMs: number; reason?: string } | undefined,
    now = Date.now(),
  ): void {
    for (const model of this.models) {
      if (model.source !== "zen") continue;
      const entry = resolve(model.id);
      if (!entry || entry.windowMs <= 0) continue;
      // Clamped to the next UTC refill for the same reason as restoreZenPark: these
      // markers come from a drifting Retry-After header, and honouring one verbatim
      // after a boot keeps a model parked past a bucket that already came back.
      const capped = Math.min(entry.windowMs, nextUtcMidnight() + 1_000);
      const until = this.coolUntil.get(model.id);
      if (until !== undefined && until >= now + capped) continue;
      this.coolUntil.set(model.id, now + capped);
      this.quotaParked.add(model.id);
      if (entry.reason) this.parkReason.set(model.id, { status: 429, message: entry.reason });
    }
  }

  // Milliseconds left on a model's park, 0 when it is not parked. The daemon
  // uses this to keep the zen probe gate closed for exactly as long as the
  // model stays parked, even if the gate marker was cleared by hand.
  cooldownRemaining(id: string, now = Date.now()): number {
    const until = this.coolUntil.get(id);
    if (until === undefined) return 0;
    return Math.max(0, until - now);
  }

  resolve(id: string): ModelDef | undefined {
    const direct = this.byId.get(id);
    if (direct) return direct;
    // tolerant fallback: "laguna-xs-2.1:free" matches "poolside/laguna-xs-2.1:free"
    for (const [k, m] of this.byId) {
      if (k.endsWith(`/${id}`)) return m;
    }
    // ...and the other direction: a caller that keeps the provider it dialled
    // ("bansos/zen-stage/big-pickle") still means the catalog id without it.
    // Longest match wins, so the label is never shadowed by its own bare id —
    // picking the bare one would spend production instead of the stage.
    let best: ModelDef | undefined;
    let bestLen = 0;
    for (const [k, m] of this.byId) {
      if (k.length > bestLen && id.endsWith(`/${k}`)) {
        best = m;
        bestLen = k.length;
      }
    }
    return best;
  }

  // unreachable upstream keeps last-known models; concurrent callers share the in-flight pass
  async refresh(): Promise<RefreshReport> {
    if (this.refreshInFlight) return this.refreshInFlight;
    this.refreshInFlight = this.runRefresh();
    try {
      return await this.refreshInFlight;
    } finally {
      this.refreshInFlight = null;
    }
  }

  private async runRefresh(): Promise<RefreshReport> {
    const report: RefreshReport = { checked: 0, alive: 0, dead: 0, degraded: [], unreachable: [] };

    const allowed = this.upstreams.filter((upstream) => {
      if (isUpstreamAllowed(this.security, upstream.id)) return true;
      report.degraded.push(upstream.id);
      this.log.warn(`upstream ${upstream.id}: blocked by strict allowlist`);
      return false;
    });

    // upstreams run independently so one slow gateway costs its own latency, not the sum
    const fetched = await Promise.all(
      allowed.map(async (upstream) => ({
        upstream,
        live: await upstream.fetchCatalog().catch(() => null),
      })),
    );

    // applied in registry order so the catalog does not reshuffle per pass
    const liveSources = new Set<UpstreamSource>();
    for (const { upstream, live } of fetched) {
      if (live === null) {
        report.degraded.push(upstream.id);
        report.unreachable.push(upstream.id);
        this.log.warn(`upstream ${upstream.id}: no live catalog - keeping last-known models`);
        continue;
      }
      const source: UpstreamSource =
        upstream.kind === "local-openai" ? "local" : (upstream.id as UpstreamSource);
      this.replaceBySource(source, live);
      liveSources.add(source);
      report.checked += live.length;
    }

    this.saveSnapshot(liveSources);
    report.alive = this.byId.size;
    this.log.info(`catalog refresh: ${report.alive} model(s) alive`);
    return report;
  }

  // ponytail: one flat snapshot, written only from the sources that answered this
  // pass; the build-time pins cover the rest. Per-source files only if that bites.
  private saveSnapshot(live: Set<UpstreamSource>): void {
    const models = this.models.filter((m) => live.has(m.source));
    if (models.length === 0) return;
    try {
      writeJsonAtomic(CATALOG_FILE, { savedAt: Date.now(), models });
    } catch (err) {
      this.log.warn(`catalog snapshot write failed: ${String((err as Error)?.message ?? err)}`);
    }
  }

  private replaceBySource(source: UpstreamSource, models: ModelDef[]): void {
    // A model that SURVIVES the refresh keeps its park; only one that the upstream
    // stopped listing loses it.
    //
    // The delete used to run for every id of the source, which quietly turned every
    // catalog refresh (every 30 min, and again ~2s after boot) into a park reset:
    // measured 2026-11-20, a quota park of 8h reported `cooldownRemaining` 28800000
    // before a refresh and 0 after, while `isQuotaParked` still said true - so
    // `isCoolingDown` answered false and the daemon paid a full walk on the next
    // request. On the zen pool that is a 8.3s dead walk per model, per request, for
    // the rest of the day. `quotaParked` kept the row marked, so nothing re-parked it.
    const live = new Set(models.map((m) => m.id));
    for (const [id, m] of this.byId) {
      if (m.source === source && !live.has(id)) {
        this.byId.delete(id);
        // a model that is gone must not keep a cooldown for the day it comes back
        this.coolUntil.delete(id);
        // ...and not the quota flag or its reason either, or a RE-ADDED id would
        // come back already flagged as quota-parked with no deadline behind it.
        this.quotaParked.delete(id);
        this.parkReason.delete(id);
      }
    }
    for (const m of models) this.byId.set(m.id, m);
    // A model the upstream retired but a mirror can serve under the SAME id
    // stays published. The upstream's copy is gone, but the id is not: the
    // mirror answers it from a different transport with its own quota, so
    // dropping it here would turn a working lane into "unknown model".
    for (const id of this.mirrored) {
      if (this.byId.has(id)) continue;
      const entry = this.mirrorDefs.get(id);
      if (entry) {
        this.byId.set(id, entry);
        this.log.info(`catalog: keeping retired model id, a mirror serves it`, {
          model: id,
          source,
        });
      }
    }
    // A stage-backed id stays published for the same reason: the stage has
    // its own catalog and may carry an id the production upstream dropped.
    for (const id of this.staged) {
      if (this.byId.has(id)) continue;
      const entry = this.stageDefs.get(id);
      if (entry) {
        this.byId.set(id, entry);
        this.log.info(`catalog: keeping model id the stage still serves`, {
          model: id,
          source,
        });
      }
    }
  }
}
