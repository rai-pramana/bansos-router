/**
 * Proxy egress: a third client identity for gateways that meter per egress IP.
 *
 * Why this exists at all, measured on this host 2026-11-20 against kilo
 * (`baidu/ernie-5.5-flash-preview:free`):
 *
 *   - The house IP burned out after ~4 burst requests and stayed 429 for 4+ minutes.
 *   - In the SAME SECOND, WARP answered 200 and three distinct residential exits
 *     answered 200. So ernie really is keyed on the egress IP, and a fresh address
 *     really does restore service.
 *   - That is the opposite of zen, whose free pool is shared across every address
 *     (measured: 6 residential ASes + 3 WARP IPs + house IP, one identical counter).
 *     Proxy egress is therefore wired ONLY to IP_BUCKET_TARGETS, never to zen.
 *
 * WARP already provides one extra identity. This module adds a pool of them, which
 * matters because a single residential exit also burns out (measured: 4 refusals
 * after 4 burst requests, recovering later). Two identities means the second request
 * of a burst is not a guaranteed 429.
 *
 * Deliberately NOT used for:
 *   - zen: a global pool, so a proxy buys nothing and costs bandwidth;
 *   - any upstream where the limit is per-account rather than per-address.
 *
 Free public proxy lists were measured three times. A deep audit over 14 sources
 (2026-11-20) found the numbers earlier runs reported were misleading because they
 counted "alive" without checking the EGRESS:

     7473 candidates
      453 had a real, public egress   (of 1337 that answered a plain HTTP probe;
                                       881 reported OUR OWN address - a transparent
                                       fall-through that adds ZERO capacity - and 3
                                       answered RFC1918, i.e. fabricated)
       35 completed a full HTTPS request to api.kilo.ai/
       18 served the gateway at least once
        5 reached GOOD+ (ok >= 5 of 6 attempts)

 A 429 from one of these is a CAPACITY statement, not a reachability one: the tunnel
 worked and the address spent its row. One stable proxy probed every 5s gives
 7/12 (429 -> recover ~10s -> ~5 serves -> spent again), and five together scored
 12/16 (75%) when attempts were spaced 10s. So free proxies are a real but shallow
 per-address BURST budget, never the 10/10 at p50 5.5s the paid pool delivers. A pool
 of them raises the ceiling only if the caller retries on 429 and spaces attempts.

 The pool is now wired as the LAST resort before the house IP: free exits first (they
 cost nothing and are refreshed hourly), the paid pool behind them (metered, 10/10 at
 p50 5.5s), and this machine's own address last. The reason the paid pool sits there is
 cost, not reliability - it is the backstop the meter pays for.
 */
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

/**
 * Candidate proxy URLs, in priority order.
 *
 * `BANSOS_PROXY_EGRESS` is a comma/space separated list of `http://user:pass@host:port`
 * entries. Empty by default: an unconfigured pool must never add latency to the happy
 * path, and there is no free pool worth shipping by default (see the header).
 */
function configuredProxies(): string[] {
  const raw = process.env.BANSOS_PROXY_EGRESS ?? "";
  return raw
    .split(/[\s,]+/)
    .map((s) => s.trim())
    .filter((s) => /^https?:\/\//.test(s));
}

/**
 * URnetwork hosted proxies: their own rung, after the harvested list and before the walk.
 *
 * Kept in a separate variable because it is not a price tier. The vendor's free plan
 * allows 5 hosted proxies (measured: the 6th create is refused by name) and every exit
 * is a residential address we can rotate by removing and re-creating one. Positions:
 * after the free pool (it costs nothing too), ahead of the relay walk ONLY for targets
 * that meter per address - zen refuses these exits outright, so the ladder gates them.
 */
function configuredUrProxies(): string[] {
  const raw = process.env.BANSOS_PROXY_EGRESS_UR ?? "";
  return raw
    .split(/[\s,]+/)
    .map((s) => s.trim())
    .filter((s) => /^https?:\/\//.test(s));
}

/**
 * Free proxies, refreshed by a harvest script into a FILE rather than the unit env.
 *
 * Separate from BANSOS_PROXY_EGRESS on purpose: the paid list is stable and set once,
 * while a free list churns every few hours (measured 2026-11-20: of 5 survivors from a
 * 4-stage audit, 2 were dead two hours later). Editing a systemd unit for that would be
 * absurd, and a daemon restart to pick up a proxy would drop in-flight requests.
 *
 * Re-read when the file's mtime changes, so a refresh lands without a restart.
 */
// Resolved per call (see freeProxyFile): the default follows BANSOS_DIR so an isolated
// state directory - a test, a doctor probe - does not inherit the LIVE free pool. Without
// that, a test that stubs the fleet gets its request served by a real harvested exit and
// then asserts on "the relay must receive exactly one request", which is what happened
// when the free tier moved ahead of the walk.
let _freeCache: { mtime: number; list: string[] } = { mtime: 0, list: [] };

/**
 * Resolved per call, not at import.
 *
 * A module-level constant would freeze whatever the environment said when the module was
 * first loaded, which makes the free tier impossible to isolate in tests and impossible
 * to retarget without a restart. Cheap either way: the stat below dominates.
 */
function freeProxyFile(): string {
  if (process.env.BANSOS_FREE_PROXY_FILE) return process.env.BANSOS_FREE_PROXY_FILE;
  const dir = process.env.BANSOS_DIR || path.join(os.homedir(), ".bansos");
  return path.join(dir, "free-proxies.txt");
}

function freeProxies(): string[] {
  const file = freeProxyFile();
  try {
    const st = fs.statSync(file);
    if (st.mtimeMs === _freeCache.mtime) return _freeCache.list;
    const list = fs
      .readFileSync(file, "utf8")
      .split(/[\s,]+/)
      .map((s) => s.trim())
      .filter((s) => /^\d{1,3}(\.\d{1,3}){3}:\d{2,5}$/.test(s))
      .map((hp) => (hp.startsWith("http") ? hp : `http://${hp}`));
    _freeCache = { mtime: st.mtimeMs, list };
    return list;
  } catch {
    // No file is the normal state: the lane must work with no free pool at all.
    _freeCache = { mtime: 0, list: [] };
    return [];
  }
}

/**
 * The whole pool: FREE tier first, paid exits LAST.
 *
 * The paid pool is the last resort before this machine's own address. That is a policy
 * choice with a measured cost, so it is worth stating plainly:
 *
 *   - Reversed, the paid pool (measured 10/10 ok, p50 5.5s) absorbs traffic first and the
 *     free tier is decorative.
 *   - As ordered here, a free exit that answers costs nothing, and the paid exits are only
 *     spent once the free tier has nothing to give - so the paid pool's real job becomes
 *     the backstop it is metered for, not the workhorse.
 *
 * The trade is latency and reliability on the free tier (75% when spaced, p50 ~5.6s) in
 * exchange for not paying for requests a free exit would have carried. Every exit still
 * shares ONE clock, so this changes WHO is asked, never how long the request may take.
 */
export function allProxies(): string[] {
  const free = freeProxies();
  const out: string[] = [];
  for (const f of free) if (!out.includes(f)) out.push(f);
  // URnetwork sits between the harvested list and the paid pool: it is a free-plan
  // vendor whose exits answer (kilo 3.7-4.1s, measured 2026-11-22) but whose hosted
  // proxies are capped at 5, so it is a rung of its own, not part of either list.
  for (const p of configuredUrProxies()) if (!out.includes(p)) out.push(p);
  for (const p of configuredProxies()) if (!out.includes(p)) out.push(p);
  return out;
}

/** Is this exit from the free list? Its penalties have a different shape. */
export function isFreeProxy(url: string): boolean {
  const paid = configuredProxies();
  const ur = configuredUrProxies();
  return !paid.includes(url) && !ur.includes(url) && freeProxies().includes(url);
}

/** Is this exit from the URnetwork list (its own rung, ahead of the paid pool)? */
export function isUrProxy(url: string): boolean {
  return configuredUrProxies().includes(url);
}

export function urProxyCount(): number {
  return configuredUrProxies().length;
}

export function freeProxyCount(): number {
  return freeProxies().length;
}

export function proxyEgressConfigured(): boolean {
  return allProxies().length > 0;
}

/**
 * How long a proxy that failed is skipped.
 *
 * Measured: a residential exit that 429s recovers within minutes, so this is short
 * enough to win the capacity back and long enough that a burst does not retry the
 * same dead exit on every request.
 */
const PROXY_PENALTY_MS = 60_000;

/**
 * How long a FREE proxy rests after a refusal.
 *
 * Measured 2026-11-20 on a stable free exit probed every 5s:
 *   429 429 200 200 200 200 200 000 429 429 200 200      7/12
 * i.e. 429 -> recover ~10s -> ~5 serves -> spent again. So the paid pool's 60s penalty
 * would write off a free exit that is about to work, eight ninths of the time. 12s sits
 * just past the measured recovery, which is what turns a burst budget into usable
 * capacity. A transport failure still earns the full paid penalty: that exit is broken,
 * not resting.
 */
const FREE_PROXY_PENALTY_MS = 12_000;

/**
 * How long a PAID proxy rests when our slice ran out before it answered.
 *
 * Shorter than the refusal penalty, on purpose: a timeout says "did not finish in the
 * time we allowed", which for a 3.5-4.4s-TTFB paid exit is mostly our own arithmetic
 * (the tail funds 7.5s, so a paid exit only times out when the upstream itself stalls).
 * A refusal is the exit's bucket speaking and deserves the full minute.
 */
const PROXY_TIMEOUT_PENALTY_MS = 15_000;

/** Consecutive failures before a proxy is dropped from the rotation entirely. */
const PROXY_MAX_FAILURES = 3;

interface ProxyHealth {
  failures: number;
  until: number;
  lastOkAt: number;
  /**
   * Refusals per (target, model) row.
   *
   * The upstream counts a quota bucket per (egress address, deployment, model), so an exit
   * that answered 429 for one model is still a candidate for every OTHER model on the same
   * gateway. Measured on this install: several kilo models answer 200 while another answers
   * 429 through the same address at the same second. Benching the exit globally for 60s
   * therefore threw away capacity that was there - the same mistake the relay walk already
   * avoids with `penaltyKey(url, target, model)`.
   *
   * Only refusals are scoped. A transport failure or a timeout says something about the
   * EXIT (dead, or too slow for our slice), not about a model's quota.
   */
  rows: Map<string, number>;
}

/** Key for one (deployment, model) row of an exit's refusals. */
function rowKey(origin: string, model?: string): string {
  return `${origin}|${model ?? ""}`;
}

const _health = new Map<string, ProxyHealth>();

function healthOf(url: string): ProxyHealth {
  let h = _health.get(url);
  if (!h) {
    h = { failures: 0, until: 0, lastOkAt: 0, rows: new Map() };
    _health.set(url, h);
  }
  return h;
}

export interface ProxyScope {
  origin: string;
  model?: string;
}

/** Proxies that are configured and not penalised for this row. */
export function liveProxies(now = Date.now(), scope?: ProxyScope): string[] {
  const key = scope ? rowKey(scope.origin, scope.model) : "";
  return allProxies().filter((url) => {
    const h = healthOf(url);
    if (h.failures >= PROXY_MAX_FAILURES || h.until > now) return false;
    if (key && (h.rows.get(key) ?? 0) > now) return false;
    return true;
  });
}

/** A proxy answered successfully: clear this row's penalty (and any global one). */
export function noteProxyServed(url: string, at = Date.now(), scope?: ProxyScope): void {
  const h = healthOf(url);
  h.failures = 0;
  h.until = 0;
  h.lastOkAt = at;
  if (scope) h.rows.delete(rowKey(scope.origin, scope.model));
}

/**
 * A proxy failed.
 *
 * Three outcomes, not two:
 *
 * - A refusal (429/402) is a statement about that exit's quota, not about the proxy
 *   being broken, so it earns a short penalty and no failure strike.
 * - A transport failure means the proxy itself is dead and counts toward the drop
 *   threshold.
 * - A TIMEOUT means our own slice ran out first. A harvested free exit answers in
 *   6.5-11.2s TTFB (measured 2026-11-21) while the tail funds it 7.5s, so "too slow to
 *   finish in the time we allowed" is the COMMON case, not evidence of a broken exit.
 *   It earns the transient penalty and no strike, matching how the relay walk already
 *   scores a `timedOut` transport failure. Without this, three slow turns permanently
 *   dropped a working exit for being slow rather than broken.
 */
export function noteProxyFailed(
  url: string,
  kind: "refusal" | "transport" | "timeout",
  scope?: ProxyScope,
): void {
  const h = healthOf(url);
  if (kind === "refusal") {
    // A free exit recovers in ~10s, a paid one in minutes. Resting it for the paid
    // duration would bench a working address, which is why these differ.
    const until = Date.now() + (isFreeProxy(url) ? FREE_PROXY_PENALTY_MS : PROXY_PENALTY_MS);
    // Scoped to the row when the caller knows it: the refusal is that model's quota
    // speaking, not the exit's. Without a scope it stays the old global bench.
    if (scope) h.rows.set(rowKey(scope.origin, scope.model), until);
    else h.until = until;
    return;
  }
  if (kind === "timeout") {
    // Short rest so the next request does not retry the same slow exit, but no strike:
    // the exit may well be healthy, it just could not finish inside our slice.
    h.until = Date.now() + (isFreeProxy(url) ? FREE_PROXY_PENALTY_MS : PROXY_TIMEOUT_PENALTY_MS);
    return;
  }
  h.failures += 1;
  h.until = Date.now() + PROXY_PENALTY_MS;
}

/**
 * The exit accepted nothing at all: it never reached the upstream.
 *
 * This is the case the plain `timeout` kind cannot express, and it matters because a
 * harvested list always contains black holes. Measured 2026-11-21 on the four exits in
 * `~/.bansos/free-proxies.txt`: three answered a real kilo turn in 1.9-5.6s, and one
 * (129.151.130.247:1111) accepted the CONNECT and then produced NOTHING - 30s twice,
 * zero bytes. The refresher had verified it hours earlier, which is normal churn.
 *
 * Scoring that as a slow-but-working exit is a trap: `timeout` deliberately carries no
 * strike, so a black hole would rest 12s and come back forever, spending a full slice
 * on every rotation and never being retired. A failed CONNECT is evidence about the
 * EXIT (it is dead), not about our clock, so it earns a strike exactly like a transport
 * failure - while a genuinely slow exit still gets the no-strike timeout.
 */
export function noteProxyUnreachable(url: string): void {
  noteProxyFailed(url, "transport");
}

/**
 * Which proxy to try next.
 *
 * LEAST recently served, not most. The first version did the opposite and it was
 * wrong in a way only a live burst exposed: every request went back to the exit that
 * had just answered, so that one exit drained while the other five sat idle. Measured
 * with a 6-exit pool: 5 of 12 requests served, the rest 429.
 *
 * Each exit carries its OWN bucket on a per-address gateway, so spreading the load is
 * what turns N exits into N buckets. An exit that has never served sorts first, which
 * also means a freshly configured pool is walked in list order once.
 */
export function pickProxy(): string | null {
  // Delegates to pickProxies so there is exactly ONE ordering rule. Two independent
  // implementations drifted once already (the free tier would have sorted first here).
  return pickProxies(1)[0] ?? null;
}

/**
 * The exits to try, in the order `pickProxy` would choose them.
 *
 * One exit is not a pool. `proxyAttempt` used to ask `pickProxy` for a single exit
 * and stop there, so a single hung exit consumed the whole pre-walk budget and the
 * other five were never asked - measured 2026-11-20 18:18 on kilo: an 8005ms 429
 * where one exit had hung and the pool had room. The docstring promised "a refusal
 * moves to a DIFFERENT exit"; this is what makes that true.
 *
 * Ordering is FREE-FIRST, then least-recently-served within each tier.
 *
 * The paid pool is the backstop before the house IP, so a free exit that can answer must
 * be asked before a metered one. Least-recently-served inside a tier is what spreads load
 * across exits and turns N exits into N buckets; it must never reorder ACROSS tiers, or a
 * never-served free exit (lastOkAt 0) would outrank a paid exit that just worked - true
 * here by luck, false the moment the tiers are reversed.
 */
export function pickProxies(limit = 3, scope?: ProxyScope): string[] {
  const live = liveProxies(Date.now(), scope);
  if (!live.length) return [];
  return live
    .map((url) => ({ url, at: healthOf(url).lastOkAt, free: isFreeProxy(url) }))
    .sort((a, b) => (a.free === b.free ? a.at - b.at : a.free ? -1 : 1))
    .slice(0, Math.max(1, limit))
    .map((e) => e.url);
}

/** Test/ops hooks. */
export function resetProxyEgress(): void {
  _health.clear();
}

export function proxyHealthSnapshot(): Array<{ url: string; failures: number; until: number; free: boolean }> {
  return allProxies().map((url) => {
    const h = healthOf(url);
    return { url, failures: h.failures, until: h.until, free: isFreeProxy(url) };
  });
}

/**
 * Reachability of the proxy pool, cached the same way WARP's is.
 *
 * A TCP-level probe would need a socket; the cheapest honest check is an actual
 * proxied request to a tiny endpoint, and that is also the only one that proves the
 * proxy can reach the public internet (a listening port is not the same thing -
 * measured: `164.92.105.30:1080` accepted connections and then hung for 5s on every
 * request).
 */
const AVAILABLE_TTL_MS = 60_000;
const AVAILABLE_NEGATIVE_TTL_MS = 5_000;
let _available: { ok: boolean; until: number } | null = null;

export async function proxyEgressAvailable(): Promise<boolean> {
  const url = pickProxy();
  if (!url) return false;
  const now = Date.now();
  if (_available && _available.until > now) return _available.ok;
  const ok = await probe(url);
  _available = { ok, until: now + (ok ? AVAILABLE_TTL_MS : AVAILABLE_NEGATIVE_TTL_MS) };
  return ok;
}

export function resetProxyEgressCache(): void {
  _available = null;
  // The free-tier file cache is environment-derived too, so a test (or a retarget) that
  // changes BANSOS_FREE_PROXY_FILE must not keep serving the old list.
  _freeCache = { mtime: 0, list: [] };
}

async function probe(url: string): Promise<boolean> {
  try {
    const res = await fetch("https://api.ipify.org", {
      proxy: url,
      signal: AbortSignal.timeout(8_000),
    } as RequestInit & { proxy: string });
    await res.text().catch(() => "");
    return res.ok;
  } catch {
    return false;
  }
}
