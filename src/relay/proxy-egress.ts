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

 The pool therefore stays opt-in via BANSOS_PROXY_EGRESS and no harvest output is wired
 into the daemon - the reason is burst depth, not reachability.
 */
import { spawn } from "node:child_process";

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

export function proxyEgressConfigured(): boolean {
  return configuredProxies().length > 0;
}

/**
 * How long a proxy that failed is skipped.
 *
 * Measured: a residential exit that 429s recovers within minutes, so this is short
 * enough to win the capacity back and long enough that a burst does not retry the
 * same dead exit on every request.
 */
const PROXY_PENALTY_MS = 60_000;

/** Consecutive failures before a proxy is dropped from the rotation entirely. */
const PROXY_MAX_FAILURES = 3;

interface ProxyHealth {
  failures: number;
  until: number;
  lastOkAt: number;
}

const _health = new Map<string, ProxyHealth>();

function healthOf(url: string): ProxyHealth {
  let h = _health.get(url);
  if (!h) {
    h = { failures: 0, until: 0, lastOkAt: 0 };
    _health.set(url, h);
  }
  return h;
}

/** Proxies that are configured and not currently penalised. */
export function liveProxies(now = Date.now()): string[] {
  return configuredProxies().filter((url) => {
    const h = healthOf(url);
    return h.failures < PROXY_MAX_FAILURES && h.until <= now;
  });
}

/** A proxy answered successfully: clear its penalty and remember when. */
export function noteProxyServed(url: string, at = Date.now()): void {
  const h = healthOf(url);
  h.failures = 0;
  h.until = 0;
  h.lastOkAt = at;
}

/**
 * A proxy failed.
 *
 * A refusal (429/402) is a statement about that exit's quota, not about the proxy
 * being broken, so it earns a short penalty and no failure strike. A transport
 * failure means the proxy itself is dead and counts toward the drop threshold.
 */
export function noteProxyFailed(url: string, kind: "refusal" | "transport"): void {
  const h = healthOf(url);
  if (kind === "refusal") {
    h.until = Date.now() + PROXY_PENALTY_MS;
    return;
  }
  h.failures += 1;
  h.until = Date.now() + PROXY_PENALTY_MS;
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
  const live = liveProxies();
  if (!live.length) return null;
  let best: string | null = null;
  let bestAt = Number.POSITIVE_INFINITY;
  for (const url of live) {
    const at = healthOf(url).lastOkAt;
    if (at < bestAt) {
      bestAt = at;
      best = url;
    }
  }
  return best;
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
 * Ordering is the same least-recently-served rule, so the spread that turns N exits
 * into N buckets is preserved.
 */
export function pickProxies(limit = 3): string[] {
  const live = liveProxies();
  if (!live.length) return [];
  return live
    .map((url) => ({ url, at: healthOf(url).lastOkAt }))
    .sort((a, b) => a.at - b.at)
    .slice(0, Math.max(1, limit))
    .map((e) => e.url);
}

/** Test/ops hooks. */
export function resetProxyEgress(): void {
  _health.clear();
}

export function proxyHealthSnapshot(): Array<{ url: string; failures: number; until: number }> {
  return configuredProxies().map((url) => {
    const h = healthOf(url);
    return { url, failures: h.failures, until: h.until };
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
