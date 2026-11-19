/**
 * WARP egress: a second client identity for gateways that meter per egress IP.
 *
 * Measured on this host 2026-11-19 (kilo, `baidu/ernie-5.5-flash-preview:free`):
 *
 *   - The house IP served 7.2M tokens before answering 429
 *     (`PROMOTION_MODEL_LIMIT_REACHED`).
 *   - In the SAME SECOND the WARP IP answered 200. The bucket is keyed on the
 *     egress IP, not on the host or the account.
 *   - WARP itself does NOT rotate: 5 sequential connections presented one IP, and
 *     disconnect/connect presented the same IP again.
 *   - `registration delete` + `registration new` DOES produce a new IP, in ~9s
 *     (104.28.215.130 -> 104.28.247.131), and the new IP started with its own kilo
 *     quota while the house IP was still 429.
 *
 * So rotating WARP registration is a real capacity lever for a per-IP gateway.
 * It is deliberately NOT wired to zen: zen's free pool is global across every host
 * and IP (measured: 5 different hosts, retry-after 74168-74173s, all pointing at
 * 00:00 UTC), so hopping there buys nothing.
 *
 * This module owns the mechanics only: is WARP usable, does the current IP still
 * have room, and rotate when it does not. It never decides policy - the caller
 * (egress.ts) decides when a WARP attempt is worth spending.
 */
import { spawn } from "node:child_process";

/**
 * Rotation logging.
 *
 * A rotation is the only action in this module that changes state outside the
 * process, and it was silent: if `registration new` kept landing on the same IP, or
 * if the tunnel took the full 8 tries, there was no trace to diagnose it from. Now
 * every rotation prints one line to stderr, which the daemon captures in
 * ~/.bansos/logs/bansosd.log.
 */
function rotationLog(msg: string): void {
  try {
    process.stderr.write(`[bansosd] warp: ${msg}\n`);
  } catch {
    /* stderr gone: never let logging break a request */
  }
}

/** Where the WARP client exposes its local HTTP proxy (Mode: WarpProxy). */
export const WARP_PROXY_URL = process.env.BANSOS_WARP_PROXY ?? "http://127.0.0.1:40000";

/**
 * Is WARP egress available at all?
 *
 * `BANSOS_WARP_EGRESS=0` disables it outright; the default is "use it when the
 * proxy answers". The probe is cached because it is called on every request and a
 * TCP connect per call would be a tax on the happy path.
 */
const AVAILABLE_TTL_MS = 60_000;
// A NEGATIVE answer is cached for much less time than a positive one.
//
// WARP is a local daemon that can be down at boot and up a second later, and the
// bansos daemon starts with it. Caching "unavailable" for a full minute meant the
// whole warp-first order silently did nothing for the first minute of every boot -
// and because a negative was cached on the FIRST call, that one early miss decided
// it (observed 2026-11-19: 15 requests all served by relays, zero WARP attempts).
const AVAILABLE_NEGATIVE_TTL_MS = 5_000;
let _available: { ok: boolean; until: number } | null = null;

export async function warpAvailable(): Promise<boolean> {
  if (process.env.BANSOS_WARP_EGRESS === "0") return false;
  const now = Date.now();
  if (_available && _available.until > now) return _available.ok;
  const ok = await probeProxy();
  _available = { ok, until: now + (ok ? AVAILABLE_TTL_MS : AVAILABLE_NEGATIVE_TTL_MS) };
  return ok;
}

/** Reset the cached availability (tests, and after a rotation). */
export function resetWarpCache(): void {
  _available = null;
}

async function probeProxy(): Promise<boolean> {
  // A CONNECT to the proxy port is enough: it answers before any TLS happens.
  try {
    const res = await fetch("https://api.ipify.org", {
      proxy: WARP_PROXY_URL,
      signal: AbortSignal.timeout(8_000),
    } as RequestInit & { proxy: string });
    await res.text().catch(() => "");
    return res.ok;
  } catch {
    return false;
  }
}

/** The egress IP the WARP proxy presents right now, or null. */
export async function warpEgressIp(): Promise<string | null> {
  try {
    const res = await fetch("https://api.ipify.org", {
      proxy: WARP_PROXY_URL,
      signal: AbortSignal.timeout(10_000),
    } as RequestInit & { proxy: string });
    const ip = (await res.text()).trim();
    return /^\d+\.\d+\.\d+\.\d+$/.test(ip) ? ip : null;
  } catch {
    return null;
  }
}

/**
 * Give WARP a new identity.
 *
 * Only a fresh REGISTRATION changes the egress IP (measured: disconnect/connect
 * keeps it), and that is the whole point of rotating: a new IP is a new bucket on
 * a per-IP gateway. Costs ~9s, so the caller must treat it as a rare repair, never
 * as a per-request step.
 */
export async function rotateWarpIdentity(): Promise<{ ok: boolean; ip?: string; ms: number }> {
  const t0 = Date.now();
  const run = (args: string[], timeoutMs: number): Promise<boolean> =>
    new Promise((resolve) => {
      const child = spawn("warp-cli", ["--accept-tos", ...args], {
        stdio: "ignore",
        timeout: timeoutMs,
      });
      child.on("exit", (code) => resolve(code === 0));
      child.on("error", () => resolve(false));
    });

  // Record the old address: a "rotation" that hands back the SAME IP is not a
  // rotation, and reporting success would hide that the caller still has no room.
  // Measured 2026-11-19: disconnect/connect keeps the IP, and occasionally a fresh
  // registration lands on the same one.
  const before = await warpEgressIp();

  const removed = await run(["registration", "delete"], 30_000);
  if (!removed) {
    rotationLog(`registration delete failed (was ${before ?? "unknown"})`);
    return { ok: false, ms: Date.now() - t0 };
  }
  if (!(await run(["registration", "new"], 60_000))) {
    rotationLog(`registration new failed (was ${before ?? "unknown"})`);
    return { ok: false, ms: Date.now() - t0 };
  }
  await run(["connect"], 30_000);

  // Poll for the new address, on a CLOCK rather than a fixed number of attempts.
  //
  // Two earlier versions both overshot because they counted iterations. A full 2s sleep
  // quantised every rotation to 2s steps (16s worst case, blowing the 8s walk deadline).
  // Shortening the sleep to 250ms did not fix it either, because each `warpEgressIp()`
  // call costs ~1s of its own - measured 2026-11-19, 1.29s per iteration - so 32
  // iterations was a 41s worst case and a real rotation still took 6.4s.
  //
  // Poll until a deadline instead: cheap when the tunnel is already up, and bounded
  // regardless of how slow one lookup is.
  //
  // How long to wait for the tunnel to come back, measured rather than guessed.
  //
  //   ~6.2s  a successful rotation, end to end (delete 2.1 + new 1.4 + tunnel 2.7)
  //   ~7.0s  the tunnel answering, measured by polling every 250ms from the code path
  //   ~8.0s  `warp-cli status` finally reporting Connected (manual run)
  //   ~9.9s  one attempt that failed with a 6s budget and a second at 20s, both taken
  //          immediately after another rotation (see the cooldown note below)
  //
  // So the ceiling has to sit above the observed worst case, not on it. 30s is used
  // because rotation runs in the BACKGROUND (60s cooldown, never inline with a request):
  // a longer wait costs nothing to a caller, whereas a premature "failed" leaves the
  // caller on a spent IP until the next cooldown tick.
  //
  // The 20s attempts that failed were NOT the tunnel being broken: `warp-cli status`
  // was Connected and the proxy answered within 1.75s right after. They were back-to-back
  // rotations inside the cooldown, where Cloudflare's own registration path slows down -
  // which is exactly why the cooldown exists and why this budget must be generous.
  //
  // Note the earlier bug this replaces: a 6s budget expired before the address was ever
  // observable, and the failure was reported as "SAME ip" - wrong twice over, because it
  // was not the same address, it was NO answer yet.
  const POLL_BUDGET_MS = 30_000;
  const pollUntil = Date.now() + POLL_BUDGET_MS;
  let sawNoAddress = false;
  while (Date.now() < pollUntil) {
    const ip = await warpEgressIp();
    if (!ip) {
      sawNoAddress = true;
    } else if (!before || ip !== before) {
      resetWarpCache();
      rotationLog(`rotated ${before ?? "?"} -> ${ip} in ${Date.now() - t0}ms`);
      return { ok: true, ip, ms: Date.now() - t0 };
    }
    // Same address so far (or no answer yet): wait a moment, never past the budget.
    const left = pollUntil - Date.now();
    if (left > 0) await new Promise((r) => setTimeout(r, Math.min(250, left)));
  }
  resetWarpCache();
  // A new registration that produced the same IP is a FAILED rotation, not a silent
  // success: the caller must know its bucket did not change.
  //
  // Report WHICH failure it was. "tunnel never came back" and "came back on the same
  // address" need different responses - the first is a WARP problem, the second is a
  // small Cloudflare address pool - and collapsing them into one message is how the
  // 6s-vs-12s bug above stayed hidden.
  rotationLog(
    sawNoAddress
      ? `tunnel never answered within ${POLL_BUDGET_MS}ms (was ${before ?? "?"})`
      : before
        ? `rotation produced the SAME ip ${before} - bucket unchanged`
        : "rotation never produced an egress ip",
  );
  return { ok: false, ip: before ?? undefined, ms: Date.now() - t0 };
}

/**
 * Rotations are rate-limited: each one costs ~3.4s of `warp-cli` work and a new
 * registration with Cloudflare. One per minute is far more than a session needs
 * (an IP carries ~7M tokens) while keeping a 429 storm from hammering the client.
 *
 * But the cooldown is not the real limit here. Measured 2026-11-19: three consecutive
 * registrations on this host handed back only THREE distinct addresses
 * (104.28.215.129, .130, .247.129) - and a fourth returned to a previous one. Cloudflare
 * draws from a small per-region pool, so "rotate" often means "come back to the same
 * address", which cannot help a per-IP bucket.
 *
 * That is why the rotation refuses a same-IP result (see `rotateWarpIdentity`) and logs
 * the pool-wide verdict: when the pool is dry, rotation is not the answer and waiting
 * for the window to reopen is. Rotating repeatedly would spend 3.4s each for nothing.
 */
const ROTATE_COOLDOWN_MS = 60_000;

/**
 * Where the WARP identity sits in the fallback order for a per-IP gateway.
 *
 * Measured 2026-11-19 on this host, against kilo with the Vercel bucket spent:
 *
 *   identity      probe (small)   real turn (~227k tok)
 *   WARP              1.72s             7.20s
 *   netlify           2.90s            16.43s
 *   worker            2.79s             9.49s
 *   clody             3.63s            20.77s
 *   abasthan          3.88s             7.64s
 *
 * So WARP is both the fastest identity and the only one that costs no Vercel FOT.
 * `warp-first` therefore puts it ahead of the fleet, and the fleet becomes the
 * fallback instead of the default. `relay-first` restores the old behaviour.
 *
 * Default is `warp-first`: it is measured cheaper on both axes, and the fleet is
 * still there when WARP's own quota runs out.
 */
export type EgressOrder = "warp-first" | "relay-first";

/**
 * WARP answers fast when healthy and 10-21s when the tunnel is degraded (measured
 * 2026-11-19 over five consecutive requests: 21.2s, 14.1s, 11.0s, 1.8s, 5.1s - while
 * the house IP stayed at 1.7-3.2s throughout). So "warp-first" is only correct while
 * WARP is actually fast; on a degraded tunnel it adds seconds to every turn.
 *
 * This records the last measured WARP latency and lets the caller demote WARP below the
 * relay fleet for a while after a slow answer. Slow and still-working is NOT the same as
 * down: the identity still serves (so it must not be disabled), it just must not be
 * paid for first.
 */
let _warpSlowUntil = 0;
const WARP_SLOW_THRESHOLD_MS = 6_000;
const WARP_SLOW_COOLDOWN_MS = 120_000;

/** Note how long WARP took to answer; a slow answer demotes it for two minutes. */
export function noteWarpLatency(ms: number): void {
  if (ms >= WARP_SLOW_THRESHOLD_MS) _warpSlowUntil = Date.now() + WARP_SLOW_COOLDOWN_MS;
}

/** Is WARP currently too slow to pay for first? Internal: `egressOrder` is the API. */
function warpIsSlow(): boolean {
  return Date.now() < _warpSlowUntil;
}

export function egressOrder(): EgressOrder {
  // Read the env at CALL time, never cached: a test harness sets it per test, and a
  // cached value would freeze whatever the process started with.
  const configured = process.env.BANSOS_EGRESS_ORDER === "relay-first" ? "relay-first" : "warp-first";
  // A measured-slow WARP is demoted to the post-walk fallback, where it costs nothing
  // when the fleet can serve and is still available when it cannot.
  if (configured === "warp-first" && warpIsSlow()) return "relay-first";
  return configured;
}
let _lastRotate = 0;
let _rotating = false;

/**
 * Consecutive 429s from WARP before rotating, and how recently they must have
 * happened.
 *
 * A single spent answer is NOT a reason to burn a registration. Measured 2026-11-19
 * on this host: after draining the WARP IP to 429, it answered 200 again **6 seconds
 * later** without any rotation. kilo's per-IP window for this model is short, so a
 * 429 means "not this second", not "not this IP".
 *
 * Rotation exists for the other case: the IP stays spent across many turns, which is
 * what a long session or a much bigger daily budget would produce. Requiring
 * REPEATED evidence separates the two, and it means the common case (a brief refill)
 * never pays a 9s re-registration.
 */
const ROTATE_AFTER_STRIKES = 3;
const ROTATE_STRIKE_WINDOW_MS = 120_000;
let _strikes = 0;
let _strikeWindowStart = 0;

/**
 * kilo stacks TWO limits, measured 2026-11-19 by watching the house IP and the WARP
 * identity side by side for 20 rounds (3s apart):
 *
 *   round  8: house 429, WARP 429   <- pool-wide transient
 *   round  9: house 200, WARP 429   <- WARP's OWN allowance
 *   round 17: house 429, WARP 429   <- pool-wide again
 *   round 18: house 429, WARP 429   <- pool-wide again
 *
 * So a WARP 429 can mean either "this IP is spent" (rotation helps) or "the whole
 * pool is throttled" (rotation is pointless - a fresh IP was measured answering 429
 * when the pool was closed). Distinguishing them is the difference between useful
 * rotation and burning a registration for nothing.
 *
 * The distinguishing evidence is the OTHER identity: if the house IP (or a relay)
 * still answers 200 while WARP refuses, the limit is per-IP and a new IP can escape
 * it. If everything refuses at once, no rotation can help.
 *
 * `_lastOtherOkAt` is stamped whenever any other identity serves the same origin, so
 * the rotation decision can require that evidence to be RECENT.
 */
let _lastOtherOkAt = 0;
const OTHER_OK_WINDOW_MS = 30_000;

/** Called when an identity other than WARP served this origin successfully. */
export function noteNonWarpServed(): void {
  _lastOtherOkAt = Date.now();
}

/** Was another identity healthy recently? Only then can a new IP escape the limit. */
export function otherIdentityHealthy(): boolean {
  return Date.now() - _lastOtherOkAt <= OTHER_OK_WINDOW_MS;
}

/**
 * Rotate in the BACKGROUND, so no caller pays for it.
 *
 * Rotation costs ~9s (delete registration -> register -> reconnect -> verify). Doing
 * that inside the request path means the person waiting for an answer eats all of
 * it, and they were already going to be served by a relay on the next line. Measured
 * 2026-11-19: a spent WARP IP turned a 1.5s turn into a 9s one, with the relay
 * sitting right there.
 *
 * So the request that discovers the spent IP does NOT rotate: it falls through to
 * the relay (fast), and this kicks off the rotation behind it. By the time the next
 * turn arrives the fresh IP is usually ready, and if it is not, that turn also goes
 * to a relay - still fast. Nobody ever waits for `warp-cli`.
 *
 * Returns immediately. Failures are silent by design: a rotation that cannot happen
 * is not something the caller can act on, and the relay path already answered them.
 */
export function rotateWarpInBackground(): void {
  if (process.env.BANSOS_WARP_EGRESS === "0") return;
  if (_rotating) return; // one at a time; a queue would only delay the next turn
  const now = Date.now();
  if (now - _strikeWindowStart > ROTATE_STRIKE_WINDOW_MS) {
    _strikeWindowStart = now;
    _strikes = 0;
  }
  _strikes += 1;
  // One spent second is not a spent IP: see ROTATE_AFTER_STRIKES.
  if (_strikes < ROTATE_AFTER_STRIKES) return;
  // And a pool-wide throttle is not a spent IP either: if no other identity has
  // served this origin recently, a fresh WARP IP was measured answering 429 too, so
  // rotating would spend a registration and change nothing.
  if (!otherIdentityHealthy()) {
    rotationLog(
      `skipped: pool-wide window (strikes=${_strikes}, no other identity served this origin in ${OTHER_OK_WINDOW_MS / 1000}s)`,
    );
    _strikes = 0;
    return;
  }
  // Consume the strikes only when they actually cause a rotation.
  //
  // Clearing them before the cooldown check threw the evidence away: refusals that
  // arrived during a cooldown reset the counter, so the next legitimate window started
  // from zero and needed three more strikes before it could act. A rotation is
  // rate-limited by ROTATE_COOLDOWN_MS already; strikes are the EVIDENCE, and evidence
  // should survive a wait it cannot use.
  if (now - _lastRotate < ROTATE_COOLDOWN_MS) return;
  _strikes = 0;
  _lastRotate = Date.now();
  _rotating = true;
  // The proxy is DOWN for the whole rotation (delete -> new -> connect -> tunnel).
  // Drop the availability cache so callers stop asking a proxy that cannot answer:
  // a refused connection returns in 0ms, so the latency cost is small, but reporting
  // the truth is what keeps `egressOrder` from counting WARP as an identity it tried.
  resetWarpCache();
  void (async () => {
    try {
      await rotateWarpIdentity();
    } catch {
      /* the relay path already served the caller */
    } finally {
      _rotating = false;
      // The tunnel is back (or the attempt gave up): either way the cached
      // availability describes the OLD address, so drop it.
      resetWarpCache();
    }
  })();
}

/** Is a background rotation running right now? */
export function warpRotating(): boolean {
  return _rotating;
}

/** Test/ops hook. */
export function resetWarpRotateClock(): void {
  _lastRotate = 0;
  _rotating = false;
  _strikes = 0;
  _strikeWindowStart = 0;
  _lastOtherOkAt = 0;
}

/** How many consecutive spend-strikes have accumulated (test/ops hook). */
export function warpStrikes(): number {
  return _strikes;
}

/** Is a rotation currently running? (test/ops hook) */
export function isRotatingForTest(): boolean {
  return _rotating;
}

/** The cached availability answer, without probing (test/ops hook). */
export function warpAvailableCached(): boolean | null {
  return _available ? _available.ok : null;
}

/**
 * WARP answered. Clear the strikes: the evidence that mattered was "this IP stays
 * spent", and it just stopped being true. Without this a long session with one bad
 * minute would rotate on strikes collected hours apart.
 */
export function noteWarpServed(): void {
  _strikes = 0;
  _strikeWindowStart = 0;
}