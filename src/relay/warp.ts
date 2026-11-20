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
 * Corrected 2026-11-20: this tunnel is in PROXY mode and carries a real IPv6 /64 that
 * rotates on EVERY registration (5/5 distinct, measured), while the IPv4 above is the
 * part that stays put. Both families are read now - see `WarpEgress` - but the
 * capacity verdict is unchanged, because kilo publishes no AAAA records and zen's
 * bucket is global.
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

/**
 * `proxy:` is a BUN extension to fetch; Node's undici ignores it SILENTLY.
 *
 * Measured 2026-11-20 on this host, same code, same tunnel up:
 *
 *   bun  -> v4 104.28.215.130 /64 2a09:bac5:d667:16dc   (through WARP)
 *   node -> v4 45.249.224.235  (the HOUSE IP; the option was dropped)
 *
 * So every probe here returns the house address when the module runs under Node -
 * no error, just a plausible-looking wrong answer. The daemon runs under bun
 * (`ExecStart=.../bun .../bansos start`), which is the only reason this works in
 * production. When debugging a "WARP shows the house IP" report, check the runtime
 * before suspecting the tunnel.
 */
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
  //
  // Probed through the family-aware reader rather than one fixed host, because a
  // tunnel that only carries IPv6 answers `api.ipify.org` (A records only) with
  // nothing and used to be reported as "WARP unavailable" while it was up.
  //
  // SHORT-CIRCUIT on the first family that answers, rather than waiting for both.
  // Availability needs ONE working family, so waiting for the slower one is pure
  // latency on the request path: measured 2026-11-20, IPv4 answered in 544ms and the
  // /64 lookup in 864ms, so `Promise.all` made every cache-miss cost 864ms when 544ms
  // already proved the tunnel was up. The full identity is only needed when rotating,
  // which reads both families itself.
  return new Promise<boolean>((resolve) => {
    let pending = 2;
    let settled = false;
    const done = (ok: boolean): void => {
      if (settled) return;
      if (ok) {
        settled = true;
        resolve(true);
        return;
      }
      if (--pending === 0) {
        settled = true;
        resolve(false);
      }
    };
    void probeOne(EGRESS_V4_URL).then(done, () => done(false));
    void probeOne(EGRESS_V6_URL).then(done, () => done(false));
  });
}

/** Did one egress echo answer? Shape-agnostic: any body from a live tunnel counts. */
async function probeOne(url: string): Promise<boolean> {
  try {
    const res = await fetch(url, {
      proxy: WARP_PROXY_URL,
      signal: AbortSignal.timeout(8_000),
    } as RequestInit & { proxy: string });
    await res.text().catch(() => "");
    return res.ok;
  } catch {
    return false;
  }
}

/**
 * A WARP egress identity, per address family.
 *
 * `v4` is the full IPv4 the tunnel presents. `v6` is the first four hextets of the
 * IPv6 address - the /64 block - not the full address.
 *
 * Measured 2026-11-20 on this host (WARP in proxy mode, `warp-cli settings` ->
 * `Mode: WarpProxy on port 40000`):
 *
 *   api.ipify.org   -> 104.28.215.130           (AAAA = 0, so IPv4 only)
 *   api64.ipify.org -> 2a09:bac5:d663:2e1e::498:50
 *   registration delete + new, 5 times -> 5/5 DISTINCT /64 blocks, IPv4 unchanged
 *
 * So this tunnel has a real, rotatable /64 that the old IPv4-only probe could not
 * see at all. It reported "SAME ip" after a rotation that had in fact changed the
 * address the upstream sees - which is how this host came to believe Cloudflare
 * hands out "only ~4 addresses and rotation mostly returns the old one".
 *
 * That belief was a measurement artifact, but the /64 is still NOT a universal
 * capacity lever, and this module must not pretend otherwise:
 *
 *   - `api.kilo.ai` publishes NO AAAA records at all. A dual-stack client reaching
 *     it goes over IPv4, where WARP really does present a small shared CGNAT set.
 *     Verified: 4 rotations gave 4 distinct /64s while IPv4 stayed 104.28.215.130,
 *     and kilo's answer tracked the IPv4.
 *   - zen's free bucket is global across every host and IP, so a fresh /64 answered
 *     `429 Free usage limit reached` immediately.
 *
 * Both addresses are therefore reported, but rotation still judges success on the
 * IPv4-preferring key (`identityKey`). Reporting "rotated" when only the /64 moved
 * would be a FALSE POSITIVE for every IPv4-only upstream: the caller would believe
 * it holds a fresh bucket while it does not. The /64 is surfaced so the log can say
 * which of the two actually moved, which is the part that was missing.
 */
export type WarpEgress = { v4: string | null; v6: string | null };

const IPV4_RE = /^\d{1,3}(?:\.\d{1,3}){3}$/;
const IPV6_RE = /^[0-9a-f:]+$/i;
const EGRESS_V4_URL = "https://api.ipify.org";
const EGRESS_V6_URL = "https://api64.ipify.org";

/**
 * The /64 an IPv6 address belongs to, or null.
 *
 * The interface address inside the block moves on every registration too, so the
 * full address is not a stable identity - the block is, and the block is what a
 * dual-stack upstream meters. Compressed (`::`) forms are handled: anything before
 * the `::` is the high-order prefix, and an address that STARTS with `::` has an
 * all-zero /64.
 */
function v6Block(addr: string): string | null {
  const a = addr.trim().toLowerCase();
  if (!a.includes(":") || !IPV6_RE.test(a)) return null;
  if (a.startsWith("::")) return "0:0:0:0";
  const head = a.split("::")[0] ?? "";
  const parts = head.split(":").filter(Boolean);
  if (parts.length < 4) return null;
  return parts.slice(0, 4).join(":");
}

/**
 * Read both egress families at once.
 *
 * The two lookups run CONCURRENTLY: measured 2026-11-20, IPv4 answered in 509ms and
 * the /64 lookup in 1014ms, and running them in parallel cost 933ms against 1523ms
 * serial. Rotation polls this in a loop, so serial would have added ~0.6s to every
 * poll iteration for no benefit.
 *
 * Each family fails independently. A tunnel that carries only IPv6 still yields a
 * usable identity, and a flaky IPv4 lookup no longer erases the /64 evidence.
 */
export async function warpEgressIdentity(): Promise<WarpEgress> {
  const read = async (url: string): Promise<string | null> => {
    try {
      const res = await fetch(url, {
        proxy: WARP_PROXY_URL,
        signal: AbortSignal.timeout(10_000),
      } as RequestInit & { proxy: string });
      const text = (await res.text().catch(() => "")).trim();
      return res.ok && text ? text : null;
    } catch {
      return null;
    }
  };
  const [v4raw, v6raw] = await Promise.all([read(EGRESS_V4_URL), read(EGRESS_V6_URL)]);
  return {
    v4: v4raw && IPV4_RE.test(v4raw) ? v4raw : null,
    // api64 answers with an IPv4 address when the tunnel carries no IPv6 at all;
    // v6Block() rejects that, so the family is decided by the shape, not the host.
    v6: v6raw ? v6Block(v6raw) : null,
  };
}

/**
 * The identity key a rotation is judged on.
 *
 * IPv4 first, because every upstream this host actually meters against is IPv4-only
 * or global. See the `WarpEgress` note: a /64-only change must not read as a fresh
 * bucket.
 */
export function identityKey(id: WarpEgress): string | null {
  return id.v4 ?? id.v6;
}

/** `v4 104.28.215.130 /64 2a09:bac5:d663:2e1e`, for logs. */
function fmtEgress(id: WarpEgress): string {
  const parts: string[] = [];
  if (id.v4) parts.push(`v4 ${id.v4}`);
  if (id.v6) parts.push(`/64 ${id.v6}`);
  return parts.length ? parts.join(" ") : "no address";
}

/**
 * How to describe a rotation that landed on the SAME identity key.
 *
 * Exported and pure so the wording can be asserted directly. The log is the only
 * window onto a background rotation, so a wrong verdict there sends the next
 * debugging session after the wrong thing - which is exactly what happened: an
 * earlier version compared `beforeKey === before.v4 && key === now.v4`, a statement
 * about the IPv4 PREFERENCE rather than about the address, and so printed "ipv4
 * unchanged" for a rotation that had changed 104.28.247.131 -> 104.28.215.130
 * (caught 2026-11-20 against the live tunnel).
 *
 * Compare the addresses themselves. `before.v4 === now.v4` is the only honest test of
 * "the IPv4 did not move".
 */
export function describeSameKeyRotation(before: WarpEgress, now: WarpEgress): string {
  const key = identityKey(before);
  const base = `rotation produced the SAME ipv4 ${key} - bucket unchanged`;
  // The /64 moving while the IPv4 does not is REAL but buys nothing for an IPv4-only
  // upstream. Say it, so a working registration is not mistaken for a broken one.
  return before.v4 === now.v4 && before.v6 !== now.v6
    ? `${base} (but the /64 did move ${before.v6 ?? "?"} -> ${now.v6 ?? "?"})`
    : base;
}

/**
 * How to describe a rotation that DID change the key.
 *
 * The suffix calls out a /64-only move, which is a real rotation that is nonetheless
 * NOT a fresh bucket for kilo (no AAAA) or zen (global).
 */
export function describeChangedRotation(before: WarpEgress, now: WarpEgress): string {
  const base = `rotated ${fmtEgress(before)} -> ${fmtEgress(now)}`;
  return before.v4 === now.v4 && before.v6 !== now.v6
    ? `${base} (ipv4 unchanged, /64 ${before.v6 ?? "?"} -> ${now.v6 ?? "?"})`
    : base;
}

/** The egress identity the WARP proxy presents right now, IPv4 preferred, or null. */
export async function warpEgressIp(): Promise<string | null> {
  return identityKey(await warpEgressIdentity());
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
  //
  // Both families are read, and the verdict is decided on the IPv4-preferring key
  // (`identityKey`). Measured 2026-11-20: this tunnel changes its /64 on EVERY
  // registration while the IPv4 frequently stays put, so a /64-only change is real
  // but unusable to every IPv4-only upstream this host meters against. Judging on the
  // key keeps the verdict honest for those; the /64 is still logged, because which of
  // the two moved is exactly the detail whose absence produced the old wrong
  // conclusion that "rotation mostly returns the old address".
  const before = await warpEgressIdentity();
  const beforeKey = identityKey(before);
  const beforeDesc = fmtEgress(before);

  const removed = await run(["registration", "delete"], 30_000);
  if (!removed) {
    rotationLog(`registration delete failed (was ${beforeDesc})`);
    return { ok: false, ms: Date.now() - t0 };
  }
  if (!(await run(["registration", "new"], 60_000))) {
    rotationLog(`registration new failed (was ${beforeDesc})`);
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
  // The last identity that carried an address. This - not "did we ever see a blank
  // poll" - is what decides the failure verdict below.
  //
  // Measured 2026-11-20, and it caught a real misclassification: a rotation dropped
  // the tunnel for a few seconds (expected: registration delete removes it), so early
  // polls returned nothing, then the tunnel came back with a NEW /64 but the SAME
  // IPv4. The old code remembered the blank polls and reported "tunnel never answered
  // within 30000ms" - the opposite of the truth, and it hid that the /64 had moved.
  // The blank polls during an outage are the NORMAL case, not evidence of failure.
  let lastSeen: WarpEgress = before;
  let answeredAtLeastOnce = false;
  // Consecutive polls that returned the SAME key as before the rotation.
  //
  // Without this the poll burns the full 30s budget whenever the IPv4 does not move -
  // measured 2026-11-20: a rotation whose v4 stayed put took 34.1s end to end, and the
  // tunnel had actually been back within a few seconds. The extra 27s bought nothing:
  // once the tunnel answers, its address IS the registration's address. Requiring a
  // few consecutive identical answers separates "this registration landed on the old
  // IPv4" (conclude, cheap) from "the tunnel is flapping and might still change"
  // (keep polling).
  let sameKeyPolls = 0;
  const SAME_KEY_POLLS_TO_CONCLUDE = 4;
  while (Date.now() < pollUntil) {
    const now = await warpEgressIdentity();
    const key = identityKey(now);
    if (key) {
      answeredAtLeastOnce = true;
      lastSeen = now;
    }
    if (!key) {
      /* tunnel is mid-rotation: expected, not a failure */
      sameKeyPolls = 0;
    } else if (!beforeKey || key !== beforeKey) {
      resetWarpCache();
      rotationLog(
        `${describeChangedRotation(before, now)} in ${Date.now() - t0}ms`,
      );
      return { ok: true, ip: key, ms: Date.now() - t0 };
    } else if (++sameKeyPolls >= SAME_KEY_POLLS_TO_CONCLUDE) {
      // The tunnel is back and stable on the OLD key: this registration did not buy a
      // new bucket. Conclude now rather than waiting out a budget that cannot change
      // the answer.
      break;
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
  //
  // The verdict is decided on whether the tunnel ANSWERED at the end, never on whether
  // some poll during the outage came back blank.
  rotationLog(
    !answeredAtLeastOnce
      ? `tunnel never answered within ${POLL_BUDGET_MS}ms (was ${beforeDesc})`
      : beforeKey
        ? describeSameKeyRotation(before, lastSeen)
        : "rotation never produced an egress ip",
  );
  return { ok: false, ip: beforeKey ?? undefined, ms: Date.now() - t0 };
}

/**
 * Rotations are rate-limited: each one costs ~3.4s of `warp-cli` work and a new
 * registration with Cloudflare. One per minute is far more than a session needs
 * (an IP carries ~7M tokens) while keeping a 429 storm from hammering the client.
 *
 * But the cooldown is not the real limit here. Measured 2026-11-19: three consecutive
 * registrations on this host handed back only THREE distinct IPv4 addresses
 * (104.28.215.129, .130, .247.129) - and a fourth returned to a previous one. Cloudflare
 * draws from a small per-region pool for IPv4, so "rotate" often means "come back to the
 * same IPv4", which cannot help an IPv4-keyed bucket.
 *
 * Corrected 2026-11-20: that small pool is an IPv4-only fact. The same registrations
 * produced a DISTINCT IPv6 /64 every time (5/5 measured), which the old IPv4-only probe
 * could not see. The pool is not dry - but the /64 is unusable against the upstreams
 * this host meters (kilo publishes no AAAA; zen's bucket is global), so for capacity
 * purposes the IPv4 verdict above is the one that still binds.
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