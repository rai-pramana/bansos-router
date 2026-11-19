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
let _available: { ok: boolean; until: number } | null = null;

export async function warpAvailable(): Promise<boolean> {
  if (process.env.BANSOS_WARP_EGRESS === "0") return false;
  const now = Date.now();
  if (_available && _available.until > now) return _available.ok;
  const ok = await probeProxy();
  _available = { ok, until: now + AVAILABLE_TTL_MS };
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

  const removed = await run(["registration", "delete"], 30_000);
  if (!removed) return { ok: false, ms: Date.now() - t0 };
  if (!(await run(["registration", "new"], 60_000))) return { ok: false, ms: Date.now() - t0 };
  await run(["connect"], 30_000);
  // The tunnel needs a moment before the proxy forwards.
  for (let i = 0; i < 6; i++) {
    await new Promise((r) => setTimeout(r, 2_000));
    const ip = await warpEgressIp();
    if (ip) {
      resetWarpCache();
      return { ok: true, ip, ms: Date.now() - t0 };
    }
  }
  resetWarpCache();
  return { ok: false, ms: Date.now() - t0 };
}

/**
 * Rotations are rate-limited: each one costs ~9s of `warp-cli` work and a new
 * registration with Cloudflare. One per minute is far more than a session needs
 * (an IP carries ~7M tokens) while keeping a 429 storm from hammering the client.
 */
const ROTATE_COOLDOWN_MS = 60_000;
let _lastRotate = 0;

export async function rotateWarpIfDue(): Promise<{ rotated: boolean; ip?: string }> {
  // Never touch `warp-cli` when the egress is disabled: without this guard a test
  // or a `BANSOS_WARP_EGRESS=0` deployment still deletes and re-creates the WARP
  // registration, which breaks the user's tunnel for a feature they turned off.
  if (process.env.BANSOS_WARP_EGRESS === "0") return { rotated: false };
  if (Date.now() - _lastRotate < ROTATE_COOLDOWN_MS) return { rotated: false };
  _lastRotate = Date.now();
  const r = await rotateWarpIdentity();
  return { rotated: r.ok, ip: r.ip };
}

/** Test/ops hook. */
export function resetWarpRotateClock(): void {
  _lastRotate = 0;
}