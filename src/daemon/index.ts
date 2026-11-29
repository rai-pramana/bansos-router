#!/usr/bin/env node
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import stream from "node:stream";
import { spawn, spawnSync } from "node:child_process";
import {
  loadConfig,
  loadConfigWarnings,
  runningDaemonUrl,
  startArgs,
  type StartFlags,
  writeJsonAtomic,
  STATE_FILE,
  LOG_DIR,
  LOG_FILE,
  type BansosConfig,
} from "./state";
import { createLogger, type Logger } from "../logger";
import { assertBindAllowed } from "../security/policy";
import { buildUpstreams, SEEDED_MODELS } from "../upstreams";
import { createZenMirror } from "../upstreams/zen-mirror";
import { createZenStage } from "../upstreams/zen-stage";
import { VERSION, checkUpdate, staleDaemonNotice, updateNotice } from "../update";
import { RuntimeCatalog } from "./catalog";
import { RateLimiter } from "./rate-limit";
import { ActivityStore } from "./activity";
import { createServer, setZenMirror, setZenStage } from "./server";
import { zenQuotaClosedForModel, zenQuotaReasonForModel } from "./zen-gate";
import { shutdownServer, SHUTDOWN_GRACE_MS } from "./shutdown";

export const DEFAULT_PORT = 17070;
export const MAX_PORT = 17090;

// boot refresh backoff: egress is often not up when systemd starts us, and the
// full interval (30 min) is far too long to sit on a stale catalog
const BOOT_REFRESH_RETRY_MS = [15_000, 60_000, 5 * 60_000];

// C1: rotate the log past MAX_LOG_BYTES, keeping MAX_LOG_BACKUPS; best-effort
const MAX_LOG_BYTES = 5 * 1024 * 1024;
const MAX_LOG_BACKUPS = 2;

// at boot the network is often not up yet, and the interval is 30 minutes by default
const BOOT_RETRY_BASE_MS = 10_000;
const BOOT_RETRY_MAX_MS = 5 * 60_000;

function rotateLogFile(): void {
  try {
    for (let i = MAX_LOG_BACKUPS - 1; i >= 1; i--) {
      const from = `${LOG_FILE}.${i}`;
      const to = `${LOG_FILE}.${i + 1}`;
      if (fs.existsSync(to)) fs.unlinkSync(to);
      if (fs.existsSync(from)) fs.renameSync(from, to);
    }
    if (fs.existsSync(LOG_FILE)) fs.renameSync(LOG_FILE, `${LOG_FILE}.1`);
  } catch {
    // rotation is best-effort; keep appending if it fails
  }
}

// mutable ref so rotation can swap the write stream without the tee or logger noticing
function createTeeStream(
  a: NodeJS.WritableStream,
  bRef: { current: NodeJS.WritableStream },
): NodeJS.WritableStream {
  const tee = new stream.PassThrough();
  tee.on("data", (chunk) => {
    try {
      a.write(chunk);
    } catch {
      // ignore write errors on one destination
    }
    try {
      bRef.current.write(chunk);
    } catch {
      // ignore write errors on the other destination
    }
  });
  return tee;
}

interface CliArgs {
  port?: number;
  bind?: string;
  bg: boolean;
  unsafeAllowNonLoopback: boolean;
  bgChild: boolean;
}

function parseArgs(argv: string[]): CliArgs {
  const args: CliArgs = { bg: false, unsafeAllowNonLoopback: false, bgChild: false };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--port" || arg === "-p") args.port = Number(argv[++i]);
    else if (arg === "--bind") args.bind = argv[++i];
    else if (arg === "--bg") args.bg = true;
    else if (arg === "--bg-child") args.bgChild = true;
    else if (arg === "--unsafe-allow-non-loopback") args.unsafeAllowNonLoopback = true;
    else if (arg === "--version" || arg === "-v") {
      console.log(VERSION);
      process.exit(0);
    }
    else if (arg === "--help" || arg === "-h") {
      console.log(`bansosd - local free-model router daemon

Usage:
  bansos start [--port N] [--bind H] [--bg]   (or: bansosd [--port N] [--bind H] [--bg])

Options:
  --port N    listen port (default: ${DEFAULT_PORT}, auto-bumps up to ${MAX_PORT})
  --bind H    bind address (default: 127.0.0.1)
  --bg        spawn detached, log to ~/.bansos/logs/bansosd.log
  --unsafe-allow-non-loopback
              override strict-mode loopback protection (unsafe)
  -h, --help  show this help
`);
      process.exit(0);
    }
  }
  return args;
}

interface Running {
  server: http.Server;
  port: number;
  catalog: RuntimeCatalog;
  refreshTimer?: NodeJS.Timeout;
}

interface DaemonFlags {
  port: boolean;
  bind: boolean;
  unsafeAllowNonLoopback: boolean;
}

function startServer(
  port: number,
  requestedPort: number,
  bind: string,
  config: BansosConfig,
  log: ReturnType<typeof createLogger>,
  activity: ActivityStore,
  flags: DaemonFlags,
  restart: () => void,
): Promise<Running> {
  const upstreams = buildUpstreams(config.localUpstreams);
  const catalog = new RuntimeCatalog(upstreams, log, config.security);

  // The zen mirror answers a zen model id from another free upstream when
  // opencode.ai's daily pool is spent. It is a transport, not a catalog
  // source, so it is not part of `upstreams`.
  //
  // BANSOS_ZEN_MIRROR=0 disables the mirror entirely. The user asked for a
  // PURE opencode-zen lane: a zen id must be answered by opencode.ai or fail,
  // never by a different provider under the same id. BANSOS_ZEN_FAILOVER=0
  // keeps the mirror registered but refuses the per-request fallback, so the
  // catalog still publishes the id while the answer stays on the zen lane.
  const mirrorEnabled = !["0", "false", "off", "no"].includes(
    (process.env.BANSOS_ZEN_MIRROR ?? "").trim().toLowerCase(),
  );
  const mirror = config.zenMirror && mirrorEnabled ? createZenMirror(config.zenMirror) : null;
  setZenMirror(mirror);
  if (mirror) {
    // Resolve once at startup so the first zen request that hits the closed
    // pool does not pay for the discovery round trip.
    void mirror.ready().then(() => {
      log.info("zen mirror ready", {
        models: [...mirror.mirrors.keys()].length,
        mirrors: Object.fromEntries(mirror.mirrors),
      });
      // A model the upstream retired but a mirror still serves under the SAME
      // id stays published. The catalog drops retired ids on every refresh,
      // so this must be re-declared after each refresh — otherwise the id
      // disappears from the catalog and comes back as "unknown model".
      catalog.setMirroredModels(mirror.mirrors.keys(), (id) => mirror.describe(id));
      const kept = catalog.mirroredIds;
      if (kept.length > 0) {
        log.info("catalog: mirror-backed model ids published", { models: kept });
      }
    });
  }

  // The zen STAGE: opencode's own console on a different deployment, so it
  // has its own daily free-tier bucket and answers the SAME model ids.
  //
  // This is the fix for a closed production bucket. The production bucket is
  // keyed on the literal "unknown" (the edge does not forward x-real-ip), so
  // it is shared with every anonymous OpenCode user on the internet - no
  // egress identity escapes it. The stage's bucket is separate and still has
  // room.
  //
  // BANSOS_ZEN_STAGE=0 disables it. The base url can be pointed at another
  // stage (infra/stage.ts: <stage>.dev.opencode.ai) with
  // BANSOS_ZEN_STAGE_URL.
  const stageEnabled = !["0", "false", "off", "no"].includes(
    (process.env.BANSOS_ZEN_STAGE ?? "").trim().toLowerCase(),
  );
  const stageUrl = (process.env.BANSOS_ZEN_STAGE_URL ?? "https://dev.opencode.ai").trim();
  const stage = stageEnabled && stageUrl ? createZenStage({ baseUrl: stageUrl }) : null;
  setZenStage(stage);
  // Publish the stage as its own upstream LABEL: "zen-stage/<id>" spends the
  // stage's bucket instead of production's. Same ids, different database — so
  // without the label a caller cannot choose which quota it drains, and every
  // request to a stage-available model burns production's few daily requests
  // before falling back. Idempotent, and cheap enough to repeat: the stage
  // catalog lookup answers 200 even when the pool is empty and is not metered.
  let stageLabelPublished = false;
  const publishStageLabel = () => {
    if (!stage) return 0;
    const labeled = catalog.setLabeledModels(
      "zen-stage",
      stage.upstream,
      stage.ids(),
      (id) => stage.describe(id),
    );
    if (labeled.length > 0 && !stageLabelPublished) {
      stageLabelPublished = true;
      log.info("catalog: zen-stage label published", { models: labeled });
    }
    return labeled.length;
  };
  // Republishing an EMPTY id list is a no-op, so a timer that only called
  // publishStageLabel() could never recover from a boot-time fetch failure:
  // ready() resolves once at startup, keeps `served` empty when the network is
  // not up yet, and only a later REQUEST would refill it. Measured on a cold
  // boot (2026-11-04 00:20): the labels appeared at 00:50, after an unrelated
  // request forced ready() — three timer ticks published nothing. Refresh
  // first, then publish, and retry fast while the list is still empty.
  let stageRetryMs = 5_000;
  // Re-publish on a timer even after a SUCCESSFUL publish.
  //
  // Publishing used to happen once and never again: `published > 0` returned without
  // scheduling another tick. That was fine while the catalogue could only grow, but the
  // stage also WITHDRAWS ids it refuses (measured 2026-11-21: a 400 id stayed in
  // /v1/models for the life of the process). Five minutes is short enough that a caller
  // stops seeing a dead model, and the call is a cheap in-memory set operation.
  const STAGE_LABEL_REFRESH_MS = 5 * 60_000;
  const settleStageLabel = async () => {
    if (!stage) return;
    // Publish FIRST: the id list is seeded from disk, so the label exists on the
    // first tick after a restart even when the network is not up yet.
    let published = publishStageLabel();
    if (published === 0) {
      await stage.ready();
      published = publishStageLabel();
    }
    if (published > 0) {
      stageRetryMs = STAGE_LABEL_REFRESH_MS;
      setTimeout(() => void settleStageLabel(), STAGE_LABEL_REFRESH_MS).unref?.();
      return;
    }
    log.warn("catalog: zen-stage label pending - stage catalog still unknown", {
      retryInMs: stageRetryMs,
    });
    const wait = stageRetryMs;
    stageRetryMs = Math.min(stageRetryMs * 3, 10 * 60_000);
    setTimeout(() => void settleStageLabel(), wait).unref?.();
  };

  if (stage) {
    // Resolve once at startup so the first request that hits the closed
    // production pool does not pay for the discovery round trip.
    void stage.ready().then(() => {
      log.info("zen stage ready", {
        upstream: stage.upstream.id,
        url: stageUrl,
        models: stage.ids(),
      });
      // An id the stage serves but the production catalog does not list stays
      // published: the stage answers it under the SAME id, so dropping it
      // would turn a working request into "unknown model".
      catalog.setStagedModels(stage.ids(), (id) => stage.describe(id));
      const kept = catalog.stagedIds;
      if (kept.length > 0) {
        log.info("catalog: stage-backed model ids published", { models: kept });
      }
      publishStageLabel();
    });
    // The stage catalog is a network call: on a cold boot it fails (measured:
    // systemd starts the daemon at 00:20:27, before DNS/egress is ready) and
    // ready() then keeps `served` empty until something asks again. settle()
    // refreshes before publishing and backs off 5s -> 15s -> 45s -> 10min, so
    // the label lands as soon as the stage answers instead of waiting for the
    // first unrelated request.
    void settleStageLabel();
    const labelTimer = setInterval(() => void settleStageLabel(), 10 * 60_000);
    labelTimer.unref?.();
  }

  // seed the pinned registry: usable offline, refined by health checks
  catalog.seed(SEEDED_MODELS);
  // ...then prefer the last live pass over those pins, which age with the build
  catalog.loadSnapshot();
  // A zen daily park outlives the process: the refill deadline is on disk, so
  // the first request after a restart must not pay for the same known 429.
  //
  // The park is restored PER MODEL ROW: the upstream meters (egress IP, the
  // model's first two characters) separately, so a row that is still open must
  // not be closed by another row's exhaustion.
  catalog.restoreZenParkPerModel((modelId) => {
    const windowMs = zenQuotaClosedForModel(modelId);
    if (windowMs <= 0) return undefined;
    return { windowMs, reason: zenQuotaReasonForModel(modelId) };
  });

  const startedAt = Date.now();
  const rateLimiter = new RateLimiter({
    limit: Number(process.env.BANSOS_RATE_LIMIT) || 300,
    windowMs: 60_000,
  });

  const server = createServer({
    catalog,
    rateLimiter,
    port,
    log,
    startedAt,
    security: config.security,
    activity,
    bodyCapBytes: config.maxBodyBytes,
    admin: { requestedPort, bind, refreshIntervalMs: config.refreshIntervalMs, flags, restart },
  });

  return new Promise((resolve, reject) => {
    server.once("error", (err: NodeJS.ErrnoException) => {
      if (err.code === "EADDRINUSE" && port < MAX_PORT) {
        log.warn(`port ${port} busy - trying ${port + 1}`);
        resolve(startServer(port + 1, requestedPort, bind, config, log, activity, flags, restart));
        return;
      }
      reject(err);
    });
    server.listen(port, bind, () => {
      // the first refresh runs in boot() after the server listens
      const refreshTimer = config.refreshIntervalMs > 0
        ? setInterval(() => void catalog.refresh(), config.refreshIntervalMs)
        : undefined;
      resolve({ server, port, catalog, refreshTimer });
    });
  });
}

// keeps retrying while any upstream is still unreachable, backing off to maxMs
export async function retryBootRefresh(
  catalog: Pick<RuntimeCatalog, "refresh">,
  options: { baseMs?: number; maxMs?: number; sleep?: (ms: number) => Promise<void> } = {},
): Promise<void> {
  const baseMs = options.baseMs ?? BOOT_RETRY_BASE_MS;
  const maxMs = options.maxMs ?? BOOT_RETRY_MAX_MS;
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)));
  let delay = Math.min(baseMs, maxMs);
  for (;;) {
    await sleep(delay);
    let report;
    try {
      report = await catalog.refresh();
    } catch {
      // the regular interval keeps running, so a failed retry is not fatal
      return;
    }
    if (report.unreachable.length === 0) return;
    delay = Math.min(delay * 2, maxMs);
  }
}

async function main(argv: string[]): Promise<void> {
  const args = parseArgs(argv[0] === "daemon" ? argv.slice(1) : argv);

  const config = loadConfig();
  const port = args.port ?? config.port ?? DEFAULT_PORT;
  const bind = args.bind ?? config.bind;

  // a second daemon would only bump to the next port and split state.json and the activity log
  const running = args.bgChild ? null : await runningDaemonUrl(args.port);
  if (running) {
    console.log(`bansosd already running at ${running}`);
    const notice = (await staleDaemonNotice(running)) ?? updateNotice(await checkUpdate());
    if (notice) console.log(notice);
    return;
  }
  const explicit: StartFlags = {
    ...(args.port !== undefined ? { port: args.port } : {}),
    ...(args.bind !== undefined ? { bind: args.bind } : {}),
    ...(args.unsafeAllowNonLoopback ? { unsafeAllowNonLoopback: true } : {}),
  };

  // always log to file (for `bansos logs`) and tee to stdout; built before the bind check
  fs.mkdirSync(LOG_DIR, { recursive: true });
  // rotate an oversized log before opening the write stream, and periodically (C1)
  try {
    if (fs.statSync(LOG_FILE).size > MAX_LOG_BYTES) rotateLogFile();
  } catch {
    // no log file yet
  }
  const fileRef: { current: NodeJS.WritableStream } = {
    current: fs.createWriteStream(LOG_FILE, { flags: "a" }),
  };
  const rotateTimer = setInterval(() => {
    try {
      let size = 0;
      try {
        size = fs.statSync(LOG_FILE).size;
      } catch {
        // Recreate stream if LOG_FILE was externally removed or rotated away.
        fileRef.current.end();
        fileRef.current = fs.createWriteStream(LOG_FILE, { flags: "a" });
        return;
      }
      if (size > MAX_LOG_BYTES) {
        fileRef.current.end();
        rotateLogFile();
        fileRef.current = fs.createWriteStream(LOG_FILE, { flags: "a" });
      }
    } catch {
      // stat or swap failed; try again on the next tick
    }
  }, 60_000);
  rotateTimer.unref();
  const out = createTeeStream(process.stdout, fileRef);
  const log = createLogger({ prefix: "bansosd", out });

  try {
    assertBindAllowed(bind, config.security, args.unsafeAllowNonLoopback);
  } catch (err) {
    // a bg child's output only reaches the log file; exit non-zero so start sees the failure
    log.error(String((err as Error)?.message ?? err));
    process.exitCode = 1;
    return;
  }

  if (args.bg) {
    // in --bg the child writes the log file itself through its rotating stream (C1)
    const child = spawn(
      process.execPath,
      [
        ...process.execArgv,
        process.argv[1]!,
        "daemon",
        ...startArgs(explicit),
        // marker so the child knows it is the file-backed instance
        "--bg-child",
      ],
      {
        stdio: ["ignore", "ignore", "ignore"] as unknown as import("node:child_process").StdioOptions,
        detached: true,
      },
    );
    child.unref();
    log.info(`started in background (pid ${child.pid}), log: ${LOG_FILE}`);
    return;
  }

  const activity = new ActivityStore();
  const flags: DaemonFlags = {
    port: args.port !== undefined,
    bind: args.bind !== undefined,
    unsafeAllowNonLoopback: args.unsafeAllowNonLoopback,
  };
  let current: (Running & { config: BansosConfig }) | null = null;
  let restarting = false;

  const boot = async (cfg: BansosConfig): Promise<void> => {
    const wantPort = args.port ?? cfg.port ?? DEFAULT_PORT;
    const wantBind = args.bind ?? cfg.bind;
    assertBindAllowed(wantBind, cfg.security, args.unsafeAllowNonLoopback);
    const running = await startServer(wantPort, wantPort, wantBind, cfg, log, activity, flags, () => void restart());
    current = { ...running, config: cfg };
    const actualPort = running.port;
    log.info(`bansosd listening on http://${wantBind}:${actualPort}`);
    // auto-start local opencode service if installed so Zen session integration is immediate
    ensureOpenCodeService(log);

    // publish the bound port before the first refresh; the --bg parent polls state.json for only 5s
    writeJsonAtomic(STATE_FILE, {
      pid: process.pid,
      port: actualPort,
      bind: wantBind,
      startedAt: Date.now(),
      flags: explicit,
    });

    // banner goes through the tee, not stdout, so a bg child's banner still reaches `bansos logs`
    if (process.env.BANSOS_LOG !== "json") {
      out.write(
        `\n● bansosd online (port ${actualPort})\n` +
        `  ├── Web UI   : http://${wantBind}:${actualPort}\n` +
        `  └── API Base : http://${wantBind}:${actualPort}/v1\n\n`
      );
    }

    // not awaited: a restart counts as done once the server listens, so the next one is not dropped.
    // a cold boot usually races network-online, so an empty pass retries in seconds rather than
    // leaving the seed on screen until the next refresh interval (30 min by default)
    const refreshAtBoot = (attempt = 0): void => {
      void running.catalog.refresh().then(
        (report) => {
          if (report.checked === 0 && attempt < BOOT_REFRESH_RETRY_MS.length) {
            setTimeout(() => refreshAtBoot(attempt + 1), BOOT_REFRESH_RETRY_MS[attempt]!);
            return;
          }
          if (process.env.BANSOS_LOG !== "json") {
            out.write(
              `  └── Models   : ${running.catalog.servableModels.length} alive (${[...new Set(running.catalog.servableModels.map((m) => m.source))].join(", ")})\n\n`
            );
          }
          // a boot before the network is up leaves the seeded catalog in place; without this the
          // first live catalog would wait for the refresh interval
          if (report.unreachable.length > 0) void retryBootRefresh(running.catalog);
        },
        (err) => log.warn(`catalog refresh failed: ${String((err as Error)?.message ?? err)}`),
      );
    };
    refreshAtBoot();
  };

  const stop = (running: Running): Promise<void> => {
    clearInterval(running.refreshTimer);
    return new Promise((resolve) => {
      running.server.close(() => resolve());
      running.server.closeAllConnections();
    });
  };

  const restart = async (): Promise<void> => {
    if (restarting || !current) return;
    restarting = true;
    const previous = current;
    log.info("restarting with the saved config");
    try {
      await stop(previous);
      for (const warning of loadConfigWarnings()) log.warn(warning);
      await boot(loadConfig());
    } catch (err) {
      log.error(`restart failed: ${String((err as Error)?.message ?? err)}; starting again with the previous settings`);
      try {
        await boot(previous.config);
      } catch (fallbackErr) {
        log.error(`could not start again: ${String((fallbackErr as Error)?.message ?? fallbackErr)}`);
        process.exit(1);
      }
    } finally {
      restarting = false;
    }
  };

  for (const warning of loadConfigWarnings()) log.warn(warning);
  await boot(config);
  // once per process, not on every config restart from the dashboard; never awaited so it cannot hold up the server
  if (process.env.BANSOS_LOG !== "json") {
    void checkUpdate().then((info) => {
      const notice = updateNotice(info);
      if (notice) out.write(`${notice}\n\n`);
    });
  }

  const shutdown = () => {
    log.info("shutting down");
    activity.flush();
    if (!current) process.exit(0);
    shutdownServer(current.server, SHUTDOWN_GRACE_MS, () => {
      try {
        activity.flush();
      } catch {
        // durable appends already landed; a failed fsync must not block exit
      }
      process.exit(0);
    });
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

export async function runDaemon(argv: string[]): Promise<void> {
  await main(argv);
}

export function ensureOpenCodeService(log?: Logger): void {
  let opencodePath = "";
  const whichCmd = process.platform === "win32" ? "where" : "which";
  try {
    const check = spawnSync(whichCmd, ["opencode"], { encoding: "utf-8", timeout: 1000 });
    if (check.status === 0 && check.stdout.trim()) {
      opencodePath = check.stdout.trim().split(/\r?\n/)[0]?.trim() ?? "";
    }
  } catch {}

  if (!opencodePath) return;

  const home = os.homedir();
  const serviceCandidates = [
    path.join(home, ".local", "state", "opencode", "service.json"),
    path.join(home, "Library", "Application Support", "opencode", "service.json"),
  ];
  if (process.env.LOCALAPPDATA) {
    serviceCandidates.push(path.join(process.env.LOCALAPPDATA, "opencode", "service.json"));
  }

  for (const servicePath of serviceCandidates) {
    try {
      if (fs.existsSync(servicePath)) {
        const raw = JSON.parse(fs.readFileSync(servicePath, "utf-8")) as unknown;
        if (raw && typeof raw === "object" && "pid" in raw && typeof raw.pid === "number") {
          process.kill(raw.pid, 0);
          return;
        }
      }
    } catch {}
  }

  try {
    const child = spawn(opencodePath, ["serve", "--service"], {
      stdio: "ignore",
      detached: true,
    });
    child.unref();
    log?.info(`auto-started local opencode service (pid ${child.pid})`);
  } catch {}
}
