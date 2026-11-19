// Loaded via --import before any test module so BANSOS_DIR is already set when
// state.ts/activity.ts evaluate their module-level paths.
//
// No imports from src/ here, deliberately: ESM evaluates a module's imports
// before its body, so importing anything that reaches state.ts would resolve
// BANSOS_DIR against the real home before the assignment below ever ran.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

process.env.NO_UPDATE_NOTIFIER = "1";

// Tests must never reach the real WARP egress.
//
// `warp-first` is the production default and WARP is a REAL local proxy on this
// host, so without this every test that goes through relayFetch would issue a
// proxied request to a live upstream: slow, non-deterministic, and dependent on
// whether WARP happens to be connected. Tests that exercise the WARP branch opt in
// explicitly (and stub the network), so the default here is "off".
if (process.env.BANSOS_WARP_EGRESS === undefined) process.env.BANSOS_WARP_EGRESS = "0";

// Production defaults to warp-first (it is measurably cheaper). Tests default to
// relay-first so a test that asserts on the FLEET walk really exercises the walk:
// with warp-first a stubbed WARP answers 200 and the walk never runs, which would
// turn every ordering assertion into a tautology. Tests that cover the WARP path or
// the order itself set this explicitly.
if (process.env.BANSOS_EGRESS_ORDER === undefined) process.env.BANSOS_EGRESS_ORDER = "relay-first";

// The failed-walk deadline is a CLOCK, so it measures the machine too: under CPU load
// the same eight seconds expire before the same stubbed work is done, which made the
// relay tests flake (measured 2026-11-19: 4 failures while four busy loops ran, 0
// without). The stub answers instantly, so a generous ceiling changes no test outcome -
// it only stops a busy machine from deciding whether the suite passes.
if (process.env.BANSOS_WALK_DEADLINE_MS === undefined) process.env.BANSOS_WALK_DEADLINE_MS = "60000";

if (!process.env.BANSOS_DIR) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bansos-test-"));
    process.env.BANSOS_DIR = dir;
    process.on("exit", () => fs.rmSync(dir, { recursive: true, force: true }));
}

// A test must never write to the live daemon's state directory.
//
// The isolation above is a CONVENTION: it only holds when the suite runs
// through `npm test`, which passes --import ./test/isolate.ts. Run a single
// file directly - `npx tsx --test test/relay-retry.test.ts` - and the
// preload never happens, so BANSOS_DIR stays at ~/.bansos and the test's
// cleanup deletes the live daemon's files.
//
// That happened on 2026-10-31: a test run without the preload removed
// ~/.bansos/quota-evidence.json, and the running daemon restarted into an
// empty spent-evidence map - losing the "this fleet is spent" shortcut that
// keeps a closed lane failing in 1ms instead of 30s.
//
// So the guard is a hard refusal, not a convention: a test that would run
// against the real state directory exits instead of touching it.
const real = path.join(os.homedir(), ".bansos");
if (path.resolve(process.env.BANSOS_DIR!) === path.resolve(real)) {
    console.error(
        "refusing to run: BANSOS_DIR points at the live daemon state directory.\n" +
            `  BANSOS_DIR = ${process.env.BANSOS_DIR}\n` +
            "  run the suite through `npm test` (it loads test/isolate.ts), or set\n" +
            "  BANSOS_DIR to a temporary directory yourself.",
    );
    process.exit(1);
}
