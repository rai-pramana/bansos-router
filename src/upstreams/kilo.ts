import { modelDef, type ModelDef, type Upstream } from "./types";

export const KILO_CHAT_URL = "https://api.kilo.ai/api/gateway/chat/completions";
export const KILO_CATALOG_URL = "https://api.kilo.ai/api/gateway/models";

// pinned kilo free models verified against the live gateway catalog
export const KILO_MODELS: ModelDef[] = [
  modelDef({
    id: "baidu/ernie-5.5-flash-preview:free",
    name: "Baidu: ERNIE-5.5-Flash-Preview (free)",
    source: "kilo",
    reasoning: true,
    contextWindow: 1_024_000,
    maxTokens: 10_000,
    input: ["text"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "inclusionai/ling-3.2-flash:free",
    name: "inclusionAI: Ling 3.2 Flash (free)",
    source: "kilo",
    reasoning: true,
    contextWindow: 1_048_576,
    maxTokens: 10_000,
    input: ["text", "image"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "liquid/lfm-3-1.7b:free",
    name: "LiquidAI: LFM3-1.7B (free)",
    source: "kilo",
    reasoning: true,
    contextWindow: 262_144,
    maxTokens: 10_000,
    input: ["text"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "particle-ai/particle-1:free",
    name: "Particle AI: Particle-1 (free)",
    source: "kilo",
    reasoning: true,
    contextWindow: 1_048_576,
    maxTokens: 10_000,
    input: ["text", "image"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "recursive/flint-v1.0:free",
    name: "Recursive: Flint (free)",
    source: "kilo",
    reasoning: true,
    contextWindow: 262_144,
    maxTokens: 10_000,
    input: ["text"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "kilo-auto/free",
    name: "Kilo Auto Free",
    source: "kilo",
    reasoning: true,
    contextWindow: 256_000,
    maxTokens: 10_000,
    input: ["text"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "nvidia/nemotron-3.5-super-vl:free",
    name: "NVIDIA: Nemotron 3.5 Super VL (free)",
    source: "kilo",
    reasoning: true,
    contextWindow: 1_000_000,
    maxTokens: 10_000,
    input: ["text", "image"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "nvidia/nemotron-3.5-lightning:free",
    name: "Nemotron 3.5 Lightning Free",
    source: "kilo",
    reasoning: true,
    contextWindow: 1_000_000,
    maxTokens: 65_536,
    input: ["text"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "nvidia/nemotron-3-ultra-550b-a55b:free",
    name: "Nemotron 3 Ultra Free",
    source: "kilo",
    reasoning: true,
    contextWindow: 1_000_000,
    maxTokens: 65_536,
    input: ["text"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free",
    name: "Nemotron 3 Nano Omni Free",
    source: "kilo",
    reasoning: true,
    contextWindow: 256_000,
    maxTokens: 65_536,
    input: ["text", "image"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
  modelDef({
    id: "openrouter/free",
    name: "OpenRouter Free",
    source: "kilo",
    reasoning: true,
    contextWindow: 200_000,
    maxTokens: 65_536,
    input: ["text", "image"],
    compat: { supportsReasoningEffort: false, supportsDeveloperRole: false },
  }),
];

interface KiloApiModel {
  id: string;
  name?: string;
  context_length?: number;
  isFree?: boolean;
  architecture?: { input_modalities?: string[] };
  supported_parameters?: string[];
  // The upstream states its own output ceiling here. Ignoring it meant every
  // unknown id was published with a flat 10 000, and the daemon clamps callers to
  // `model.maxTokens` — so a caller asking for 32 000 silently received 10 000 and
  // an answer cut at `finish_reason: length`.
  //
  // Measured 2026-11-21 on `baidu/ernie-5.5-flash-preview:free`, same prompt:
  //   max_tokens 10 000 -> 43.7s  10 000 tokens out  finish=length  (CUT)
  //   max_tokens 32 000 -> 83.4s  19 109 tokens out  finish=stop    (complete)
  // The upstream advertises 921 600 here; the clamp below keeps that honest
  // without letting one request hold a slot for hours.
  max_completion_tokens?: number;
  top_provider?: { context_length?: number; max_completion_tokens?: number };
}

/**
 * The output ceiling to publish for a kilo id.
 *
 * The upstream states its own limit (`top_provider.max_completion_tokens`, 921 600
 * for ernie). Publishing the old flat 10 000 made the daemon's clamp truncate
 * answers that the upstream would have finished: measured 2026-11-21, the same
 * prompt returned 10 000 tokens with `finish=length` at a 10 000 budget and 19 109
 * tokens with `finish=stop` at 32 000.
 *
 * Capped at KILO_MAX_OUTPUT_CEILING because a ceiling is not a promise: a caller
 * asking for 921 600 would hold one lane for hours, and the per-request deadline
 * would cut it anyway — a truncated answer that took an hour to earn.
 */
const KILO_MAX_OUTPUT_CEILING = 65_536;
function kiloMaxOutput(m: KiloApiModel): number {
  const stated = m.top_provider?.max_completion_tokens ?? m.max_completion_tokens;
  if (typeof stated === "number" && Number.isFinite(stated) && stated > 0) {
    return Math.min(stated, KILO_MAX_OUTPUT_CEILING);
  }
  return 10_000;
}

export const kiloUpstream: Upstream = {
  id: "kilo",
  kind: "remote-keyless",
  relayAllowed: true,
  chatUrl: KILO_CHAT_URL,

  async fetchCatalog(): Promise<ModelDef[] | null> {
    try {
      const res = await fetch(KILO_CATALOG_URL, {
        signal: AbortSignal.timeout(15_000),
      });
      if (!res.ok) return null;
      const json = (await res.json()) as { data?: KiloApiModel[] };
      const live = json.data ?? [];
      const free = live.filter(
        (m) => m.id.endsWith(":free") || KILO_MODELS.some((k) => k.id === m.id),
      );
      if (free.length === 0) return null;
      return free.map((m) => {
        const known = KILO_MODELS.find((k) => k.id === m.id);
        const modalities = m.architecture?.input_modalities ?? [];
        const input: ("text" | "image")[] = modalities.includes("image")
          ? ["text", "image"]
          : ["text"];
        const tools = m.supported_parameters ? { supportsTools: m.supported_parameters.includes("tools") } : {};
        if (known) {
          return modelDef({
            ...known,
            contextWindow: m.context_length ?? known.contextWindow,
            reasoning: m.supported_parameters?.includes("reasoning") ?? known.reasoning,
            // The live catalog is the authority on the ceiling too: a pinned entry
            // that says 10 000 must not keep truncating an id the upstream will
            // happily finish at 19 000.
            maxTokens: kiloMaxOutput(m),
            input,
            ...tools,
          });
        }
        return modelDef({
          id: m.id,
          name: m.name ? m.name : m.id,
          source: "kilo",
          reasoning: m.supported_parameters?.includes("reasoning") ?? false,
          contextWindow: m.context_length ?? 200_000,
          // Publish the ceiling the upstream states, capped so a single request
          // cannot hold a lane for hours. Falling back to the old flat 10 000 was
          // silently truncating answers on ids that support far more.
          maxTokens: kiloMaxOutput(m),
          input,
          compat: {
            // `reasoning_effort` is in `supported_parameters` for these ids and was
            // measured working (high ≈2.9s vs low ≈1.6s), so it must not be
            // advertised as unsupported.
            supportsReasoningEffort: m.supported_parameters?.includes("reasoning_effort") ?? false,
            supportsDeveloperRole: false,
          },
          ...tools,
        });
      });
    } catch {
      return null;
    }
  },

  requestHeaders(): Record<string, string> {
    return {};
  },
};
