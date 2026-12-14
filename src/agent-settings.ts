import { getSupportedThinkingLevels } from "@earendil-works/pi-ai/models";
import type { ModelThinkingLevel } from "@earendil-works/pi-ai";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import type { AgentSettings } from "./turn-record.ts";

export type ModelChoice = {
    id: string;
    name: string;
    thinkingLevels: readonly ModelThinkingLevel[];
};

export type SessionDefaults = { agent: AgentSettings; models?: readonly ModelChoice[] };

export function openaiDefaults(modelId: string, allowed = ""): SessionDefaults {
    const catalog = openaiProvider().getModels();
    const ids = new Set([
        modelId,
        ...allowed
            .split(",")
            .map((id) => id.trim())
            .filter(Boolean),
    ]);
    const models = [...ids].map((id) => {
        const model = catalog.find((m) => m.id === id);
        if (!model) throw Error("Unknown OpenAI model in PMA_MODEL_ID or PMA_MODEL_IDS: " + id);
        return { id, name: model.name, thinkingLevels: getSupportedThinkingLevels(model) };
    });
    return {
        agent: { model: { provider: "openai", modelId }, thinkingLevel: models[0].thinkingLevels[0] },
        models,
    };
}

export function choices({ agent, models }: SessionDefaults): readonly ModelChoice[] {
    if (models) return models;
    const id = agent.model.modelId;
    return [{ id, name: id, thinkingLevels: [agent.thinkingLevel ?? "off"] }];
}

export function changeSettings(
    current: AgentSettings,
    input: unknown,
    defaults: SessionDefaults,
): AgentSettings | undefined {
    if (!input || typeof input !== "object" || Array.isArray(input)) return;
    const patch = input as Record<string, unknown>;
    const fields = Object.keys(patch);
    if (!fields.length || fields.some((k) => !["modelId", "thinkingLevel", "instructions"].includes(k))) return;
    const id = patch.modelId === undefined ? current.model.modelId : patch.modelId;
    const choice = choices(defaults).find((m) => m.id === id);
    if (!choice) return;
    const levels = choice.thinkingLevels;
    const before = current.thinkingLevel ?? "off";
    const level =
        patch.thinkingLevel === undefined
            ? levels.includes(before)
                ? before
                : levels[0]
            : levels.find((item) => item === patch.thinkingLevel);
    if (!level) return;
    const next = {
        ...current,
        model: { provider: defaults.agent.model.provider, modelId: choice.id },
        thinkingLevel: level,
    };
    if (patch.instructions !== undefined) {
        const text = patch.instructions;
        if (typeof text !== "string" || text.length > 16000 || text.includes("\0")) return;
        next.instructions = text.trim() ? text : null;
    }
    return next;
}
