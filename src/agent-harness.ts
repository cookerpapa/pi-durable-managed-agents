import type { Context } from "@earendil-works/chord/context";
import { AgentDoc, Harness, type AgentState, type HarnessOptions, type Storage } from "@earendil-works/pi-durable";
import { childInstructions } from "./subagent.ts";

export function userInstructions(instructions?: string | null) {
    if (!instructions || instructions === childInstructions) return "";
    const suffix = "\n\n" + childInstructions;
    return instructions.endsWith(suffix) ? instructions.slice(0, -suffix.length) : instructions;
}

export function agentInstructions(instructions?: string | null) {
    if (instructions && instructions !== userInstructions(instructions)) return instructions;
    return [instructions, childInstructions].filter(Boolean).join("\n\n");
}

export async function openAgentHarness(
    storage: Storage & { readonly initialAgent?: AgentState },
    options: HarnessOptions,
    context: Context,
): Promise<Harness> {
    const seed = storage.initialAgent;
    if (seed) {
        // A newly created root caches an empty tail and head. Open the running Harness over the committed root.
        const borrowed = new Proxy(storage, {
            get(target, key) {
                if (key === "close") return async () => {};
                const value = Reflect.get(target, key);
                return typeof value === "function" ? value.bind(target) : value;
            },
        });
        const setup = await Harness.open(borrowed, options, context);
        try {
            await setup.root(context, {
                async init(tx, id) {
                    Object.assign(await tx.doc(AgentDoc, id), seed);
                },
            });
        } finally {
            await setup.close(context);
        }
    }
    return Harness.open(storage, options, context);
}
