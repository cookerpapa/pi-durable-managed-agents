import { createAssistantMessageEventStream, type Model, type Api, type AssistantMessage } from "@earendil-works/pi-ai";
import { gatewayArguments, type ModelOwner } from "./model-gateway.ts";
import type { Models } from "@earendil-works/pi-ai/models";

function withoutToolCalls(message: AssistantMessage): AssistantMessage {
    // Preserve content indexes for text and thinking events in mixed responses.
    const content = message.content.some((part) => part.type !== "toolCall")
        ? message.content.map((part) => (part.type === "toolCall" ? { type: "text" as const, text: "" } : part))
        : [];
    return { ...message, content };
}

function completeResponse(message: AssistantMessage): AssistantMessage {
    return message.stopReason === "stop" || message.stopReason === "toolUse" ? message : withoutToolCalls(message);
}

function completeToolStream(source: ReturnType<Models["streamSimple"]>, streamText: boolean): typeof source {
    return new Proxy(source, {
        get(target, key) {
            if (key === "result") return async () => completeResponse(await target.result());
            if (key === Symbol.asyncIterator) {
                return async function* () {
                    for await (const event of target) {
                        switch (event.type) {
                            case "toolcall_start":
                            case "toolcall_delta":
                            case "toolcall_end":
                                break;
                            case "text_start":
                            case "text_delta":
                            case "text_end":
                            case "thinking_start":
                            case "thinking_delta":
                            case "thinking_end":
                                if (streamText)
                                    yield { ...event, partial: structuredClone(withoutToolCalls(event.partial)) };
                                break;
                            case "done":
                                yield { ...event, message: completeResponse(event.message) };
                                break;
                            case "error":
                                yield { ...event, error: withoutToolCalls(event.error) };
                                break;
                            default:
                                // A provider can mutate a partial again before Pi's next checkpoint.
                                yield { ...event, partial: structuredClone(withoutToolCalls(event.partial)) };
                        }
                    }
                };
            }
            const value = Reflect.get(target, key, target);
            return typeof value === "function" ? value.bind(target) : value;
        },
    });
}

function denied(model: Model<Api>): AssistantMessage {
    return {
        role: "assistant",
        content: [],
        api: model.api,
        provider: model.provider,
        model: model.id,
        timestamp: Date.now(),
        stopReason: "aborted",
        errorMessage: "Model request was not admitted",
        usage: {
            input: 0,
            output: 0,
            cacheRead: 0,
            cacheWrite: 0,
            totalTokens: 0,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
        },
    };
}

export function withCompleteToolCalls(models: Models, streamText = true, allowed?: () => Promise<boolean | ModelOwner>): Models {
    return new Proxy(models, {
        get(target, key) {
            const value = Reflect.get(target, key, target);
            if (typeof value !== "function") return value;
            if (key === "stream" || key === "streamSimple" || key === "streamDeferred") {
                return (...args: unknown[]) => {
                    const start = (owner: true | ModelOwner = true) => completeToolStream(
                        Reflect.apply(value, target, owner === true ? args : gatewayArguments(owner, key, args)), streamText,
                    );
                    if (!allowed) return start();
                    const stream = createAssistantMessageEventStream();
                    const abort = () =>
                        stream.push({ type: "error", reason: "aborted", error: denied(args[0] as Model<Api>) });
                    void allowed()
                        .then(async (ok) => {
                            if (!ok) return abort();
                            const source = start(ok);
                            for await (const event of source) stream.push(event);
                            stream.end(await source.result());
                        })
                        .catch(abort);
                    return stream;
                };
            }
            if (key === "complete" || key === "completeSimple" || key === "fetchDeferred") {
                return async (...args: unknown[]) => {
                    const owner = allowed ? await allowed() : true;
                    if (!owner) return denied(args[0] as Model<Api>);
                    return completeResponse(await Reflect.apply(value, target,
                        owner === true ? args : gatewayArguments(owner, key, args)));
                };
            }
            return value.bind(target);
        },
    });
}
