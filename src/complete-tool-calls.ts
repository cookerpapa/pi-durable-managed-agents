import type { AssistantMessage } from "@earendil-works/pi-ai";
import type { Models } from "@earendil-works/pi-ai/models";

function withoutToolCalls(message: AssistantMessage): AssistantMessage {
    // Preserve content indexes for text and thinking events in mixed responses.
    const content = message.content.some((part) => part.type !== "toolCall")
        ? message.content.map((part) => part.type === "toolCall" ? { type: "text" as const, text: "" } : part)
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
                                if (streamText) yield { ...event, partial: structuredClone(withoutToolCalls(event.partial)) };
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

export function withCompleteToolCalls(models: Models, streamText = true): Models {
    return new Proxy(models, {
        get(target, key) {
            const value = Reflect.get(target, key, target);
            if (typeof value !== "function") return value;
            if (key === "stream" || key === "streamSimple" || key === "streamDeferred") {
                return (...args: unknown[]) => completeToolStream(Reflect.apply(value, target, args), streamText);
            }
            if (key === "complete" || key === "completeSimple" || key === "fetchDeferred") {
                return async (...args: unknown[]) => completeResponse(await Reflect.apply(value, target, args));
            }
            return value.bind(target);
        },
    });
}
