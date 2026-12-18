import type { Op } from "@earendil-works/chord/delta";
import type { JsonValue } from "@earendil-works/chord/json";
import type { DocumentContent, JsonObject, StorageWrite } from "@earendil-works/pi-durable";
import type { NativeCommit } from "./native-projection.ts";

export type LiveVersions = Record<string, number | null>;

export function isDraftOp(op: Op): boolean {
    return op[0] !== "r" && op[1][0] === "generation" && op[1][1] === "message";
}

function withoutMessage(value: JsonValue): JsonValue {
    if (!value || typeof value !== "object" || Array.isArray(value) || !("message" in value)) return value;
    const { message, ...generation } = value;
    return generation;
}

function checkpoint(value: JsonObject): JsonObject {
    const generation = withoutMessage(value.generation);
    return generation === value.generation ? value : { ...value, generation };
}

// A deferred text append may share a commit with other changes to the same document.
function projectDelta(content: Extract<DocumentContent, { kind: "delta" }>): Op[] {
    const ops: Op[] = [];
    for (const op of content.ops) {
        if (isDraftOp(op)) continue;
        if (op[0] === "s" && op[1].length === 1 && op[1][0] === "generation") {
            ops.push(["s", op[1], withoutMessage(op[2])]);
        } else if (op[0] === "r" && op[1] && typeof op[1] === "object" && !Array.isArray(op[1])) {
            ops.push(["r", checkpoint(op[1])]);
        } else ops.push(op);
    }
    return ops;
}

export function projectLive(commit: NativeCommit, live: LiveVersions): NativeCommit {
    let projected: StorageWrite[] | undefined;
    for (const [index, write] of commit.writes.entries()) {
        let stored: StorageWrite | undefined = write;
        if (write.type === "document.create" || write.type === "document.copy") {
            const { record } = write;
            if (record.kind === "pi.live" && record.scope.kind === "conversation" && record.history === "latest") {
                if (write.type === "document.create") {
                    live[record.id] = write.content.version;
                    stored = { ...write, content: { ...write.content, value: checkpoint(write.content.value) } };
                } else live[record.id] = live[write.source.id] ?? null;
            }
        } else if (write.type === "document.retire") {
            delete live[write.id];
        } else if (write.type === "document.change" && Object.hasOwn(live, write.id)) {
            const { content } = write;
            if (content.kind === "base") {
                live[write.id] = content.version;
                stored = { ...write, content: { ...content, value: checkpoint(content.value) } };
            } else if (live[write.id] === content.version && content.ops.length) {
                const ops = projectDelta(content);
                stored = ops.length ? { ...write, content: { ...content, ops } } : undefined;
            }
        }
        if (stored !== write) projected ??= commit.writes.slice(0, index);
        if (stored) projected?.push(stored);
    }
    return projected ? { ...commit, writes: projected } : commit;
}
