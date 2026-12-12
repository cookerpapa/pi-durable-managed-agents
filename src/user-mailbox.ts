import { copyJson } from "@earendil-works/chord/json";
import type { Context } from "@earendil-works/chord/context";
import {
    InboxDoc,
    type Conversation,
    type Harness,
    type InboxItem,
    type Storage,
    type SubmissionId,
    type SubmissionRecord,
    type UserInput,
} from "@earendil-works/pi-durable";

export type UserMailMode = "steer" | "followUp";
type EditResult = "updated" | "unchanged" | "unavailable" | "not_queued";
type InputItem = Extract<InboxItem, { mode: UserMailMode }>;

type MailboxOptions = {
    harness: Harness;
    storage: Storage;
    conversation: Conversation;
    userId: string;
};

function validateMode(mode: UserMailMode): void {
    if (mode !== "steer" && mode !== "followUp") throw new Error("Invalid user mail mode");
}

/**
 * Host-side operations for one authenticated user's mail in an open, writable Harness.
 * The host supplies the authorized Conversation and the Storage behind that Harness.
 */
export function createUserMailbox({ harness, storage, conversation, userId }: MailboxOptions) {
    if (!userId.trim()) throw new Error("An authenticated user ID is required");
    const prefix = "user:" + JSON.stringify(userId) + ":";
    const isOwnInput = (record: SubmissionRecord | undefined) =>
        record?.conversationId === conversation.id && record.type === "input"
        && record.requestId?.startsWith(prefix) === true;
    const isInput = (item: InboxItem): item is InputItem => item.mode !== "write";

    return {
        async submit(
            input: { requestId: string; mode: UserMailMode; content: UserInput },
            context: Context,
        ) {
            validateMode(input.mode);
            if (!input.requestId.trim()) throw new Error("A stable user submission request ID is required");
            return conversation.submit({
                type: "input",
                content: input.content,
                whenBusy: input.mode,
                requestId: prefix + input.requestId,
            }, context);
        },

        pending(context: Context) {
            // Read the native queue and its receipts together on the Harness's Session line.
            // A read-only commit callback emits no Storage writes.
            return conversation.commit(async (tx) => {
                const { items } = await tx.doc(InboxDoc, conversation.id);
                if (items.length === 0) return [];
                const queued = await storage.scanSubmissions({
                    conversationId: conversation.id,
                    status: "queued",
                }, items.length, undefined, context);
                const ids = new Set(queued.items.filter(isOwnInput).map((item) => item.id));
                return items.filter(isInput).filter((item) => ids.has(item.id)).map((item) => ({
                    id: item.id,
                    mode: item.mode,
                    content: copyJson(item.content),
                }));
            }, context);
        },

        move(
            input: { id: SubmissionId; relativeTo: SubmissionId; position: "before" | "after" },
            context: Context,
        ): Promise<EditResult> {
            if (input.position !== "before" && input.position !== "after") throw new Error("Invalid move position");
            return conversation.commit(async (tx) => {
                const source = await storage.submission(input.id, context);
                const anchor = await storage.submission(input.relativeTo, context);
                if (!isOwnInput(source) || !isOwnInput(anchor)) return "unavailable";
                const { items } = await tx.doc(InboxDoc, conversation.id);
                const from = items.findIndex((item) => item.id === input.id && isInput(item));
                const relative = items.findIndex((item) => item.id === input.relativeTo && isInput(item));
                if (from < 0 || relative < 0) return "not_queued";
                const insertion = relative + (input.position === "after" ? 1 : 0);
                const to = insertion - (from < insertion ? 1 : 0);
                if (from === to) return "unchanged";
                const moved = copyJson(items[from]) as InboxItem;
                items.splice(from, 1);
                items.splice(to, 0, moved);
                return "updated";
            }, context);
        },

        changeMode(id: SubmissionId, mode: UserMailMode, context: Context): Promise<EditResult> {
            validateMode(mode);
            return conversation.commit(async (tx) => {
                if (!isOwnInput(await storage.submission(id, context))) return "unavailable";
                const { items } = await tx.doc(InboxDoc, conversation.id);
                const item = items.find((item) => item.id === id);
                if (!item || !isInput(item)) return "not_queued";
                if (item.mode === mode) return "unchanged";
                item.mode = mode;
                return "updated";
            }, context);
        },

        async withdraw(id: SubmissionId, context: Context) {
            const record = await storage.submission(id, context);
            if (!isOwnInput(record)) return { status: "unavailable" as const };
            const inbox = record?.status === "queued" ? await harness.snapshot(InboxDoc, conversation.id, context) : undefined;
            const item = inbox?.items.find((item) => item.id === id);
            const status = await harness.abortSubmission(id, context, conversation.id);
            if (status === "aborted" && item && isInput(item)) {
                return { status, content: copyJson(item.content) };
            }
            return { status };
        },
    };
}
