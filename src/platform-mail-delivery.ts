import type { Context } from "@earendil-works/chord";
import {
    ConversationBusy,
    defineExtension,
    GenerationTask,
    hook,
    LiveDoc,
    type ConversationId,
    type Harness,
} from "@earendil-works/pi-durable";
import { platformMailRequestId, type PlatformMailbox } from "./platform-mailbox.ts";
import type { SessionLease } from "./session-leases.ts";
import type { SteerHints } from "./steer-hints.ts";
import type { UserMailMode } from "./user-mailbox.ts";

/** Install the hooks before opening the Worker-owned Harness; open it only once capacity is available. */
export function createPlatformMailDelivery(
    mailbox: PlatformMailbox,
    sessionId: string,
    getHarness: () => Harness,
    lease?: SessionLease,
    steerHints?: SteerHints,
    signal?: AbortSignal,
) {
    async function deliver(conversationId: ConversationId, context: Context, boundary?: UserMailMode,
        reservedOnly = false, turnId?: string, prepare?: () => Promise<void>) {
        signal?.throwIfAborted();
        const hints = boundary === "steer" ? steerHints : undefined;
        const observed = hints?.get(conversationId);
        if (hints && !observed) return;

        const harness = getHarness();
        let conversation = await harness.conversation(conversationId, context);
        if (conversation && boundary === undefined && (await harness.snapshot(LiveDoc, conversationId, context))?.run) return;
        if (!conversation && !prepare) throw new Error("The target Pi Conversation is not open");

        const target = { sessionId, conversationId };
        const mail = await mailbox.reserve(target, boundary, lease, reservedOnly, turnId);
        if (!mail) {
            if (observed) hints?.clear(conversationId, observed);
            return;
        }
        await prepare?.();
        conversation ??= await harness.conversation(conversationId, context);
        if (!conversation) throw new Error("The target Pi Conversation is not open");
        try {
            signal?.throwIfAborted();
            const submission = await conversation.submit({
                type: "input",
                content: mail.content,
                whenBusy: boundary === undefined ? "reject" : mail.mode,
                requestId: platformMailRequestId(mail.id),
            }, context);
            if (observed && !mail.hasMore) hints?.clear(conversationId, observed);
            return submission.id;
        } catch (error) {
            // If an idle wake raced another input, the next eligible boundary can finish this reservation.
            if (boundary === undefined && error instanceof ConversationBusy) return;
            throw error;
        }
    }

    return {
        extension: defineExtension({
            name: "platform-mail",
            hooks: [hook(GenerationTask, {
                async afterTools(_assistant, _results, api, context) {
                    await deliver(api.conversationId, context, "steer");
                },
                async onYield(_answer, api, context) {
                    await deliver(api.conversationId, context, "followUp");
                    return undefined;
                },
            })],
        }),
        deliverIdle: (conversationId: ConversationId, context: Context) => deliver(conversationId, context),
        async deliverSessionIdle(turnId: string, context: Context, reservedOnly = false, prepare?: () => Promise<void>) {
            for (const conversationId of await mailbox.idleTargets(sessionId, reservedOnly)) {
                const submission = await deliver(conversationId, context, undefined, reservedOnly, turnId, prepare);
                if (submission !== undefined) return submission;
            }
        },
    };
}
