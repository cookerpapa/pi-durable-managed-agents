import type { ConversationId } from "@earendil-works/pi-durable";

/** A Worker owns one set for the lifetime of a physical Session lease. */
export class SteerHints {
    private readonly pending = new Map<ConversationId, symbol>();

    mark(conversationId: ConversationId): void {
        this.pending.set(conversationId, Symbol());
    }

    get(conversationId: ConversationId): symbol | undefined {
        return this.pending.get(conversationId);
    }

    clear(conversationId: ConversationId, observed: symbol): void {
        if (this.pending.get(conversationId) === observed) this.pending.delete(conversationId);
    }
}
