import type { ConversationId } from "@earendil-works/pi-durable";

/** A Worker owns one set for the lifetime of a physical Session lease. */
export class MailHints {
    private readonly pending = new Map<ConversationId, symbol>();
    private readonly idle = new Set<ConversationId>();

    takeIdleChecks() {
        const ready = [...this.idle];
        this.idle.clear();
        return ready;
    }

    recheck(conversationId: ConversationId): void {
        if (this.pending.has(conversationId)) this.idle.add(conversationId);
    }

    mark(conversationId: ConversationId): void {
        this.idle.add(conversationId);
        this.pending.set(conversationId, Symbol());
    }

    get(conversationId: ConversationId): symbol | undefined {
        return this.pending.get(conversationId);
    }

    clear(conversationId: ConversationId, observed: symbol): void {
        if (this.pending.get(conversationId) === observed) this.pending.delete(conversationId);
    }
}
