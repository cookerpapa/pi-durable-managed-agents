import { BACKGROUND_CONTEXT, type Context } from "@earendil-works/chord/context";
import {
    ROOT_CONVERSATION_ID, type CommitResult, type ConversationId, type ConversationQuery, type Cursor,
    type DocumentAddress, type DocumentId, type DocumentPoint, type DocumentQuery, type EntryId, type EntryQuery,
    type EntryRecord, type Id, type Seq, type Storage, type StorageWrite, type SubmissionId, type SubmissionQuery,
    type TaskId, type TaskQuery,
} from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { KafkaStorageView } from "./kafka-storage-view.ts";
import { waitForProjection, type KafkaWriter } from "./kafka-writer.ts";
import type { SessionLease, TurnClaim, RenewedProjection } from "./session-leases.ts";
import { nativeNextId } from "./storage.ts";
import type { LogPosition } from "./session-log.ts";

export const REFRESH_GROWTH_BYTES = 8 * 1024 * 1024;
const ESTIMATED_HEAP_FACTOR = 3;

type Owner = { lease: SessionLease; signal: AbortSignal; deliveries?: Map<string, number> };

export class KafkaSessionStorage implements Storage {
    private readonly pool: Pool;
    private readonly writer: KafkaWriter;
    private readonly sessionId: string;
    private readonly epoch: string;
    private owner?: Owner;
    private nextSequence: number;
    private nextObjectId: number;
    private view: KafkaStorageView;
    private refreshing?: AbortController;
    private writes = 0;
    private committedNextId: number;
    private readonly reads = new Set<Promise<unknown>>();
    private lastPosition?: LogPosition;
    private pending: Promise<unknown> = Promise.resolve();
    private failed: unknown;
    private closing: Promise<void> | undefined;

    private constructor(pool: Pool, writer: KafkaWriter, owner: Owner, nextId: number, nextSeq: number, view: KafkaStorageView) {
        this.view = view;
        this.pool = pool;
        this.writer = writer;
        this.sessionId = owner.lease.sessionId;
        this.epoch = owner.lease.epoch;
        this.owner = owner;
        this.nextObjectId = nextId;
        this.committedNextId = nextId;
        this.nextSequence = nextSeq;
    }

    static async open(pool: Pool, writer: KafkaWriter, lease: SessionLease, signal: AbortSignal): Promise<KafkaSessionStorage> {
        const initial = await KafkaStorageView.load(pool, writer.topic, lease, signal);
        if (!initial) throw new Error("No initial Kafka storage snapshot");
        return new KafkaSessionStorage(pool, writer, { lease, signal }, initial.nextId, initial.nextSeq, initial.view);
    }

    private async read<T>(run: (view: KafkaStorageView) => Promise<T>): Promise<T> {
        if (this.closing) throw new Error("KafkaSessionStorage is closed");
        this.refreshing?.abort();
        const reading = run(this.view);
        this.reads.add(reading);
        try {
            return await reading;
        } finally {
            this.reads.delete(reading);
        }
    }

    conversation(id: ConversationId, context: Context) {
        return this.read(v => v.memory.conversation(id, context));
    }

    scanConversations(query: ConversationQuery, limit: number, cursor: Cursor | undefined, context: Context) {
        return this.read(v => v.memory.scanConversations(query, limit, cursor, context));
    }

    findDocument(address: DocumentAddress, at: DocumentPoint, context: Context) {
        return this.read(v => v.memory.findDocument(address, at, context));
    }

    document(id: DocumentId, at: DocumentPoint, context: Context) {
        return this.read(v => v.memory.document(id, at, context));
    }

    scanDocuments(query: DocumentQuery, limit: number, cursor: Cursor | undefined, context: Context) {
        return this.read(v => v.memory.scanDocuments(query, limit, cursor, context));
    }

    entry(id: EntryId, context: Context): Promise<{ entry: EntryRecord; commitSeq: Seq } | undefined>;
    entry(conversationId: ConversationId, id: EntryId, context: Context): Promise<{ entry: EntryRecord; commitSeq: Seq } | undefined>;
    entry(first: EntryId | ConversationId, second: EntryId | Context, context?: Context) {
        return this.read(v => {
            const id = typeof second === "number" ? second : first;
            if (v.history && id < v.firstLocalId) return v.history.readEntry(first, second, context);
            return context === undefined
                ? v.memory.entry(first as EntryId, second as Context)
                : v.memory.entry(first as ConversationId, second as EntryId, context);
        });
    }

    findLatestHeadMarker(conversation: ConversationId, at: EntryId | undefined, context: Context) {
        return this.read(async v => {
            const marker = await v.memory.findLatestHeadMarker(conversation, at, context);
            return marker ?? v.history?.readLatestHeadMarker(conversation, at);
        });
    }

    scanEntries(query: EntryQuery, limit: number, cursor: Cursor | undefined, context: Context) {
        return this.read(async v => {
            if (!v.history || (query.minEntryId ?? 0) >= v.firstLocalId) return v.memory.scanEntries(query, limit, cursor, context);
            const local = await v.memory.scanEntries(query, limit + 1, cursor, context);
            return v.history.readEntries(query, limit, cursor, local.items);
        });
    }

    task(id: TaskId, context: Context) {
        return this.read(async v => (await v.memory.task(id, context)) ?? (id < v.firstLocalId ? v.work?.task(id) : undefined));
    }

    scanTasks(query: TaskQuery, limit: number, cursor: Cursor | undefined, context: Context) {
        return this.read(async v => {
            if (!v.work || (query.status !== undefined && query.status !== "terminal")) {
                return v.memory.scanTasks(query, limit, cursor, context);
            }
            const local = await v.memory.scanTasks(query, limit + 1, cursor, context);
            return v.work.scan("tasks", query, limit, cursor, local.items);
        });
    }

    submission(id: SubmissionId, context: Context) {
        return this.read(async v => (await v.memory.submission(id, context)) ?? (id < v.firstLocalId ? v.work?.submission(id) : undefined));
    }

    scanSubmissions(query: SubmissionQuery, limit: number, cursor: Cursor | undefined, context: Context) {
        return this.read(async v => {
            if (!v.work || query.status === "queued" || query.status === "placed") {
                return v.memory.scanSubmissions(query, limit, cursor, context);
            }
            const local = await v.memory.scanSubmissions(query, limit + 1, cursor, context);
            return v.work.scan("submissions", query, limit, cursor, local.items);
        });
    }

    submissionByRequest(conversationId: ConversationId, requestId: string, context: Context) {
        const owner = this.owner;
        const reserved = owner && !owner.signal.aborted && owner.deliveries?.has(conversationId + ":" + requestId);
        return this.read(async v => {
            const local = await v.memory.submissionByRequest(conversationId, requestId, context);
            if (local || reserved || conversationId >= v.firstLocalId) return local;
            return v.work?.submissionByRequest(conversationId, requestId);
        });
    }

    beginReservedDelivery(lease: SessionLease, conversationId: ConversationId, requestId: string) {
        const owner = this.owner;
        if (!owner || owner.lease !== lease) throw new Error("Platform mail no longer belongs to this Turn");
        this.assertOwner(owner);
        this.refreshing?.abort();
        const deliveries = owner.deliveries ??= new Map();
        const key = conversationId + ":" + requestId;
        deliveries.set(key, (deliveries.get(key) ?? 0) + 1);
        return () => {
            const count = deliveries.get(key) ?? 0;
            if (count > 1) deliveries.set(key, count - 1);
            else deliveries.delete(key);
        };
    }

    get initialAgent() { return this.view.initialAgent; }

    get estimatedBytes(): number {
        return 64 * 1024 + (this.view.storedBytes + this.view.appendedBytes) * ESTIMATED_HEAP_FACTOR;
    }

    get refreshDue(): boolean {
        return !this.refreshing && this.growthBytes >= REFRESH_GROWTH_BYTES;
    }

    get growthBytes(): number {
        return this.view.appendedBytes * ESTIMATED_HEAP_FACTOR;
    }

    get pendingAllocation(): boolean {
        return this.committedNextId !== this.nextObjectId;
    }

    async refresh(proof: RenewedProjection): Promise<boolean> {
        const owner = this.owner;
        const original = this.view;
        if (!owner || !this.refreshDue || proof.lease !== owner.lease) return false;
        const eligible = () => this.view === original && this.owner === owner && !owner.signal.aborted
            && !this.closing && !this.failed && !owner.deliveries?.size && !this.writes && !this.reads.size
            && this.committedNextId === this.nextObjectId
            && proof.nextSeq === String(this.nextSequence) && performance.now() < proof.deadline;
        if (!eligible()) return false;

        // A read, write, allocation or lease transition invalidates this attempt, even if it finishes before load().
        const attempt = this.refreshing = new AbortController();
        const signal = AbortSignal.any([attempt.signal, owner.signal]);
        try {
            const candidate = await KafkaStorageView.load(this.pool, this.writer.topic, owner.lease, signal, {
                nextId: this.nextObjectId, nextSeq: this.nextSequence, previous: original.memory,
            });
            if (!candidate) return false;
            if (signal.aborted || !eligible() || candidate.nextId !== this.nextObjectId || candidate.nextSeq !== this.nextSequence) {
                await candidate.view.memory.close(BACKGROUND_CONTEXT);
                return false;
            }
            // No await between validation and installation. Only this adapter owns the allocator and writer.
            this.view = candidate.view;
            await original.memory.close(BACKGROUND_CONTEXT);
            return true;
        } catch (error) {
            if (signal.aborted) return false;
            throw error;
        } finally {
            this.refreshing = undefined;
        }
    }

    async park(lease: SessionLease): Promise<boolean> {
        if (this.owner?.lease !== lease) return false;
        this.refreshing?.abort();
        const seq = this.nextSequence;
        this.owner = undefined;
        await this.pending;
        await Promise.allSettled(this.reads);
        return !this.failed && !this.closing && seq === this.nextSequence;
    }

    rebind(lease: TurnClaim, signal: AbortSignal): boolean {
        if (this.owner || this.failed || this.closing || signal.aborted
            || lease.sessionId !== this.sessionId || lease.epoch !== this.epoch
            || lease.projectedNextSeq !== String(this.nextSequence)) return false;
        this.owner = { lease, signal };
        return true;
    }

    async mintId<I extends Id<string>>(): Promise<I> {
        this.assertOwner(this.owner);
        if (!Number.isSafeInteger(this.nextObjectId)) throw new Error("ID space is exhausted");
        this.refreshing?.abort();
        return this.nextObjectId++ as I;
    }

    async commit(
        batches: readonly (readonly StorageWrite[])[], receive: (index: number, seq: Seq) => void, context: Context,
    ): Promise<CommitResult> {
        const owner = this.owner;
        this.assertOwner(owner);
        const detached = structuredClone(batches);
        this.refreshing?.abort();
        this.writes++;
        const view = this.view;
        const write = this.pending.then(async (): Promise<CommitResult> => {
            const seqs: Seq[] = [];
            try {
                for (const batch of detached) {
                    this.assertOwner(owner, true);
                    let prepared;
                    try {
                        // Unloaded Entry IDs remain taken. Only existing mutable records can reuse old IDs.
                        for (const write of batch) {
                            if (write.type === "document.change" || write.type === "document.retire") continue;
                            const id = "record" in write ? write.record.id : write.value.id;
                            if (id >= view.firstLocalId || (write.type === "conversation" && id === ROOT_CONVERSATION_ID)) continue;
                            if (write.type === "task" && await view.memory.task(write.value.id, context)) continue;
                            if (write.type === "submission" && await view.memory.submission(write.value.id, context)) continue;
                            throw new Error(`ID ${id} is below the Session allocation boundary`);
                        }
                        prepared = view.memory.prepareCommit(batch);
                    } catch (refused) {
                        return { kind: "refused", stored: seqs.length, refused };
                    }
                    // Pi allocates on one mutation line. A later creation can pass a rolled-back ID,
                    // but the allocator alone can also include a transaction Pi hasn't submitted yet.
                    const committedNextId = nativeNextId(prepared.writes, this.committedNextId);
                    const record = {
                        kind: "commit", sessionId: this.sessionId, epoch: this.epoch,
                        seq: prepared.seq, writes: prepared.writes, nextId: Math.max(this.nextObjectId, committedNextId),
                    } as const;
                    this.assertOwner(owner, true);
                    const position = await this.writer.publish(record);
                    this.lastPosition = position;
                    seqs.push(record.seq);
                    prepared.apply();
                    this.nextObjectId = Math.max(this.nextObjectId, record.nextId);
                    this.nextSequence = record.seq + 1;
                    this.committedNextId = committedNextId;
                    view.appendedBytes += position.bytes ?? Buffer.byteLength(JSON.stringify(record));
                }
                return { kind: "stored", stored: seqs.length };
            } catch (error) {
                this.failed = error || new Error("Unknown Kafka commit outcome", { cause: error });
                throw this.failed;
            } finally {
                // An uncertain send cannot undo acknowledgements for earlier records.
                try {
                    for (const [index, seq] of seqs.entries()) receive(index, seq);
                } finally {
                    this.writes--;
                }
            }
        });
        this.pending = write.catch(() => {});
        return write;
    }

    private assertOwner(owner?: Owner, admitted = false): void {
        if (!admitted && this.closing) throw new Error("KafkaSessionStorage is closed");
        if (this.failed) throw this.failed;
        if (!owner || owner !== this.owner || owner.signal.aborted) {
            throw new Error("Session Kafka writer has no active Turn lease");
        }
    }

    async waitUntilProjected(signal: AbortSignal, pause?: (ms: number) => Promise<void>): Promise<void> {
        signal.throwIfAborted();
        if (this.lastPosition) await waitForProjection(this.pool, this.writer.topic, this.lastPosition, signal, pause);
    }

    close(context: Context): Promise<void> {
        this.refreshing?.abort();
        return this.closing ??= this.pending.then(async () => {
            await Promise.allSettled(this.reads);
            await this.view.memory.close(context);
            if (this.failed) throw this.failed;
        });
    }
}
