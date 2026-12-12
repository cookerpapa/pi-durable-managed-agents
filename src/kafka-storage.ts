import { BACKGROUND_CONTEXT, type Context } from "@earendil-works/chord/context";
import {
    MemoryStorage, ROOT_CONVERSATION_ID, type CommitResult, type ConversationId, type Cursor, type DocumentContent,
    type DocumentRecord, type EntryId, type EntryQuery, type EntryRecord, type Id, type Seq, type StorageWrite,
} from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { restoreDrafts, type DraftStart } from "./kafka-drafts.ts";
import { inTransaction, SessionQueries } from "./postgres.ts";
import { waitForProjection, type KafkaWriter } from "./kafka-writer.ts";
import type { SessionLease, TurnClaim } from "./session-leases.ts";
import { nativeNextId, PostgresEntries } from "./storage.ts";
import type { LogPosition } from "./session-log.ts";

type Owner = { lease: SessionLease; signal: AbortSignal };

type Revision = { id: string; seq: string; kind: DocumentContent["kind"]; version: number; content: string };

function contentOf(revision: Revision): DocumentContent {
    return revision.kind === "base"
        ? { kind: "base", version: revision.version, value: JSON.parse(revision.content) }
        : { kind: "delta", version: revision.version, ops: JSON.parse(revision.content) };
}

export class KafkaSessionStorage extends MemoryStorage {
    private readonly pool: Pool;
    private readonly writer: KafkaWriter;
    private readonly sessionId: string;
    private readonly epoch: string;
    private owner?: Owner;
    private nextSequence: number;
    private storedBytes = 0;
    private nextObjectId: number;
    private readonly firstLocalId: number;
    private readonly history?: PostgresEntries;
    private readonly reads = new Set<Promise<unknown>>();
    private lastPosition?: LogPosition;
    private pending: Promise<unknown> = Promise.resolve();
    private failed: unknown;
    private closing: Promise<void> | undefined;

    private constructor(pool: Pool, writer: KafkaWriter, owner: Owner, nextId: number, nextSeq: number) {
        super();
        this.pool = pool;
        this.writer = writer;
        this.sessionId = owner.lease.sessionId;
        this.epoch = owner.lease.epoch;
        this.owner = owner;
        this.nextObjectId = nextId;
        this.nextSequence = nextSeq;
        // Keep this split fixed even as the Projector catches up and a warm Harness takes another Turn.
        this.firstLocalId = nextId;
        if (nextSeq > 1) {
            const counted = new Set<EntryId>();
            this.history = new PostgresEntries(new SessionQueries(pool, this.sessionId), this.sessionId, {
                firstLocalId: nextId,
                conversation: (id) => super.conversation(id, BACKGROUND_CONTEXT),
                onRead: (id, bytes) => {
                    if (counted.has(id)) return;
                    counted.add(id);
                    this.storedBytes += bytes;
                },
            });
        }
    }

    static async open(pool: Pool, writer: KafkaWriter, lease: SessionLease, signal: AbortSignal): Promise<KafkaSessionStorage> {
        signal.throwIfAborted();
        const { nextId, nextSeq, snapshot, before } = await inTransaction(pool, "snapshot", async (client) => {
            const db = new SessionQueries(client, lease.sessionId);
            const state = await db.get<{ next_id: string; next_seq: string }>(
                "SELECT next_id,next_seq FROM pi_durable.sessions WHERE session_id=$1",
            );
            const grant = await db.get<{
                epoch: string; lease_id: string; kafka_partition: number | null; next_offset: string | null;
            }>(
                `SELECT f.epoch,t.lease_id,f.kafka_partition,p.next_offset
                 FROM pma_platform.session_fencing f JOIN pma_platform.turns t USING (session_id)
                 LEFT JOIN pi_durable.projection_offsets p ON p.topic=$2 AND p.partition=f.kafka_partition
                 WHERE f.session_id=$1 AND NOT f.epoch_reserved AND t.lease_until>clock_timestamp() AND t.lease_id IS NOT NULL`,
                writer.topic,
            );
            if (!state || grant?.epoch !== lease.epoch || grant.lease_id !== lease.leaseId) {
                throw new Error("Session Kafka writer no longer owns its lease");
            }
            const nextId = Number(state.next_id);
            const nextSeq = Number(state.next_seq);
            if (!Number.isSafeInteger(nextId) || nextId < 2 || !Number.isSafeInteger(nextSeq) || nextSeq < 1) {
                throw new Error("Invalid projected Session metadata");
            }
            const before = grant.kafka_partition === null || grant.next_offset === null
                ? undefined : { partition: grant.kafka_partition, offset: BigInt(grant.next_offset) };
            return { nextId, nextSeq, snapshot: await KafkaSessionStorage.readSnapshot(db, nextSeq - 1), before };
        });
        let recoveredBytes = 0;
        if (snapshot.drafts.size) {
            if (!before) throw new Error("Projected Session drafts have no Kafka replay position");
            await restoreDrafts(snapshot.drafts, nextSeq,
                (first) => writer.readSession(lease.sessionId, first, before, signal), (seq, write) => {
                    recoveredBytes += Buffer.byteLength(JSON.stringify(write));
                    snapshot.add(seq, write);
                });
        }
        signal.throwIfAborted();
        const storage = new KafkaSessionStorage(pool, writer, { lease, signal }, nextId, nextSeq);
        storage.storedBytes = snapshot.bytes + recoveredBytes;
        for (const [seq, writes] of [...snapshot.batches].sort(([a], [b]) => a - b)) {
            storage.prepareCommit(writes, seq as Seq).apply();
        }
        return storage;
    }

    private static async readSnapshot(db: SessionQueries, last: number) {
        const batches = new Map<number, StorageWrite[]>();
        const drafts = new Map<string, DraftStart>();
        let bytes = 0;
        const count = (encoded: string) => { bytes += Buffer.byteLength(encoded); };
        const add = (seq: number, write: StorageWrite) => {
            let batch = batches.get(seq);
            if (!batch) batches.set(seq, batch = []);
            batch.push(write);
        };
        if (!last) return { batches, drafts, add, bytes };
        for (const [table, type] of [["conversations","conversation"],["tasks","task"],["submissions","submission"]] as const) {
            for (const row of await db.all<{ record: string }>(`SELECT record FROM pi_durable.${table} WHERE session_id=$1`)) {
                count(row.record);
                add(last, { type, value: JSON.parse(row.record) });
            }
        }
        const revisions = new Map<string, Revision[]>();
        for (const row of await db.all<Revision>(
            "SELECT document_id AS id,seq,kind,version,content FROM pi_durable.document_revisions WHERE session_id=$1 ORDER BY document_id,seq",
        )) {
            count(row.content);
            let history = revisions.get(row.id);
            if (!history) revisions.set(row.id, history = []);
            history.push(row);
        }
        for (const row of await db.all<{ record: string; kafka_draft_start: DraftStart | null }>(
            "SELECT record,kafka_draft_start FROM pi_durable.documents WHERE session_id=$1",
        )) {
            count(row.record);
            const { createdAt, retiredAt, ...record } = JSON.parse(row.record) as DocumentRecord;
            if (row.kafka_draft_start) drafts.set(String(record.id), row.kafka_draft_start);
            const [base, ...tail] = revisions.get(String(record.id)) ?? [];
            if (base?.kind === "delta" || (!base && retiredAt === undefined)) throw new Error("Projected document has no base");
            // Current-only documents can have a compacted base or just a tombstone.
            add(createdAt, { type: "document.create", record, content: {
                kind: "base", value: base ? JSON.parse(base.content) : {}, version: base?.version ?? 1,
            } });
            for (const rev of tail) add(Number(rev.seq), { type: "document.change", id: record.id, content: contentOf(rev) });
            if (retiredAt !== undefined) add(retiredAt, { type: "document.retire", id: record.id });
        }
        if (!batches.has(last)) batches.set(last, []);
        return { batches, drafts, add, bytes };
    }

    private async read<T>(run: () => Promise<T>): Promise<T> {
        if (this.closing) throw new Error("KafkaSessionStorage is closed");
        const reading = run();
        this.reads.add(reading);
        try {
            return await reading;
        } finally {
            this.reads.delete(reading);
        }
    }

    override entry(id: EntryId, context: Context): Promise<{ entry: EntryRecord; commitSeq: Seq } | undefined>;
    override entry(conversationId: ConversationId, id: EntryId, context: Context): Promise<{ entry: EntryRecord; commitSeq: Seq } | undefined>;
    override entry(first: EntryId | ConversationId, second: EntryId | Context, context?: Context) {
        const id = typeof second === "number" ? second : first;
        const history = this.history;
        if (history && id < this.firstLocalId) {
            return this.read(() => history.readEntry(first, second, context));
        }
        return context === undefined
            ? super.entry(first as EntryId, second as Context)
            : super.entry(first as ConversationId, second as EntryId, context);
    }

    override findLatestHeadMarker(conversation: ConversationId, at: EntryId | undefined, context: Context) {
        if (!this.history) return super.findLatestHeadMarker(conversation, at, context);
        return this.read(async () => {
            const marker = await super.findLatestHeadMarker(conversation, at, context);
            return marker ?? this.history?.readLatestHeadMarker(conversation, at);
        });
    }

    override scanEntries(query: EntryQuery, limit: number, cursor: Cursor | undefined, context: Context) {
        const history = this.history;
        if (!history || (query.minEntryId ?? 0) >= this.firstLocalId) return super.scanEntries(query, limit, cursor, context);
        return this.read(async () => {
            const local = await super.scanEntries(query, limit + 1, cursor, context);
            return history.readEntries(query, limit, cursor, local.items);
        });
    }

    get estimatedBytes(): number {
        return 64 * 1024 + this.storedBytes * 3;
    }

    async park(lease: SessionLease): Promise<boolean> {
        if (this.owner?.lease !== lease) return false;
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

    override async mintId<I extends Id<string>>(): Promise<I> {
        this.assertOwner(this.owner);
        if (!Number.isSafeInteger(this.nextObjectId)) throw new Error("ID space is exhausted");
        return this.nextObjectId++ as I;
    }

    override async commit(
        batches: readonly (readonly StorageWrite[])[], receive: (index: number, seq: Seq) => void, context: Context,
    ): Promise<CommitResult> {
        const owner = this.owner;
        this.assertOwner(owner);
        const detached = structuredClone(batches);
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
                            if (id >= this.firstLocalId || (write.type === "conversation" && id === ROOT_CONVERSATION_ID)) continue;
                            if (write.type === "task" && await super.task(write.value.id, context)) continue;
                            if (write.type === "submission" && await super.submission(write.value.id, context)) continue;
                            throw new Error(`ID ${id} is below the Session allocation boundary`);
                        }
                        prepared = this.prepareCommit(batch);
                    } catch (refused) {
                        return { kind: "refused", stored: seqs.length, refused };
                    }
                    const record = {
                        kind: "commit", sessionId: this.sessionId, epoch: this.epoch,
                        seq: prepared.seq, writes: prepared.writes, nextId: nativeNextId(batch, this.nextObjectId),
                    } as const;
                    this.assertOwner(owner, true);
                    const position = await this.writer.publish(record);
                    this.lastPosition = position;
                    seqs.push(record.seq);
                    prepared.apply();
                    this.nextObjectId = Math.max(this.nextObjectId, record.nextId);
                    this.nextSequence = record.seq + 1;
                    this.storedBytes += position.bytes ?? Buffer.byteLength(JSON.stringify(record));
                }
                return { kind: "stored", stored: seqs.length };
            } catch (error) {
                this.failed = error || new Error("Unknown Kafka commit outcome", { cause: error });
                throw this.failed;
            } finally {
                // An uncertain send cannot undo acknowledgements for earlier records.
                for (const [index, seq] of seqs.entries()) receive(index, seq);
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

    async waitUntilProjected(signal: AbortSignal): Promise<void> {
        signal.throwIfAborted();
        if (this.lastPosition) await waitForProjection(this.pool, this.writer.topic, this.lastPosition, signal);
    }

    override close(context: Context): Promise<void> {
        return this.closing ??= this.pending.then(async () => {
            await Promise.allSettled(this.reads);
            await super.close(context);
            if (this.failed) throw this.failed;
        });
    }
}
