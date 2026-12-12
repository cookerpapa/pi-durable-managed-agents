import type { Context } from "@earendil-works/chord";
import { MemoryStorage, type DocumentContent, type DocumentRecord, type Id, type Seq, type StorageWrite } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { restoreDrafts, type DraftStart } from "./kafka-drafts.ts";
import { inTransaction, SessionQueries } from "./postgres.ts";
import { waitForProjection, type KafkaWriter } from "./kafka-writer.ts";
import type { SessionLease } from "./session-leases.ts";
import { nativeNextId } from "./storage.ts";
import type { LogPosition } from "./session-log.ts";

type Revision = { id: string; seq: string; kind: DocumentContent["kind"]; version: number; content: string };

function contentOf(revision: Revision): DocumentContent {
    return revision.kind === "base"
        ? { kind: "base", version: revision.version, value: JSON.parse(revision.content) }
        : { kind: "delta", version: revision.version, ops: JSON.parse(revision.content) };
}

export class KafkaSessionStorage extends MemoryStorage {
    private readonly pool: Pool;
    private readonly writer: KafkaWriter;
    private readonly lease: SessionLease;
    private nextObjectId: number;
    private lastPosition?: LogPosition;
    private pending: Promise<unknown> = Promise.resolve();
    private failed: unknown;
    private closing: Promise<void> | undefined;

    private constructor(pool: Pool, writer: KafkaWriter, lease: SessionLease, nextId: number) {
        super();
        this.pool = pool;
        this.writer = writer;
        this.lease = lease;
        this.nextObjectId = nextId;
    }

    static async open(pool: Pool, writer: KafkaWriter, lease: SessionLease, signal: AbortSignal): Promise<KafkaSessionStorage> {
        signal.throwIfAborted();
        const { nextId, nextSeq, snapshot, before } = await inTransaction(pool, "snapshot", async (client) => {
            const db = new SessionQueries(client, lease.sessionId);
            const state = await db.get<{ next_id: string; next_seq: string; projected_epoch: string; projected_open: boolean }>(
                "SELECT next_id,next_seq,projected_epoch,projected_open FROM pi_durable.sessions WHERE session_id=$1",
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
            if (!state?.projected_open || state.projected_epoch !== lease.epoch || grant?.epoch !== lease.epoch || grant.lease_id !== lease.leaseId) {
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
        if (snapshot.drafts.size) {
            if (!before) throw new Error("Projected Session drafts have no Kafka replay position");
            await restoreDrafts(snapshot.drafts, nextSeq,
                (first) => writer.readSession(lease.sessionId, first, before, signal), snapshot.add);
        }
        signal.throwIfAborted();
        const storage = new KafkaSessionStorage(pool, writer, lease, nextId);
        for (const [seq, writes] of [...snapshot.batches].sort(([a], [b]) => a - b)) {
            storage.prepareCommit(writes, seq as Seq).apply();
        }
        return storage;
    }

    private static async readSnapshot(db: SessionQueries, last: number) {
        const batches = new Map<number, StorageWrite[]>();
        const drafts = new Map<string, DraftStart>();
        const add = (seq: number, write: StorageWrite) => {
            let batch = batches.get(seq);
            if (!batch) batches.set(seq, batch = []);
            batch.push(write);
        };
        if (!last) return { batches, drafts, add };
        for (const [table, type] of [["conversations","conversation"],["tasks","task"],["submissions","submission"]] as const) {
            for (const row of await db.all<{ record: string }>(`SELECT record FROM pi_durable.${table} WHERE session_id=$1`)) {
                add(last, { type, value: JSON.parse(row.record) });
            }
        }
        for (const row of await db.all<{ record: string; commit_seq: string }>(
            "SELECT record,commit_seq FROM pi_durable.entries WHERE session_id=$1",
        )) {
            add(Number(row.commit_seq), { type: "entry", value: JSON.parse(row.record) });
        }
        const revisions = new Map<string, Revision[]>();
        for (const row of await db.all<Revision>(
            "SELECT document_id AS id,seq,kind,version,content FROM pi_durable.document_revisions WHERE session_id=$1 ORDER BY document_id,seq",
        )) {
            let history = revisions.get(row.id);
            if (!history) revisions.set(row.id, history = []);
            history.push(row);
        }
        for (const row of await db.all<{ record: string; kafka_draft_start: DraftStart | null }>(
            "SELECT record,kafka_draft_start FROM pi_durable.documents WHERE session_id=$1",
        )) {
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
        return { batches, drafts, add };
    }

    override mintId<I extends Id<string>>(): Promise<I> {
        if (this.closing || this.failed) return Promise.reject(new Error("Session Kafka writer is closed"));
        if (!Number.isSafeInteger(this.nextObjectId)) return Promise.reject(new Error("ID space is exhausted"));
        return Promise.resolve(this.nextObjectId++ as I);
    }

    override commit(writes: readonly StorageWrite[], _context: Context): Promise<Seq> {
        if (this.closing) return Promise.reject(new Error("Session Kafka writer is closed"));
        const detached = structuredClone(writes);
        const write = this.pending.then(async () => {
            if (this.failed) throw this.failed;
            const prepared = this.prepareCommit(detached);
            try {
                this.nextObjectId = nativeNextId(prepared.writes, this.nextObjectId);
                this.lastPosition = await this.writer.publish({
                    kind: "commit", sessionId: this.lease.sessionId, epoch: this.lease.epoch,
                    seq: prepared.seq, writes: prepared.writes, nextId: this.nextObjectId,
                });
                return prepared.apply();
            } catch (error) {
                this.failed = error;
                throw error;
            }
        });
        this.pending = write.catch(() => {});
        return write;
    }

    async waitUntilProjected(signal: AbortSignal): Promise<void> {
        signal.throwIfAborted();
        if (this.lastPosition) await waitForProjection(this.pool, this.writer.topic, this.lastPosition, signal);
    }

    override close(context: Context): Promise<void> {
        return this.closing ??= this.pending.then(async () => {
            await super.close(context);
            if (this.failed) throw this.failed;
        });
    }
}
