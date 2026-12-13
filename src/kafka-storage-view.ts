import { agentMetadata, initialAgent, type AgentMetadata, branchSegments, type Segment } from "./branch-history.ts";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { MemoryStorage, type DocumentContent, type DocumentRecord, type Seq, type StorageWrite } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { restoreDrafts, type DraftStart } from "./kafka-drafts.ts";
import { inTransaction, SessionQueries } from "./postgres.ts";
import type { KafkaWriter } from "./kafka-writer.ts";
import type { SessionLease } from "./session-leases.ts";
import { PostgresEntries, PostgresWork } from "./storage.ts";

type Revision = { id: string; seq: string; kind: DocumentContent["kind"]; version: number; content: string };

function contentOf(revision: Revision): DocumentContent {
    return revision.kind === "base"
        ? { kind: "base", version: revision.version, value: JSON.parse(revision.content) }
        : { kind: "delta", version: revision.version, ops: JSON.parse(revision.content) };
}

export class KafkaStorageView {
    readonly memory = new MemoryStorage();
    readonly firstLocalId: number;
    readonly history?: PostgresEntries;
    readonly work?: PostgresWork;
    storedBytes: number;
    appendedBytes = 0;

    readonly initialAgent?: NonNullable<AgentMetadata["seed"]>;

    private constructor(pool: Pool, sessionId: string, nextId: number, nextSeq: number, bytes: number, restored: number[], seed: AgentMetadata["seed"], branch?: Segment[]) {
        this.storedBytes = bytes;
        this.firstLocalId = nextId;
        this.initialAgent = seed ?? undefined;
        if (nextSeq > 1 || branch?.length) {
            const db = new SessionQueries(pool, sessionId);
            const counted = new Set<number>();
            const onRead = (id: number, bytes: number) => {
                if (counted.has(id)) return;
                counted.add(id);
                this.storedBytes += bytes;
            };
            this.work = new PostgresWork(db, { firstLocalId: nextId, restored, onRead });
            this.history = new PostgresEntries(db, sessionId, {
                firstLocalId: nextId, branch,
                conversation: (id) => this.memory.conversation(id, BACKGROUND_CONTEXT),
                onRead,
            });
        }
    }

    static async load(
        pool: Pool, writer: Pick<KafkaWriter, "topic" | "readSession">, lease: SessionLease, signal: AbortSignal,
        expected?: { nextId: number; nextSeq: number },
    ) {
        signal.throwIfAborted();
        const loaded = await inTransaction(pool, "snapshot", async (client) => {
            if (expected) await client.query("SET LOCAL statement_timeout = '3s'");
            const db = new SessionQueries(client, lease.sessionId);
            const state = await db.get<AgentMetadata>(agentMetadata);
            const grant = await db.get<{
                epoch: string; lease_id: string; kafka_partition: number | null; next_offset: string | null;
            }>(
                `SELECT f.epoch,t.lease_id,f.kafka_partition,p.next_offset
                 FROM pma_platform.session_fencing f JOIN pma_platform.turns t USING (session_id)
                 LEFT JOIN pi_durable.projection_offsets p ON p.topic=$2 AND p.partition=f.kafka_partition
                 WHERE f.session_id=$1 AND f.storage_binding='kafka:'||$2 AND NOT f.epoch_reserved AND t.lease_until>clock_timestamp() AND t.lease_id IS NOT NULL`,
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
            signal.throwIfAborted();
            if (expected && (expected.nextId !== nextId || expected.nextSeq !== nextSeq)) return;
            const before = grant.kafka_partition === null || grant.next_offset === null
                ? undefined : { partition: grant.kafka_partition, offset: BigInt(grant.next_offset) };
            return { nextId, nextSeq, seed: initialAgent(state), branch: state.fork_entry_id ? await branchSegments(db) : undefined, snapshot: await KafkaStorageView.readSnapshot(db, nextSeq - 1, signal), before };
        });
        if (!loaded) return;
        const { nextId, nextSeq, snapshot, before } = loaded;
        signal.throwIfAborted();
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
        const view = new KafkaStorageView(pool, lease.sessionId, nextId, nextSeq, snapshot.bytes + recoveredBytes, snapshot.restored, loaded.seed, loaded.branch);
        for (const [seq, writes] of [...snapshot.batches].sort(([a], [b]) => a - b)) {
            view.memory.prepareCommit(writes, seq as Seq).apply();
        }
        return { view, nextId, nextSeq };
    }

    private static async readSnapshot(db: SessionQueries, last: number, signal: AbortSignal) {
        const batches = new Map<number, StorageWrite[]>();
        const drafts = new Map<string, DraftStart>();
        const restored: number[] = [];
        let bytes = 0;
        const count = (encoded: string) => { bytes += Buffer.byteLength(encoded); };
        const add = (seq: number, write: StorageWrite) => {
            let batch = batches.get(seq);
            if (!batch) batches.set(seq, batch = []);
            batch.push(write);
        };
        if (!last) return { batches, drafts, add, bytes, restored };
        for (const row of await db.all<{ record: string }>(
            "SELECT record FROM pi_durable.conversations WHERE session_id=$1",
        )) {
            count(row.record);
            add(last, { type: "conversation", value: JSON.parse(row.record) });
        }
        signal.throwIfAborted();
        const dependencies = new Set<number>();
        const restoreTask = (record: string) => {
            count(record);
            const value = JSON.parse(record) as Extract<StorageWrite, { type: "task" }>["value"];
            restored.push(value.id);
            add(last, { type: "task", value });
            const { state } = value;
            if (state.status === "waiting") {
                for (const id of state.on) dependencies.add(id);
            } else if ((state.status === "pending" || state.status === "running") && state.wake?.reason === "tasks") {
                for (const id of state.wake.ended) dependencies.add(id);
            }
        };
        for (const row of await db.all<{ record: string }>(
            `SELECT record FROM pi_durable.tasks WHERE session_id=$1
             AND status IN ('pending','running','waiting','sleeping','completing')`,
        )) restoreTask(row.record);
        if (dependencies.size) {
            for (const row of await db.all<{ record: string }>(
                "SELECT record FROM pi_durable.tasks WHERE session_id=$1 AND id=ANY($2::bigint[]) AND status='terminal'",
                [...dependencies],
            )) restoreTask(row.record);
        }
        for (const row of await db.all<{ record: string }>(
            "SELECT record FROM pi_durable.submissions WHERE session_id=$1 AND status IN ('queued','placed')",
        )) {
            count(row.record);
            const value = JSON.parse(row.record) as Extract<StorageWrite, { type: "submission" }>["value"];
            restored.push(value.id);
            add(last, { type: "submission", value });
        }
        signal.throwIfAborted();
        const revisions = new Map<string, Revision[]>();
        for (const row of await db.all<Revision>(
            "SELECT document_id AS id,seq,kind,version,content FROM pi_durable.document_revisions WHERE session_id=$1 ORDER BY document_id,seq",
        )) {
            count(row.content);
            let history = revisions.get(row.id);
            if (!history) revisions.set(row.id, history = []);
            history.push(row);
        }
        signal.throwIfAborted();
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
        return { batches, drafts, add, bytes, restored };
    }
}
