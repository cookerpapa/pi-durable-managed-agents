import type { Seq, StorageWrite } from "@earendil-works/pi-durable";

export const maxSessionRecordBytes = 6 * 1024 * 1024;

type Writer = Readonly<{ sessionId: string; epoch: string }>;
export type SessionRecord = Writer & (
    | { readonly kind: "fence" }
    | { readonly kind: "work_parked"; readonly leaseId: string; readonly wakeAt?: number }
    | { readonly kind: "commit"; readonly seq: Seq; readonly nextId: number; readonly writes: readonly StorageWrite[] }
);

export type LogPosition = Readonly<{ partition: number; offset: bigint }>;
export type PublishSessionRecord = (record: SessionRecord) => Promise<LogPosition & { readonly bytes?: number }>;

const sessionIdFormat = /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/;
const writeKinds = new Set(["conversation", "entry", "task", "submission",
    "document.create", "document.copy", "document.change", "document.retire"]);

export function encodeSessionRecord(record: SessionRecord): Buffer {
    return Buffer.from(JSON.stringify({ version: 1, ...record }));
}

export function decodeSessionRecord(key: Buffer | string | null | undefined, content: Buffer | null): SessionRecord {
    const record = content && JSON.parse(content.toString()) as SessionRecord & { version: number };
    if (!record || record.version !== 1 || key?.toString() !== record.sessionId
        || !sessionIdFormat.test(record.sessionId) || typeof record.epoch !== "string"
        || !/^[1-9]\d{0,18}$/.test(record.epoch) || BigInt(record.epoch) > 9223372036854775807n) {
        throw new Error("Invalid Kafka Session record identity");
    }
    if (record.kind === "fence") return record;
    if (record.kind === "work_parked") {
        if (!sessionIdFormat.test(record.leaseId) || (record.wakeAt !== undefined &&
            (!Number.isSafeInteger(record.wakeAt) || record.wakeAt < 0 || record.wakeAt > 8.64e15))) {
            throw new Error("Invalid Session handoff");
        }
        return record;
    }
    if (record.kind !== "commit" || !Number.isSafeInteger(record.seq) || record.seq < 1
        || !Number.isSafeInteger(record.nextId) || record.nextId < 2
        || !Array.isArray(record.writes) || record.writes.some((write) => !write || !writeKinds.has(write.type))) {
        throw new Error("Invalid Kafka native commit");
    }
    return record;
}
