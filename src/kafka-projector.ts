import { setTimeout as delay } from "node:timers/promises";
import kafka, { type Assignment, type Message, type WatermarkOffsets } from "@confluentinc/kafka-javascript";
import type { Pool } from "pg";
import { PartitionProjection, projectionOffset } from "./postgres-projector.ts";
import { ProjectionLockTimeout } from "./postgres.ts";
import { decodeSessionRecord } from "./session-log.ts";

const { CODES, KafkaConsumer } = kafka;
const batchSize = 128;
const readSize = 256;
const maxBatchWaitMs = 50;
const idleReadMs = 100;
const drainIntervalMs = 10;
const maxQueued = 4096;
const batchBytes = 8 * 1024 * 1024;
const queueBytes = 64 * 1024 * 1024;

export function takeProjectionBatch(queue: Message[]) {
    let bytes = 0;
    let count = 0;
    while (count < queue.length && count < batchSize) {
        const size = queue[count].value?.length ?? 0;
        if (count && bytes + size > batchBytes) break;
        bytes += size;
        count++;
    }
    const batch = queue.splice(0, count).map(message => ({
        offset: BigInt(message.offset),
        record: decodeSessionRecord(message.key, message.value),
    }));
    return { batch, bytes };
}

export type ProjectorOptions = Readonly<{
    pool: Pool;
    brokers: string;
    topic: string;
    signal: AbortSignal;
    onLockRetry?: (partition: number, attempt: number) => void;
    onError?: (error: unknown) => void;
}>;

type Partition = {
    id: number;
    projection: PartitionProjection;
    queue: Message[];
    bytes: number;
    inFlight?: Promise<void>;
    readyAt: number;
};

export async function runKafkaProjector(options: ProjectorOptions): Promise<void> {
    while (!options.signal.aborted) {
        try {
            await consumeAssignment(options);
        } catch (error) {
            if (options.signal.aborted) return;
            options.onError?.(error);
            await delay(250, undefined, { signal: options.signal }).catch(() => {});
        }
    }
}

async function consumeAssignment(options: ProjectorOptions): Promise<void> {
    let assignment = 0;
    let pending: { current: number; offered: Assignment[] } | undefined;
    let failure: unknown;
    const tasks = new Set<Promise<void>>();
    const partitions = new Map<number, Partition>();
    const track = (task: Promise<void>) => {
        tasks.add(task);
        void task.catch((error) => { failure ??= error; }).finally(() => { tasks.delete(task); });
    };
    const consumer = new KafkaConsumer({
        "metadata.broker.list": options.brokers,
        "group.id": "pma-native-projector-" + options.topic,
        "partition.assignment.strategy": "range",
        "session.timeout.ms": 10_000,
        "heartbeat.interval.ms": 3000,
        "enable.auto.commit": false,
        "enable.auto.offset.store": false,
        "allow.auto.create.topics": false,
        "fetch.wait.max.ms": 10,
        "queued.max.messages.kbytes": 32768,
        "fetch.max.bytes": 16 * 1024 * 1024,
        "auto.offset.reset": "error",
        "isolation.level": "read_committed",
        rebalance_cb(error: { code: number }, offered: Assignment[]) {
            const current = ++assignment;
            partitions.clear();
            if (error.code === CODES.ERRORS.ERR__ASSIGN_PARTITIONS) {
                pending = { current, offered };
            } else {
                pending = undefined;
                consumer.unassign();
            }
        },
    });
    consumer.on("event.error", (error) => {
        if (error.isFatal) failure ??= error;
    });

    async function assign(offered: Assignment[], current: number): Promise<void> {
        const loaded = await Promise.all(offered.map(async ({ partition, topic }) => {
            const next = await projectionOffset(options.pool, topic, partition);
            const bounds = await new Promise<WatermarkOffsets>((resolve, reject) => {
                consumer.queryWatermarkOffsets(topic, partition, 3000, (error, result) => error ? reject(error) : resolve(result));
            });
            if (next < BigInt(bounds.lowOffset) || next > BigInt(bounds.highOffset)
                || next > BigInt(Number.MAX_SAFE_INTEGER)) {
                throw new Error("PG recovery position is outside the readable Kafka partition");
            }
            return { topic, partition, offset: Number(next), projection: new PartitionProjection(options.pool, topic, partition, next) };
        }));
        if (assignment !== current || options.signal.aborted || failure) return;
        consumer.assign(loaded.map(({ topic, partition, offset }) => ({ topic, partition, offset })));
        for (const { partition, projection } of loaded) {
            partitions.set(partition, { id: partition, projection, queue: [], bytes: 0, readyAt: 0 });
        }
    }
    function ready(partition: Partition, now: number) {
        return partition.queue.length > 0
            && (partition.queue.length >= batchSize || partition.bytes >= batchBytes || now >= partition.readyAt);
    }

    async function drain(partition: Partition, generation: number) {
        const current = () => generation === assignment && !failure && !options.signal.aborted;
        do {
            const { batch, bytes } = takeProjectionBatch(partition.queue);
            let attempt = 0;
            for (;;) {
                try {
                    await partition.projection.apply(batch);
                    break;
                } catch (error) {
                    if (!(error instanceof ProjectionLockTimeout)) throw error;
                    if (!current()) return;
                    attempt++;
                    options.onLockRetry?.(partition.id, attempt);
                    await delay(Math.min(1000, 100 * 2 ** (attempt - 1)), undefined,
                        { signal: options.signal }).catch(() => {});
                    if (!current()) return;
                    const next = await projectionOffset(options.pool, options.topic, partition.id);
                    if (!current()) return;
                    if (next !== partition.projection.nextOffset) throw new Error("Kafka projection position changed after rollback");
                    partition.projection = new PartitionProjection(options.pool, options.topic, partition.id, next);
                }
            }
            partition.bytes -= bytes;
        } while (current() && ready(partition, performance.now()));
    }

    function schedule(partition: Partition, now: number): void {
        if (partition.inFlight || !ready(partition, now)) return;
        partition.inFlight = drain(partition, assignment).finally(() => {
            partition.inFlight = undefined;
        });
        track(partition.inFlight);
    }

    const lostConnection = (error: Error) => { failure ??= error; };
    options.pool.on("error", lostConnection);
    try {
        await new Promise<void>((resolve, reject) => {
            consumer.connect(undefined, (error) => error ? reject(error) : resolve());
        });
        consumer.subscribe([options.topic]);
        let readWasFull = false;
        while (!options.signal.aborted && !failure) {
            if (pending) {
                const { current, offered } = pending;
                pending = undefined;
                await assign(offered, current);
                readWasFull = false;
                continue;
            }
            const now = performance.now();
            let queued = 0, bytes = 0, waitMs = drainIntervalMs;
            for (const partition of partitions.values()) {
                schedule(partition, now);
                if (partition.queue.length && !partition.inFlight) {
                    waitMs = Math.min(waitMs, Math.ceil(partition.readyAt - now));
                }
                queued += partition.queue.length;
                bytes += partition.bytes;
            }
            if (queued >= maxQueued || bytes >= queueBytes) {
                await delay(5);
                continue;
            }
            // The binding applies its timeout to each record. Only block when asking for one.
            const generation = assignment;
            const count: number = readWasFull || queued > 0 ? readSize : 1;
            if (!readWasFull && queued > 0) await delay(waitMs);
            if (options.signal.aborted || failure) break;
            if (generation !== assignment) continue;
            consumer.setDefaultConsumeTimeout(count === 1 ? idleReadMs : 0);
            const messages = await new Promise<Message[]>((resolve, reject) => {
                consumer.consume(count, (error, records) => error ? reject(error) : resolve(records));
            });
            readWasFull = generation === assignment && messages.length === count;
            if (generation !== assignment) continue;
            const readyAt = performance.now() + maxBatchWaitMs;
            for (const message of messages) {
                const partition = partitions.get(message.partition);
                if (!partition) throw new Error("Kafka delivered a record outside the loaded assignment");
                if (!Number.isSafeInteger(message.offset) || message.offset < 0) throw new Error("Invalid Kafka offset");
                if (!partition.queue.length) partition.readyAt = readyAt;
                partition.queue.push(message);
                partition.bytes += message.value?.length ?? 0;
            }
        }
        if (failure) throw failure;
    } finally {
        options.pool.off("error", lostConnection);
        ++assignment;
        partitions.clear();
        await Promise.allSettled(tasks);
        if (consumer.isConnected()) await new Promise<void>((resolve, reject) => {
            consumer.disconnect((error) => error ? reject(error) : resolve());
        });
    }
}
