import { setTimeout as delay } from "node:timers/promises";
import kafka, { type Assignment, type Message, type WatermarkOffsets } from "@confluentinc/kafka-javascript";
import type { Pool } from "pg";
import { PartitionProjection, projectionOffset, type ProjectionRecord } from "./postgres-projector.ts";
import { decodeSessionRecord } from "./session-log.ts";

const { CODES, KafkaConsumer } = kafka;
const batchSize = 128;
const maxQueued = 4096;

export type ProjectorOptions = Readonly<{
    pool: Pool;
    brokers: string;
    topic: string;
    signal: AbortSignal;
    onError?: (error: unknown) => void;
}>;

type Partition = {
    projection: PartitionProjection;
    queue: ProjectionRecord[];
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
    consumer.setDefaultConsumeTimeout(25);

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
            partitions.set(partition, { projection, queue: [], readyAt: 0 });
        }
    }
    function schedule(partition: Partition): void {
        if (partition.inFlight || !partition.queue.length
            || (partition.queue.length < batchSize && Date.now() < partition.readyAt)) return;
        const batch = partition.queue.splice(0, batchSize);
        partition.readyAt = Date.now() + 8;
        partition.inFlight = partition.projection.apply(batch).finally(() => { partition.inFlight = undefined; });
        track(partition.inFlight);
    }

    const lostConnection = (error: Error) => { failure ??= error; };
    options.pool.on("error", lostConnection);
    try {
        await new Promise<void>((resolve, reject) => {
            consumer.connect(undefined, (error) => error ? reject(error) : resolve());
        });
        consumer.subscribe([options.topic]);
        while (!options.signal.aborted && !failure) {
            if (pending) {
                const { current, offered } = pending;
                pending = undefined;
                await assign(offered, current);
            }
            for (const partition of partitions.values()) schedule(partition);
            if ([...partitions.values()].reduce((n, partition) => n + partition.queue.length, 0) >= maxQueued) {
                await delay(5);
                continue;
            }
            const generation = assignment;
            const messages = await new Promise<Message[]>((resolve, reject) => {
                consumer.consume(256, (error, records) => error ? reject(error) : resolve(records));
            });
            if (generation !== assignment) continue;
            for (const message of messages) {
                const partition = partitions.get(message.partition);
                if (!partition) throw new Error("Kafka delivered a record outside the loaded assignment");
                if (!Number.isSafeInteger(message.offset) || message.offset < 0) throw new Error("Invalid Kafka offset");
                if (!partition.queue.length) partition.readyAt = Date.now() + 8;
                partition.queue.push({
                    offset: BigInt(message.offset),
                    record: decodeSessionRecord(message.key, message.value),
                });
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
