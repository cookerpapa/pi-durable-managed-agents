import { setTimeout as delay } from "node:timers/promises";
import type { Pool } from "pg";
import client, { type Message, type WatermarkOffsets } from "@confluentinc/kafka-javascript";
import { decodeSessionRecord, encodeSessionRecord, maxSessionRecordBytes, type LogPosition, type PublishSessionRecord } from "./session-log.ts";
import { projectionOffset } from "./postgres-projector.ts";

export async function connectKafkaWriter(brokers: string, topic: string, onFailure?: (error: Error) => void) {
    const kafka = new client.KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",").map((broker) => broker.trim()) } });
    const producer = kafka.producer({
        kafkaJS: { acks: -1, idempotent: true, allowAutoTopicCreation: false },
        "message.max.bytes": maxSessionRecordBytes,
        "linger.ms": 0,
        partitioner: "murmur2",
    });
    await producer.connect();
    let failed: Error | undefined;
    const publish: PublishSessionRecord = async (record) => {
        if (failed) throw failed;
        try {
            const value = encodeSessionRecord(record);
            const [delivery] = await producer.send({ topic, messages: [{ key: record.sessionId, value }] });
            if (delivery?.baseOffset == null || BigInt(delivery.baseOffset) < 0n) throw new Error("Kafka did not confirm a Session offset");
            return { partition: delivery.partition, offset: BigInt(delivery.baseOffset), bytes: value.byteLength };
        } catch (cause) {
            if (!failed) {
                failed = new Error("Worker Kafka publication outcome is uncertain", { cause });
                onFailure?.(failed);
            }
            throw failed;
        }
    };
    return {
        topic, publish, disconnect: () => producer.disconnect(),
        readSession: (sessionId: string, from: bigint, before: LogPosition, signal: AbortSignal) =>
            readSessionLog(brokers, topic, sessionId, from, before, signal),
    };
}

export type KafkaWriter = Awaited<ReturnType<typeof connectKafkaWriter>>;

async function* readSessionLog(
    brokers: string, topic: string, sessionId: string, from: bigint, before: LogPosition, signal: AbortSignal,
) {
    signal.throwIfAborted();
    const consumer = new client.KafkaConsumer({
        "metadata.broker.list": brokers,
        "group.id": "pma-draft-recovery-" + topic,
        "enable.auto.commit": false,
        "enable.auto.offset.store": false,
        "enable.partition.eof": true,
        "queued.max.messages.kbytes": 32768,
        "fetch.max.bytes": 16 * 1024 * 1024,
        "auto.offset.reset": "error",
        "isolation.level": "read_committed",
    });
    const { partition } = before;
    let eof = 0;
    consumer.on("partition.eof", ({ offset }) => { eof = offset; });
    consumer.setDefaultConsumeTimeout(100);
    try {
        await new Promise<void>((resolve, reject) => {
            consumer.connect(undefined, (error) => error ? reject(error) : resolve());
        });
        const bounds = await new Promise<WatermarkOffsets>((resolve, reject) => {
            consumer.queryWatermarkOffsets(topic, partition, 3000, (error, offsets) => error ? reject(error) : resolve(offsets));
        });
        if (from < BigInt(bounds.lowOffset) || from >= before.offset || before.offset > BigInt(bounds.highOffset)
            || before.offset > BigInt(Number.MAX_SAFE_INTEGER)) {
            throw new Error("Kafka draft recovery range is unavailable");
        }
        consumer.assign([{ topic, partition, offset: Number(from) }]);
        for (;;) {
            signal.throwIfAborted();
            const messages = await new Promise<Message[]>((resolve, reject) => {
                consumer.consume(256, (error, batch) => error ? reject(error) : resolve(batch));
            });
            for (const message of messages) {
                const offset = BigInt(message.offset);
                if (offset >= before.offset) return;
                if (message.key?.toString() === sessionId) yield { offset, record: decodeSessionRecord(message.key, message.value) };
            }
            if (eof >= Number(before.offset)) return;
        }
    } finally {
        if (consumer.isConnected()) {
            await new Promise<void>((resolve, reject) => consumer.disconnect((error) => error ? reject(error) : resolve()));
        }
    }
}

export async function waitForProjection(
    pool: Pool, topic: string, position: LogPosition, signal: AbortSignal,
    pause: (ms: number) => Promise<void> = ms => delay(ms, undefined, { signal }),
): Promise<void> {
    let interval = 100;
    for (;;) {
        signal.throwIfAborted();
        if (await projectionOffset(pool, topic, position.partition) > position.offset) return;
        await pause(interval);
        interval = Math.min(interval * 2, 2000);
    }
}
