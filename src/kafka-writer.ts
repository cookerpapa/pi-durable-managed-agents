import { setTimeout as delay } from "node:timers/promises";
import type { Pool } from "pg";
import client from "@confluentinc/kafka-javascript";
import { encodeSessionRecord, maxSessionRecordBytes, type LogPosition, type PublishSessionRecord } from "./session-log.ts";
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
    return { topic, publish, disconnect: () => producer.disconnect() };
}

export type KafkaWriter = Awaited<ReturnType<typeof connectKafkaWriter>>;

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
