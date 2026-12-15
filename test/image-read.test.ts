import { randomUUID } from "node:crypto";
import type { Message } from "@confluentinc/kafka-javascript";
import { expect, it } from "vitest";
import { takeProjectionBatch } from "../src/kafka-projector.ts";
import { encodeSessionRecord } from "../src/session-log.ts";
import { readImage } from "../src/read-image.ts";

const sessionId = randomUUID();
function message(offset: number, bytes?: number): Message {
    const body = encodeSessionRecord({ kind: "fence", sessionId, epoch: "2" });
    const value = bytes ? Buffer.concat([body, Buffer.alloc(bytes - body.length, 32)]) : body;
    return { offset, key: Buffer.from(sessionId), value } as Message;
}

it("keeps small batches at 128 and splits a partition by actual bytes without skipping records", () => {
    const rows = Array.from({ length: 260 }, (_, i) => message(i));
    rows[140] = message(140, 4 * 1024 * 1024);
    rows[151] = message(151, 4 * 1024 * 1024);
    const total = rows.reduce((n, row) => n + row.value!.length, 0);
    const first = takeProjectionBatch(rows);
    const second = takeProjectionBatch(rows);
    const last = takeProjectionBatch(rows);
    expect(first.batch.length).toBe(128);
    expect(second.batch.at(-1)?.offset).toBe(150n);
    expect(last.batch[0].offset).toBe(151n);
    expect(first.bytes + second.bytes + last.bytes).toBe(total);
    expect([...first.batch, ...second.batch, ...last.batch].map((r) => r.offset)).toEqual(
        Array.from({ length: 260 }, (_, i) => BigInt(i)),
    );
    expect(rows).toHaveLength(0);
});

it("drops oversized, noncanonical and mismatched image data before a tool result can be committed", () => {
    const block = {
        type: "image",
        mimeType: "image/png",
        data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
    };
    expect(readImage({ ...block, extra: "ignored" })).toEqual(block);
    expect(readImage(block, block.data.length - 1)).toBeUndefined();
    expect(readImage({ ...block, mimeType: "image/jpeg" })).toBeUndefined();
    expect(readImage({ ...block, mimeType: "image/svg+xml" })).toBeUndefined();
    expect(readImage({ ...block, data: block.data + "!!!!" })).toBeUndefined();
});
