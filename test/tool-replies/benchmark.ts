import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import type { Notification, Pool } from "pg";
import { trial } from "./database.ts";

const size = 4096;
const writers = 16;
const sessions = Array.from({ length: size }, () => randomUUID());
const operations = sessions.map(() => randomUUID());
const bodies = sessions.map((_, i) => randomBytes(i % 4 === 3 ? 12288 : 192).toString("base64"));

function percentiles(samples: number[]) {
    samples.sort((a, b) => a - b);
    return [0.50, 0.95, 0.99].map(p => +samples[Math.floor(samples.length * p)].toFixed(3));
}

async function measure(pool: Pool, mode: "inline" | "batch25" | "batch5" | "none", count: number) {
    const clients = await Promise.all(Array.from({ length: writers }, () => pool.connect()));
    const listener = await pool.connect();
    const publisher = await pool.connect();
    const requests = new Map<string, number>();
    const received: number[] = [], committed: number[] = [];
    const group = new Set<string>();
    let notices = 0;
    function receive({ payload }: Notification) {
        const now = performance.now();
        notices++;
        for (const id of mode === "inline" ? [payload!] : JSON.parse(payload!)) {
            received.push(now - requests.get(id)!);
            requests.delete(id);
        }
    }
    let publishing = Promise.resolve();
    function flush() {
        if (!group.size) return;
        const ids = [...group];
        group.clear();
        publishing = publishing.then(async () => {
            for (let i = 0; i < ids.length; i += 96) {
                await publisher.query("SELECT pg_notify('result_trial',$1)", [JSON.stringify(ids.slice(i, i + 96))]);
            }
        });
    }
    listener.on("notification", receive);
    const timer = setInterval(flush, mode === "batch5" ? 5 : 25);
    try {
        await listener.query("LISTEN result_trial");
        const start = performance.now();
        await Promise.all(clients.map(async (client, lane) => {
            for (let i = lane; i < count; i += writers) {
                const before = performance.now();
                requests.set(sessions[i], before);
                const { rows } = await client.query(
                    "SELECT result_trial.accept($1,12,$2,1,statement_timestamp()+interval '60s',$3,$4) AS status",
                    [sessions[i], operations[i], bodies[i], mode === "inline"],
                );
                committed.push(performance.now() - before);
                assert.equal(rows[0].status, "saved");
                if (mode.startsWith("batch")) group.add(sessions[i]);
            }
        }));
        const elapsed = performance.now() - start;
        // Allow the last group to use the same timer as all earlier groups.
        if (mode !== "none") {
            const signal = AbortSignal.timeout(5000);
            while (requests.size) await delay(1, undefined, { signal });
            assert.equal(received.length, count);
        }
        if (count === size) console.log(JSON.stringify({
            mode, rate: Math.round(count * 1000 / elapsed), commitMs: percentiles(committed),
            notifyMs: received.length ? percentiles(received) : null, notices,
        }));
    } finally {
        clearInterval(timer);
        await publishing;
        listener.off("notification", receive);
        await listener.query("UNLISTEN result_trial");
        for (const client of [...clients, listener, publisher]) client.release();
    }
    assert.equal((await pool.query("DELETE FROM result_trial.pending")).rowCount, count);
}

await trial(async pool => {
    console.log((await pool.query("SELECT version(),current_setting('fsync') AS fsync,current_setting('synchronous_commit') AS sync")).rows);
    await pool.query("INSERT INTO pma_platform.session_fencing(session_id) SELECT unnest($1::uuid[])", [sessions]);
    await pool.query(`
        INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
        SELECT s,12,1,'"pi.tool"','sleeping',false,false,
          json_build_object('id',12,'memos',json_build_object('operation',op),'pad',repeat('z',500))::text
        FROM unnest($1::uuid[],$2::uuid[]) x(s,op)
    `, [sessions, operations]);
    const modes = ["inline", "batch25", "none", "batch5"] as const;
    for (const mode of modes) await measure(pool, mode, 256);
    for (let i = 0; i < modes.length; i++) {
        for (let j = 0; j < modes.length; j++) await measure(pool, modes[(i + j) % modes.length], size);
    }
});
