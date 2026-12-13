import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { Pool } from "pg";
import { ToolExecutor } from "../../src/tool-executor.ts";

export function milliseconds() {
    return Number(process.hrtime.bigint()) / 1e6;
}

export async function serve(pool: Pool) {
    const server = createServer(async (req, res) => {
        const start = milliseconds();
        try {
            let body = "";
            for await (const data of req) body += data;
            let admitted: number | undefined;
            const executor = new ToolExecutor(pool, async () => {
                admitted = milliseconds();
            });
            const decision = await executor.submit(JSON.parse(body));
            res.end(JSON.stringify({ decision, start, admitted }));
        } catch (e) {
            console.error(e);
            res.writeHead(500).end();
        }
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const socket = server.address();
    assert(socket && typeof socket === "object");
    return { endpoint: "http://127.0.0.1:" + socket.port, close: () => server.close() };
}

if (process.send && process.argv[2] === "receiver") {
    const pool = new Pool({ connectionString: process.env.PMA_TEST_DATABASE_URL, max: 16 });
    pool.on("error", (error) => {
        if (!process.env.PMA_TEST_RESTART_POSTGRES) console.error(error.message);
    });
    const server = await serve(pool);
    process.once("disconnect", async () => {
        server.close();
        await pool.end();
    });
    process.send(server.endpoint);
}
