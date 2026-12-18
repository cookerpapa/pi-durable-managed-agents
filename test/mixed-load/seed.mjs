import { randomUUID } from "node:crypto";
import { fauxAssistantMessage as msg, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { openHarness, context } from "../fixtures/harness.ts";
import { PostgresStorage } from "../../src/storage.ts";

// Clone only native records in the disposable database, before platform admission.
export async function seedHistory(pool, roots) {
    const shapes = (
        await pool.query(`SELECT table_name, string_agg(quote_ident(column_name),',' ORDER BY ordinal_position) cols
        FROM information_schema.columns WHERE table_schema='pi_durable' AND table_name<>'projection_offsets'
        AND column_name<>'session_id' GROUP BY table_name`)
    ).rows;
    for (const turns of new Set(roots.map((r) => r.history).filter(Boolean))) {
        const source = randomUUID();
        const storage = await PostgresStorage.open(pool, source);
        const h = await openHarness(storage, {
            execute: async (_, label) =>
                Array.from(
                    { length: 75 },
                    (_, i) =>
                        "src/handlers/" +
                        label +
                        "/module-" +
                        i +
                        ".ts    const checksum = " +
                        randomUUID() +
                        "    test ok\n",
                ).join(""),
        });
        try {
            h.faux.setResponses([
                ...Array.from({ length: turns }, (_, i) =>
                    msg(fauxToolCall("echo", { text: "module-" + i }), { stopReason: "toolUse" }),
                ),
                msg("Ready."),
            ]);
            const submission = await h.root.submit(
                { type: "input", content: "Review the workspace and check its tests." },
                context,
            );
            if ((await submission.wait(context)).status !== "done") throw Error("History generation failed");
            await h.harness.waitForIdle(context);
        } finally {
            await h.harness.close(context);
        }
        const ids = roots.filter((r) => r.history === turns).map((r) => r.id);
        for (const { table_name, cols } of shapes) {
            await pool.query(
                `INSERT INTO pi_durable.${table_name}(session_id,${cols})
                SELECT ident,${cols} FROM pi_durable.${table_name},unnest($2::uuid[]) ident WHERE session_id=$1`,
                [source, ids],
            );
        }
        await pool.query(
            `UPDATE pi_durable.document_revisions r SET content=json_build_object('sessionId',r.session_id)::text
            FROM pi_durable.documents d WHERE r.session_id=ANY($1) AND (d.session_id,d.id)=(r.session_id,r.document_id)
            AND d.kind='"pi.provider"' AND r.kind='base'`,
            [ids],
        );
    }
}
