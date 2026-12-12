import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { Pool } from "pg";
import { migratePostgres } from "../../src/postgres.ts";

export async function trial(run: (pool: Pool) => Promise<void>) {
    const address = process.env.PMA_TEST_DATABASE_URL;
    if (!address) throw new Error("Specify a disposable PostgreSQL cluster using PMA_TEST_DATABASE_URL");
    const admin = new Pool({ connectionString: address, max: 1 });
    const name = "reply_trial_" + randomUUID().replaceAll("-", "");
    const url = new URL(address);
    url.pathname = "/" + name;
    url.searchParams.delete("database");
    const pool = new Pool({ connectionString: url.href, max: 40 });
    pool.on("error", error => {
        if (!process.env.PMA_TEST_RESTART_POSTGRES) console.error(error.message);
    });
    admin.on("error", () => {});
    try {
        await admin.query("CREATE DATABASE " + name);
        try {
            const db = await pool.query("SELECT current_database() AS name");
            if (db.rows[0].name !== name) throw new Error("Not connected to the trial database");
            await migratePostgres(pool);
            await pool.query(await readFile(new URL("./trial.sql", import.meta.url), "utf8"));
            await run(pool);
        } finally {
            await pool.end();
            await admin.query("DROP DATABASE " + name);
        }
    } finally {
        await admin.end();
    }
}
