import type { Pool } from "pg";
import { inTransaction } from "./postgres.ts";
import { schedules } from "./schedules.ts";
import type { SessionLease } from "./session-leases.ts";

export async function readPlans(pool: Pool, lease: SessionLease) {
    return inTransaction(pool, "snapshot", async (db) => {
        const access = await db.query(
            `
            SELECT FROM pma_platform.sessions s JOIN pma_platform.turns t USING(session_id)
            JOIN pma_platform.session_fencing f USING(session_id)
            WHERE s.session_id=$1 AND t.lease_id=$2 AND t.state='running' AND t.lease_until>clock_timestamp()
              AND NOT t.stop_requested AND f.epoch=$3 AND NOT f.epoch_reserved AND pma_platform.available(s)
        `,
            [lease.sessionId, lease.leaseId, lease.epoch],
        );
        if (!access.rowCount) throw Error("Schedules unavailable");
        return schedules(db, lease.sessionId);
    });
}
