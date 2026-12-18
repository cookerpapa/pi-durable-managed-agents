import { readFile } from "node:fs/promises";
import { DatabaseError, type Pool, type PoolClient } from "pg";

export type SqlValue = string | number | boolean | null | readonly number[];

/** All storage queries bind the physical Pi Session as their first parameter. */
export class SessionQueries {
    private readonly connection: Pool | PoolClient;
    private readonly sessionId: string;

    constructor(connection: Pool | PoolClient, sessionId: string) {
        this.connection = connection;
        this.sessionId = sessionId;
    }

    async all<T extends object>(sql: string, ...values: SqlValue[]): Promise<T[]> {
        return (await this.connection.query<T>(sql, [this.sessionId, ...values])).rows;
    }

    async get<T extends object>(sql: string, ...values: SqlValue[]): Promise<T | undefined> {
        return (await this.all<T>(sql, ...values))[0];
    }

    async run(sql: string, ...values: SqlValue[]): Promise<void> {
        await this.all(sql, ...values);
    }
}

export class ProjectionLockTimeout extends Error {}

function projectionTimeout(error: unknown): boolean {
    return error instanceof DatabaseError && error.severity === "ERROR" && error.code === "55P03";
}

export async function inTransaction<T>(
    pool: Pool,
    mode: "write" | "snapshot" | "projection",
    work: (client: PoolClient) => Promise<T>,
): Promise<T> {
    const client = await pool.connect();
    let discard = false;
    // PG can terminate an idle transaction between two queries on a checked-out client.
    let disconnected: Error | undefined;
    const lost = (error: Error) => { disconnected ??= error; };
    client.on("error", lost);
    try {
        try {
            await client.query(mode === "snapshot" ? "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY" : "BEGIN");
        } catch (error) {
            discard = true;
            throw error;
        }
        let result: T;
        try {
            if (mode === "write") await client.query("SET LOCAL synchronous_commit = on");
            if (mode === "projection") await client.query(
                "SET LOCAL synchronous_commit = off; SET LOCAL pma.projecting = 'on'; SET LOCAL lock_timeout = '2s'; SET LOCAL statement_timeout = '10s'",
            );
            result = await work(client);
        } catch (error) {
            if (disconnected) throw disconnected;
            try {
                await client.query("ROLLBACK");
            } catch (rollbackError) {
                discard = true;
                throw new AggregateError([error, rollbackError], "PostgreSQL rollback failed");
            }
            if (mode === "projection" && !disconnected && projectionTimeout(error)) {
                throw new ProjectionLockTimeout("Projection rolled back on lock timeout", { cause: error });
            }
            throw error;
        }
        if (disconnected) throw disconnected;
        try {
            await client.query("COMMIT");
        } catch (error) {
            discard = true;
            // Deferred triggers and NOTIFY acquire locks during COMMIT. A server ERROR
            // here aborts the transaction. A missing reply gives no such guarantee.
            if (mode === "projection" && !disconnected && projectionTimeout(error)) {
                throw new ProjectionLockTimeout("Projection commit rejected on lock timeout", { cause: error });
            }
            throw new Error("PostgreSQL commit outcome is uncertain", { cause: error });
        }
        return result;
    } finally {
        client.off("error", lost);
        client.release(discard || !!disconnected);
    }
}

export async function migratePostgres(pool: Pool): Promise<void> {
    await inTransaction(pool, "write", async (client) => {
        await client.query("SELECT pg_advisory_xact_lock(795281, 1)");
        const { rows: [schema] } = await client.query<{
            mcp: boolean; schedules: boolean; tree: boolean; agentCommands: boolean; claim_turns: boolean; dispatch: boolean; legacy_dispatch: boolean; sandboxes: boolean; base: boolean; history: boolean; tenants: boolean; legacy_sandbox_type: boolean; session_settings: boolean; parking: boolean; continuation: boolean; operations: boolean; commandState: boolean; routes: boolean; turn_model: boolean; queue_index: boolean; projection: boolean; initial_epoch: boolean; turn_recovery: boolean; session_turns: boolean; turn_leases: boolean;
            history_indexes: boolean; task_index: boolean; session_events: boolean; sleeping: boolean; turn_task_settlement: boolean; single_reservation: boolean; legacy_projection_state: boolean; legacy_handoff_offset: boolean; legacy_input: boolean; legacy_fence_position: boolean; document_delta: boolean; native_projection: boolean; legacy_draft_start: boolean;
        }>(`
            SELECT to_regclass('pma_platform.schedules') IS NOT NULL AS schedules,
                to_regprocedure('pma_platform.agent_path(uuid)') IS NOT NULL AS tree,
                to_regprocedure('pma_platform.apply_agent_command(uuid,bigint,uuid)') IS NOT NULL AS "agentCommands",
                to_regclass('pma_platform.mcp_grants') IS NOT NULL AS mcp,
                to_regprocedure('pma_platform.claim_turns(integer,uuid[],uuid,text,bigint)') IS NOT NULL AS claim_turns,
                to_regprocedure('pma_platform.prepare_sandbox(uuid,bigint,uuid,text,uuid)') IS NOT NULL AS dispatch,
                to_regprocedure('pma_platform.check_sandbox_dispatch(uuid,bigint,uuid,bigint,uuid,timestamptz,bytea,text,uuid,uuid)')
                    IS NOT NULL AS legacy_dispatch,
                to_regclass('pma_platform.workspace_allocations') IS NOT NULL AS sandboxes,
                to_regclass('pma_platform.turns') IS NOT NULL AS base,
                to_regclass('pma_platform.history_edits') IS NOT NULL AS history,
                to_regclass('pma_platform.sessions') IS NOT NULL AS tenants,
                EXISTS(SELECT FROM pg_attribute WHERE attrelid=to_regclass('pma_platform.sessions')
                    AND attname='sandbox_type' AND NOT attisdropped) AS legacy_sandbox_type,
                coalesce(to_regclass('pma_platform.sessions'),to_regclass('pma_platform.session_settings')) IS NOT NULL AS session_settings,
                to_regprocedure('pma_platform.park_turn(uuid,bigint,uuid,timestamptz)') IS NOT NULL AS parking,
                to_regclass('pma_platform.platform_turns_continuation') IS NOT NULL AS continuation,
                to_regclass('pma_platform.tool_operations') IS NOT NULL AS operations,
                EXISTS (SELECT FROM pg_attribute WHERE attrelid=to_regclass('pma_platform.tool_operations')
                    AND attname='state' AND NOT attisdropped) AS "commandState",
                to_regclass('pma_platform.agent_links') IS NOT NULL AS routes,
                EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('pma_platform.turns')
                       AND attname='model_snapshot' AND NOT attisdropped) AS turn_model,
                to_regclass('pma_platform.platform_turns_queued') IS NOT NULL
                    AND to_regclass('pma_platform.platform_turns_claimable') IS NULL AS queue_index,
                (SELECT count(*)=6 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
                 WHERE c.relnamespace=to_regnamespace('pi_durable') AND i.indisvalid AND i.indpred IS NOT NULL
                   AND c.relname IN ('conversations_by_owner_conversation','conversations_by_owner_task',
                                     'entries_by_conversation','submissions_by_conversation',
                                     'submissions_by_status','document_revisions_by_kind')) AS history_indexes,
                to_regclass('pi_durable.tasks_active') IS NOT NULL
                    AND to_regclass('pi_durable.tasks_by_status') IS NULL
                    AND to_regclass('pi_durable.tasks_by_conversation') IS NULL
                    AND to_regclass('pi_durable.tasks_by_kind') IS NULL
                    AND to_regclass('pi_durable.tasks_by_abort_requested') IS NULL
                    AND to_regclass('pi_durable.tasks_by_background') IS NULL AS task_index,
                to_regclass('pma_platform.platform_messages_one_sending') IS NOT NULL AS single_reservation,
                to_regclass('pi_durable.projection_offsets') IS NOT NULL AS projection,
                to_regprocedure('pma_platform.settle_session_turn(uuid,boolean)') IS NOT NULL AS session_turns,
                EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=to_regclass('pi_durable.tasks')
                    AND conname='tasks_status_check' AND strpos(pg_get_constraintdef(oid), '''sleeping''')>0) AS sleeping,
                to_regprocedure('pma_platform.settle_on_terminal_task()') IS NOT NULL AS turn_task_settlement,
                to_regprocedure('pma_platform.mail_entry_id(text)') IS NOT NULL AS session_events,
                to_regprocedure('pma_platform.requeue_on_projected_fence()') IS NOT NULL AS turn_recovery,
                to_regprocedure('pma_platform.turn_writer_is_live(uuid,uuid)') IS NOT NULL AS turn_leases,
                to_regprocedure('pi_durable.append_document_delta(uuid,bigint,bigint,bigint,integer,text)')
                    IS NOT NULL AS document_delta,
                to_regprocedure('pi_durable.apply_native_projection(jsonb)') IS NOT NULL AS native_projection,
                EXISTS(SELECT 1 FROM pg_attribute
                    WHERE attrelid=to_regclass('pi_durable.documents') AND attname='kafka_draft_start'
                      AND NOT attisdropped) AS legacy_draft_start,
                EXISTS(SELECT 1 FROM information_schema.columns
                    WHERE table_schema='pma_platform' AND table_name='session_fencing'
                      AND column_name='epoch' AND column_default='1') AS initial_epoch,
                EXISTS(SELECT 1 FROM pg_attribute
                    WHERE attrelid=to_regclass('pi_durable.sessions') AND attname='projected_epoch'
                      AND NOT attisdropped) AS legacy_projection_state,
                EXISTS(SELECT 1 FROM pg_attribute
                    WHERE attrelid=to_regclass('pi_durable.sessions') AND attname='fence_offset'
                      AND NOT attisdropped) AS legacy_fence_position,
                EXISTS(SELECT 1 FROM pg_attribute
                    WHERE attrelid IN (to_regclass('pma_platform.session_fencing'), to_regclass('pma_platform.session_leases'))
                      AND attname='kafka_offset' AND NOT attisdropped) AS legacy_handoff_offset,
                EXISTS(SELECT 1 FROM pg_constraint
                    WHERE conrelid=to_regclass('pma_platform.user_or_agent_messages')
                      AND conname='user_or_agent_messages_mode_check'
                      AND strpos(pg_get_constraintdef(oid), '''input''')>0) AS legacy_input
        `);
        if (!schema.base) await client.query(await readFile(new URL("./schema.sql", import.meta.url), "utf8"));
        if (schema.base && !schema.sleeping) await client.query(`
            ALTER TABLE pi_durable.tasks DROP CONSTRAINT tasks_status_check,
            ADD CONSTRAINT tasks_status_check CHECK (status IN ('pending','running','waiting','sleeping','completing','terminal'));
        `);
        if (schema.base && !schema.task_index) await client.query(`
            CREATE INDEX IF NOT EXISTS tasks_active
                ON pi_durable.tasks (session_id, status, id) WHERE status <> 'terminal';
            DROP INDEX IF EXISTS pi_durable.tasks_by_status, pi_durable.tasks_by_conversation,
                pi_durable.tasks_by_kind, pi_durable.tasks_by_abort_requested, pi_durable.tasks_by_background;
        `);
        if (schema.legacy_input) await client.query(`
            ALTER TABLE pma_platform.user_or_agent_messages DROP CONSTRAINT user_or_agent_messages_mode_check;
            UPDATE pma_platform.user_or_agent_messages SET mode='followUp' WHERE mode='input';
            ALTER TABLE pma_platform.user_or_agent_messages ADD CONSTRAINT user_or_agent_messages_mode_check
                CHECK(mode IN ('steer','followUp'));
        `);
        if (!schema.projection) await client.query(await readFile(new URL("./projection.sql", import.meta.url), "utf8"));
        if (schema.legacy_draft_start) await client.query("ALTER TABLE pi_durable.documents DROP COLUMN kafka_draft_start");
        if (!schema.sleeping || !schema.document_delta || !schema.projection || schema.legacy_projection_state) await client.query(await readFile(new URL("./document-delta.sql", import.meta.url), "utf8"));
        if (!schema.turn_recovery) await client.query(await readFile(new URL("./turn-recovery.sql", import.meta.url), "utf8"));
        if (schema.turn_model) await client.query(`
            ALTER TABLE pma_platform.${schema.tenants ? "sessions" : schema.session_settings ? "session_settings" : "conversation_settings"} RENAME COLUMN desired_model TO desired_agent;
            UPDATE pma_platform.${schema.tenants ? "sessions" : schema.session_settings ? "session_settings" : "conversation_settings"} SET desired_agent=jsonb_build_object('model',desired_agent);
            ALTER TABLE pma_platform.turns DROP COLUMN model_snapshot;
        `);
        if (!schema.session_turns) await client.query(await readFile(new URL("./session-turns.sql", import.meta.url), "utf8"));
        if (!schema.turn_leases) await client.query(await readFile(new URL("./turn-leases.sql", import.meta.url), "utf8"));
        if (!schema.parking) await client.query(await readFile(new URL("./turn-parking.sql", import.meta.url), "utf8"));
        const install = async (name: string) => client.query(await readFile(new URL("./" + name + ".sql", import.meta.url), "utf8"));
        if (!schema.history_indexes) await install("history-indexes");
        if (!schema.session_settings) {
            await install("session-identity");
        }
        if (!schema.history) await install("history-ranges");
        if (!schema.tenants) {
            await install("auth-schema");
            await install("tenants");
        }
        if (schema.tenants && schema.operations &&
            (!schema.commandState || !schema.agentCommands || !schema.tree || (schema.sandboxes && !schema.dispatch) || schema.legacy_dispatch)) await client.query(`
            LOCK TABLE pma_platform.turns IN SHARE ROW EXCLUSIVE MODE;
            DO $$ BEGIN
                IF EXISTS (SELECT FROM pma_platform.turns WHERE state IN ('queued','running','sleeping') OR lease_id IS NOT NULL)
                    OR EXISTS (SELECT FROM pma_platform.session_fencing WHERE epoch_reserved)
                    OR EXISTS (SELECT FROM pma_platform.history_edits WHERE finished_at IS NULL)
                    OR EXISTS (SELECT FROM pma_platform.tool_operations)
                THEN RAISE EXCEPTION 'Drain Turns, outstanding jobs, fences and edits before switching tool delivery'; END IF;
            END $$;
        `);
        if (!schema.schedules) await install("schedules");
        if (!schema.tree) await install("agent-tree");
        await install("turn-locks");
        if (!schema.commandState || !schema.tenants || !schema.session_events || !schema.agentCommands || !schema.tree) {
            await install("turn-stop");
        }
        await install("history-edits");
        await client.query(`CREATE INDEX IF NOT EXISTS user_mail_activity
            ON pma_platform.user_or_agent_messages(session_id, created_at, id)
            WHERE source='user' AND content IS NOT NULL AND state<>'withdrawn'`);
        if (!schema.tenants || schema.legacy_sandbox_type) await install("workspace-choice");
        if (!schema.commandState) {
            if (schema.parking && !schema.operations) await client.query(`
                LOCK TABLE pma_platform.pending_tool_results IN ACCESS EXCLUSIVE MODE;
                DO $$ BEGIN
                    IF EXISTS (SELECT FROM pma_platform.pending_tool_results) OR EXISTS (
                        SELECT FROM pi_durable.tasks WHERE status<>'terminal' AND kind='"pi.tool"'
                        AND record::json #>> '{memos,pma.operation,id}' IS NOT NULL
                    ) THEN RAISE EXCEPTION 'Drain outstanding remote jobs before upgrading'; END IF;
                END $$;
                DROP TRIGGER discard_unaccepted_replies ON pma_platform.session_fencing;
                DROP FUNCTION pma_platform.discard_unaccepted_replies();
                DROP TABLE pma_platform.pending_tool_results;
            `);
            await client.query(await readFile(new URL("./tool-operations.sql", import.meta.url), "utf8"));
        }
        if (!schema.claim_turns) await install("claim-turns");
        await install("worker-queries");
        if (!schema.mcp) await install("mcp");
        if (!schema.sandboxes) await install("sandbox");
        await install("bind-workspace");
        if (!schema.commandState || !schema.dispatch || !schema.sandboxes) await install("tool-admission");
        if (!schema.commandState || !schema.dispatch || !schema.sandboxes || schema.legacy_dispatch) await install("sandbox-dispatch");
        if (!schema.tenants || !schema.continuation) await client.query(await readFile(new URL("./turn-continue.sql", import.meta.url), "utf8"));
        if (!schema.tenants || !schema.parking || !schema.session_turns || schema.turn_model) {
            await client.query(await readFile(new URL("./turn-admission.sql", import.meta.url), "utf8"));
        }
        if (!schema.queue_index) await client.query(`
            CREATE INDEX IF NOT EXISTS platform_turns_queued
                ON pma_platform.turns (created_at, session_id) WHERE state='queued';
            DROP INDEX IF EXISTS pma_platform.platform_turns_claimable;
        `);
        if (schema.legacy_fence_position) await client.query(`
            UPDATE pma_platform.session_fencing f SET kafka_partition=s.fence_partition
            FROM pi_durable.sessions s
            WHERE f.session_id=s.session_id AND f.kafka_partition IS NULL AND s.fence_partition IS NOT NULL;
            ALTER TABLE pi_durable.sessions DROP COLUMN fence_offset, DROP COLUMN fence_partition;
        `);
        if (schema.legacy_projection_state) await client.query(`
            DROP TRIGGER IF EXISTS requeue_on_projected_fence ON pi_durable.sessions;
            -- A pending row stored the target epoch. Retain its reservation and restore the effective epoch.
            -- An old first-epoch reservation is superseded by the initial epoch of one.
            UPDATE pma_platform.session_fencing
            SET epoch=greatest(1,epoch-1), epoch_reserved=epoch>1
            WHERE epoch_reserved;
            ALTER TABLE pi_durable.sessions DROP COLUMN projected_epoch, DROP COLUMN projected_open;
        `);
        if (!schema.turn_recovery || schema.legacy_projection_state) {
            await client.query(await readFile(new URL("./fence-projection.sql", import.meta.url), "utf8"));
        }
        if (schema.legacy_handoff_offset) await client.query(`
            -- Put a fence after any legacy handoff whose acknowledged tail may still need projection.
            UPDATE pma_platform.session_fencing f SET epoch_reserved=true
            WHERE f.kafka_offset IS NOT NULL AND NOT f.epoch_reserved
              AND NOT EXISTS (
                  SELECT 1 FROM pma_platform.turns t WHERE t.session_id=f.session_id AND t.lease_id IS NOT NULL
              )
              AND NOT coalesce((
                  SELECT min(p.next_offset) > f.kafka_offset FROM pi_durable.projection_offsets p
                  WHERE p.partition=f.kafka_partition
              ), false);
            ALTER TABLE pma_platform.session_fencing DROP COLUMN kafka_offset;
        `);
        if (schema.base && !schema.initial_epoch) await client.query(`
            ALTER TABLE pma_platform.session_fencing ALTER COLUMN epoch SET DEFAULT 1;
            UPDATE pma_platform.session_fencing f SET epoch=1
            WHERE f.epoch=0 AND EXISTS (
                SELECT 1 FROM pma_platform.sessions c WHERE c.session_id=f.session_id
            );
        `);
        await client.query(await readFile(new URL("./turn-lease-expiry.sql", import.meta.url), "utf8"));
        await install("mail-admission");
        if (schema.single_reservation) {
            await client.query(`
                DROP INDEX pma_platform.platform_messages_one_sending;
                UPDATE pma_platform.user_or_agent_messages m SET state='sending'
                FROM pi_durable.submissions s
                WHERE s.status='queued' AND m.state='handed_off'
                  AND s.session_id=m.session_id AND s.conversation_id=1
                  AND s.request_id=to_json('platform-mail:' || m.id::text)::text
            `);
        }
        if (!schema.commandState || !schema.session_events || !schema.session_settings || !schema.continuation || !schema.sleeping || !schema.turn_task_settlement || schema.legacy_handoff_offset || schema.single_reservation) {
            await client.query(await readFile(new URL("./turn-settlement.sql", import.meta.url), "utf8"));
        }
        if (!schema.session_turns || schema.single_reservation) {
            await client.query(`SELECT pma_platform.open_next_turn(session_id)
                FROM (SELECT DISTINCT session_id FROM pma_platform.user_or_agent_messages WHERE state IN ('pending','sending')) waiting`);
        }
        if (!schema.commandState || !schema.agentCommands || !schema.routes || !schema.tree) await install("agent-routing");
        if (!schema.routes || !schema.native_projection || schema.legacy_projection_state) {
            await client.query(await readFile(new URL("./native-projection.sql", import.meta.url), "utf8"));
        }
    });
}
