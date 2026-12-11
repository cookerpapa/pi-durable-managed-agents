import { timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { Client, Pool } from "pg";
import { WebSocket, WebSocketServer } from "ws";
import { HISTORY_TTL_MS } from "./entry-history-cache.ts";
import { PlatformTurns } from "./platform-turns.ts";
import { MAX_SESSION_CLAIM_BATCH } from "./session-leases.ts";
import { SESSION_WAKE_CHANNEL, STEER_REFRESH_FRAME } from "./session-wake-notifier.ts";

const sessionIdPattern = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const reconciliationBatchSize = 32;
const pollPageSize = 128;
const defaultPollMs = 1_000;

type Owner = { socket: WebSocket; epoch: string };

export async function startWakeScheduler(options: {
    databaseUrl: string;
    secret: string;
    host?: string;
    port?: number;
    pollMs?: number;
    onError?: (error: unknown) => void;
}) {
    if (!options.secret) throw new Error("The Worker socket requires a management secret");
    const waiting = new Map<WebSocket, number>();
    const claiming = new Map<WebSocket, number>();
    const owners = new Map<string, Owner>();
    const warmWorkers = new Map<string, { socket: WebSocket; expires: number }>();
    // Workers can keep claiming a discovered backlog between polls.
    let readySessions = new Set<string>();
    const claimedDuringPoll = new Set<string>();
    const pool = new Pool({ connectionString: options.databaseUrl, connectionTimeoutMillis: 2_000 });
    const turns = new PlatformTurns(pool);
    let polling: Promise<void> | undefined;
    let scheduled: ReturnType<typeof setImmediate> | undefined;
    let checkRequested = false;
    let moreClaimable = false;
    let listening = false;
    let cursor: string | null = null;
    const abort = new AbortController();
    pool.on("error", (error) => {
        if (!abort.signal.aborted) options.onError?.(error);
    });
    const authorized = Buffer.from("Bearer " + options.secret);
    const sockets = new WebSocketServer({ noServer: true, maxPayload: 8 * 1024 });
    const server = createServer((_request, reply) => {
        reply.statusCode = 404;
        reply.end();
    });
    server.on("upgrade", (request, socket, head) => {
        const presented = Buffer.from(request.headers.authorization ?? "");
        if (request.url !== "/worker" || presented.length !== authorized.length
            || !timingSafeEqual(presented, authorized)) {
            socket.end("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n");
            return;
        }
        sockets.handleUpgrade(request, socket, head, (connection) => sockets.emit("connection", connection, request));
    });

    function wakeWorkers(): void {
        let available = readySessions.size;
        for (const capacity of claiming.values()) available -= capacity;
        function wake(socket: WebSocket, sessionId?: string): void {
            const capacity = waiting.get(socket);
            if (capacity === undefined) return;
            waiting.delete(socket);
            if (socket.readyState !== WebSocket.OPEN) return;
            claiming.set(socket, capacity);
            available -= capacity;
            send(socket, sessionId ? "wake:" + sessionId : "wake");
        }
        for (const id of readySessions) {
            if (available <= 0 || waiting.size === 0) break;
            const warm = warmWorkers.get(id);
            if (warm && warm.expires > Date.now()) wake(warm.socket, id);
        }
        for (const socket of waiting.keys()) {
            if (available <= 0) break;
            wake(socket);
        }
    }

    function send(socket: WebSocket, frame: string): void {
        socket.send(frame, (error) => { if (error) socket.terminate(); });
    }

    function routeSteers(payload?: string): void {
        if (payload === STEER_REFRESH_FRAME) {
            const sockets = new Set([...owners.values()].map((owner) => owner.socket));
            for (const socket of sockets) {
                if (socket.readyState === WebSocket.OPEN) send(socket, STEER_REFRESH_FRAME);
            }
            return;
        }
        if (!payload?.startsWith("[")) return;
        let targets: unknown;
        try { targets = JSON.parse(payload); }
        catch { return; }
        if (!Array.isArray(targets)) return;
        for (const target of targets) {
            if (!Array.isArray(target) || target.length !== 2) continue;
            const [id, conversationId] = target;
            if (typeof id !== "string" || !Number.isSafeInteger(conversationId) || conversationId <= 0) continue;
            const owner = owners.get(id);
            if (owner?.socket.readyState === WebSocket.OPEN) {
                send(owner.socket, "steer:" + id + ":" + owner.epoch + ":" + conversationId);
            }
        }
    }

    function requestCheck(): void {
        if (abort.signal.aborted) return;
        checkRequested = true;
        scheduleCheck();
    }

    function scheduleCheck(): void {
        if ((!checkRequested && cursor === null) || scheduled || polling || abort.signal.aborted) return;
        scheduled = setImmediate(() => {
            scheduled = undefined;
            // Keep wakes that arrived during an earlier page. They may refer
            // to a Session behind the cursor and need a fresh pass.
            if (cursor === null) checkRequested = false;
            polling = poll().finally(() => {
                polling = undefined;
                scheduleCheck();
            });
        });
    }

    async function reconcileBatch(ids: string[]) {
        try {
            return await turns.reconcileBatch(ids);
        } catch (error) {
            if (abort.signal.aborted) return [];
            options.onError?.(error);
            if (ids.length === 1) return [];
            // The batch rolled back or its commit is uncertain. Re-read each
            // Session so one failed reconciliation doesn't stall its neighbors.
            const retries = await Promise.allSettled(ids.map((id) => turns.reconcileBatch([id])));
            return retries.flatMap((retry) => {
                if (retry.status === "fulfilled") return retry.value;
                if (!abort.signal.aborted) options.onError?.(retry.reason);
                return [];
            });
        }
    }

    async function poll(): Promise<void> {
        try {
            claimedDuringPoll.clear();
            const due = await turns.pollSessions(cursor, pollPageSize, waiting.size > 0 || claiming.size > 0, owners.size > 0);
            cursor = due.reconcile.length === pollPageSize ? due.reconcile.at(-1)! : null;
            moreClaimable = due.claimable.length === pollPageSize;
            const claimable = new Set(due.claimable);
            const owned = new Set(due.ownedQueued);
            for (let start = 0; start < due.reconcile.length && !abort.signal.aborted; start += reconciliationBatchSize) {
                const batch = due.reconcile.slice(start, start + reconciliationBatchSize);
                for (const row of await reconcileBatch(batch)) {
                    const id = row.session_id;
                    if (row.claimable) {
                        claimable.add(id);
                        continue;
                    }
                    claimable.delete(id);
                    if (row.owned && (row.queued || row.settled)) owned.add(id);
                }
            }
            for (const id of owned) {
                const owner = owners.get(id);
                if (owner?.socket.readyState === WebSocket.OPEN) send(owner.socket, "session:" + id);
            }
            for (const id of claimedDuringPoll) claimable.delete(id);
            readySessions = claimable;
            if (!abort.signal.aborted) wakeWorkers();
        } catch (error) {
            cursor = null;
            if (!abort.signal.aborted) options.onError?.(error);
        }
    }

    sockets.on("connection", (socket) => {
        const owned = new Set<string>();
        let offered = false;
        function remember(reference: string): string | undefined {
            const [id, epoch, trailing] = reference.split("@");
            if (!sessionIdPattern.test(id) || !epoch || !/^[1-9][0-9]{0,18}$/.test(epoch) || trailing !== undefined) return;
            const previous = owners.get(id);
            if (previous && BigInt(previous.epoch) > BigInt(epoch)) return;
            owners.set(id, { socket, epoch });
            owned.add(id);
            return id;
        }
        function forget(id: string): void {
            if (owners.get(id)?.socket === socket) owners.delete(id);
            owned.delete(id);
        }
        socket.on("message", (message) => {
            const frame = message.toString();
            if (frame.startsWith("ready:")) {
                const capacity = Number(frame.slice("ready:".length));
                if (Number.isInteger(capacity) && capacity > 0 && capacity <= MAX_SESSION_CLAIM_BATCH && !claiming.has(socket)) {
                    waiting.set(socket, capacity);
                    wakeWorkers();
                    if (readySessions.size === 0 && (!offered || moreClaimable)) requestCheck();
                    offered = true;
                }
            } else if (frame.startsWith("claimed:")) {
                claiming.delete(socket);
                const ids = frame.slice("claimed:".length).split(",").map(remember).filter((id) => id !== undefined);
                // After an empty claim, refresh readiness before offering the
                // same work again. A row may be locked or have settled.
                if (ids.length === 0) {
                    readySessions.clear();
                    moreClaimable = false;
                }
                for (const id of ids) {
                    readySessions.delete(id);
                    claimedDuringPoll.add(id);
                }
            } else if (frame.startsWith("owned:")) {
                const id = remember(frame.slice("owned:".length));
                if (id) send(socket, "session:" + id);
            } else if (frame.startsWith("released:")) {
                forget(frame.slice("released:".length));
            } else if (frame.startsWith("warm:")) {
                const [id, rawTtl] = frame.slice("warm:".length).split(":");
                const ttl = Number(rawTtl);
                if (sessionIdPattern.test(id) && Number.isSafeInteger(ttl) && ttl > 0 && ttl <= HISTORY_TTL_MS) {
                    warmWorkers.set(id, { socket, expires: Date.now() + ttl });
                }
            } else if (frame.startsWith("cold:")) {
                const id = frame.slice("cold:".length);
                if (warmWorkers.get(id)?.socket === socket) warmWorkers.delete(id);
            }
        });
        socket.on("close", () => {
            waiting.delete(socket);
            claiming.delete(socket);
            for (const id of owned) forget(id);
            for (const [id, warm] of warmWorkers) if (warm.socket === socket) warmWorkers.delete(id);
        });
        socket.on("error", () => socket.terminate());
    });

    async function listen(): Promise<void> {
        while (!abort.signal.aborted) {
            const client = new Client({ connectionString: options.databaseUrl, connectionTimeoutMillis: 2_000 });
            const disconnected = new Promise<void>((resolve) => {
                client.once("end", resolve);
                client.on("error", (error) => {
                    if (!abort.signal.aborted) options.onError?.(error);
                    resolve();
                });
            });
            const stop = () => { void client.end().catch(() => {}); };
            abort.signal.addEventListener("abort", stop, { once: true });
            client.on("notification", ({ channel, payload }) => {
                if (channel !== SESSION_WAKE_CHANNEL) return;
                routeSteers(payload);
                requestCheck();
            });
            try {
                await client.connect();
                await client.query("LISTEN " + SESSION_WAKE_CHANNEL);
                listening = true;
                requestCheck();
                if (!abort.signal.aborted) await disconnected;
            } catch (error) {
                if (!abort.signal.aborted) options.onError?.(error);
            } finally {
                listening = false;
                abort.signal.removeEventListener("abort", stop);
                await client.end().catch(() => {});
            }
            await delay(500, undefined, { signal: abort.signal }).catch(() => {});
        }
    }

    await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(options.port ?? 0, options.host ?? "127.0.0.1", () => {
            server.off("error", reject);
            resolve();
        });
    });
    const port = (server.address() as { port: number }).port;
    const listener = listen();
    requestCheck();
    const timer = setInterval(() => {
        const now = Date.now();
        for (const [id, warm] of warmWorkers) if (warm.expires <= now) warmWorkers.delete(id);
        requestCheck();
    }, options.pollMs ?? defaultPollMs);

    return {
        port,
        get listening() { return listening; },
        get waitingWorkers() { return waiting.size; },
        async close(): Promise<void> {
            clearInterval(timer);
            clearImmediate(scheduled);
            abort.abort();
            for (const socket of sockets.clients) socket.terminate();
            await Promise.all([listener, polling, new Promise<void>((resolve) => server.close(() => resolve()))]);
            await pool.end();
        },
    };
}
