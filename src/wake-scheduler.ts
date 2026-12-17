import { commandChannel } from "./platform-command.ts";
import { startPlatformCommands } from "./platform-executor.ts";
import { timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { Client, Pool } from "pg";
import { WebSocket, WebSocketServer } from "ws";
import { HISTORY_TTL_MS } from "./entry-history-cache.ts";
import { startTurnTimers } from "./turn-timers.ts";
import { PlatformTurns } from "./platform-turns.ts";
import { MAX_SESSION_CLAIM_BATCH } from "./session-leases.ts";
import { SESSION_WAKE_CHANNEL, MAIL_REFRESH_FRAME } from "./session-wake-notifier.ts";
import { LivePublisher } from "./live-transport.ts";

const sessionIdPattern = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const pollPageSize = 128;
const defaultPollMs = 1_000;

type Owner = { sockets: Set<WebSocket>; epoch: string };

export async function startWakeScheduler(options: {
    databaseUrl: string;
    secret: string;
    liveSecret?: string;
    host?: string;
    port?: number;
    pollMs?: number;
    claimTimeoutMs?: number;
    heartbeatMs?: number;
    kafkaTopic?: string;
    onError?: (error: unknown) => void;
}) {
    if (!options.secret) throw new Error("The Worker socket requires a management secret");
    const waiting = new Map<WebSocket, number>();
    const reclaimable = new Map<WebSocket, number>();
    const reclaiming = new Map<WebSocket, number>();
    const claiming = new Map<WebSocket, { capacity: number; timeout: NodeJS.Timeout }>();
    const awaitingPong = new Set<WebSocket>();
    const owners = new Map<string, Owner>();
    const endpoints = new Map<string, { owner: WebSocket; url: string }>();
    const routes = options.liveSecret ? new LivePublisher<string | null>(options.liveSecret, id => endpoints.get(id)?.url) : undefined;
    const warmWorkers = new Map<string, { socket: WebSocket; expires: number }>();
    // Workers can keep claiming a discovered backlog between polls.
    let readySessions = new Set<string>();
    const claimedDuringPoll = new Set<string>();
    const pool = new Pool({ connectionString: options.databaseUrl, connectionTimeoutMillis: 2_000,
        statement_timeout: 10_000, query_timeout: 12_000 });
    const turns = new PlatformTurns(pool);
    let polling: Promise<void> | undefined;
    let scheduled: ReturnType<typeof setImmediate> | undefined;
    let checkRequested = false;
    let moreClaimable = false;
    let listening = false;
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
        if (routes && request.url === "/live") return routes.upgrade(request, socket, head);
        const presented = Buffer.from(request.headers.authorization ?? "");
        if (request.url !== "/worker" || presented.length !== authorized.length
            || !timingSafeEqual(presented, authorized)) {
            socket.end("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n");
            return;
        }
        sockets.handleUpgrade(request, socket, head, (connection) => sockets.emit("connection", connection, request));
    });

    function clearClaim(socket: WebSocket): boolean {
        clearTimeout(claiming.get(socket)?.timeout);
        return claiming.delete(socket);
    }

    function wakeWorkers(): void {
        let available = readySessions.size;
        for (const claim of claiming.values()) available -= claim.capacity;
        function wake(socket: WebSocket, sessionId?: string): void {
            const capacity = waiting.get(socket);
            if (capacity === undefined) return;
            waiting.delete(socket);
            if (socket.readyState !== WebSocket.OPEN) return;
            const timeout = setTimeout(() => {
                claiming.delete(socket);
                requestCheck();
            }, options.claimTimeoutMs ?? 1_000);
            claiming.set(socket, { capacity, timeout });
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
        for (const count of reclaiming.values()) available -= count;
        for (const [socket, capacity] of reclaimable) {
            if (available <= 0) break;
            if (claiming.has(socket) || reclaiming.has(socket) || socket.readyState !== WebSocket.OPEN) continue;
            const count = Math.min(capacity, available);
            reclaimable.delete(socket);
            reclaiming.set(socket, count);
            available -= count;
            send(socket, "reclaim:" + count);
        }
    }

    function send(socket: WebSocket, frame: string): void {
        socket.send(frame, (error) => { if (error) socket.terminate(); });
    }

    function routeMail(payload?: string): void {
        if (payload === MAIL_REFRESH_FRAME) {
            const sockets = new Set([...owners.values()].flatMap((owner) => [...owner.sockets]));
            for (const socket of sockets) {
                if (socket.readyState === WebSocket.OPEN) send(socket, MAIL_REFRESH_FRAME);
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
            if (typeof id !== "string" || (conversationId !== "reply" && (!Number.isSafeInteger(conversationId) || conversationId <= 0))) continue;
            const owner = owners.get(id);
            if (!owner) continue;
            for (const socket of owner.sockets) {
                if (socket.readyState === WebSocket.OPEN) send(socket, conversationId === "reply" ? "reply:" + id + ":" + owner.epoch : "mail:" + id + ":" + owner.epoch + ":" + conversationId);
            }
        }
    }

    function requestCheck(): void {
        if (abort.signal.aborted) return;
        checkRequested = true;
        scheduleCheck();
    }

    function scheduleCheck(): void {
        if (!checkRequested || scheduled || polling || abort.signal.aborted) return;
        scheduled = setImmediate(() => {
            scheduled = undefined;
            checkRequested = false;
            polling = poll().finally(() => {
                polling = undefined;
                scheduleCheck();
            });
        });
    }

    async function poll(): Promise<void> {
        try {
            claimedDuringPoll.clear();
            const due = await turns.pollSessions(pollPageSize, waiting.size > 0 || claiming.size > 0 || reclaimable.size > 0, options.kafkaTopic);
            moreClaimable = due.claimable.length === pollPageSize;
            readySessions = new Set(due.claimable.filter((id) => !claimedDuringPoll.has(id)));
            if (!abort.signal.aborted) wakeWorkers();
        } catch (error) {
            if (!abort.signal.aborted) options.onError?.(error);
        }
    }

    sockets.on("connection", (socket, request) => {
        const owned = new Set<string>();
        const advertised = new Set<string>();
        function dropRoute(id: string) {
            advertised.delete(id);
            if (endpoints.get(id)?.owner !== socket) return;
            endpoints.delete(id);
            routes?.publish(id, null);
        }
        let offered = false;
        function remember(reference: string): string | undefined {
            const [id, epoch, trailing] = reference.split("@");
            if (!sessionIdPattern.test(id) || !epoch || !/^[1-9][0-9]{0,18}$/.test(epoch) || trailing !== undefined) return;
            const previous = owners.get(id);
            if (previous && BigInt(previous.epoch) > BigInt(epoch)) return;
            // Normal successor Turns reuse the epoch. A reconnect cannot displace the new owner.
            if (previous?.epoch === epoch) previous.sockets.add(socket);
            else owners.set(id, { sockets: new Set([socket]), epoch });
            owned.add(id);
            return id;
        }
        function forget(id: string): void {
            const owner = owners.get(id);
            if (owner?.sockets.delete(socket) && !owner.sockets.size) owners.delete(id);
            owned.delete(id);
        }
        socket.on("pong", () => awaitingPong.delete(socket));
        socket.on("message", (message) => {
            const frame = message.toString();
            if (routes && frame.startsWith("live:")) {
                const [, lease, rawPort] = frame.split(":");
                const port = Number(rawPort);
                const host = request.socket.remoteAddress;
                if (!host || !sessionIdPattern.test(lease) || !Number.isInteger(port) || port < 0 || port > 65535) return;
                if (!port) return dropRoute(lease);
                const url = `ws://${host.includes(":") ? "[" + host + "]" : host}:${port}/live`;
                advertised.add(lease);
                endpoints.set(lease, { owner: socket, url });
                routes.publish(lease, url);
            } else if (frame.startsWith("ready:")) {
                const capacity = Number(frame.slice("ready:".length));
                if (Number.isInteger(capacity) && capacity > 0 && capacity <= MAX_SESSION_CLAIM_BATCH && !claiming.has(socket)) {
                    reclaimable.delete(socket);
                    waiting.set(socket, capacity);
                    wakeWorkers();
                    if (readySessions.size === 0 && (!offered || moreClaimable)) requestCheck();
                    offered = true;
                }
            } else if (frame.startsWith("reclaimable:")) {
                const count = Number(frame.slice("reclaimable:".length));
                if (!Number.isInteger(count) || count < 0 || count > MAX_SESSION_CLAIM_BATCH) return;
                if (count === 0) reclaimable.delete(socket);
                else if (!waiting.has(socket) && !claiming.has(socket)) {
                    reclaimable.set(socket, count);
                    requestCheck();
                }
            } else if (frame === "reclaimed") {
                if (reclaiming.delete(socket)) requestCheck();
            } else if (frame === "draining") {
                reclaimable.delete(socket);
                reclaiming.delete(socket);
                waiting.delete(socket);
                if (clearClaim(socket)) requestCheck();
            } else if (frame.startsWith("claimed:") || frame.startsWith("owned:")) {
                const [kind, batch, references, extra] = frame.split(":");
                if (extra !== undefined || !/^[1-9]\d{0,15}$/.test(batch) || references === undefined)
                    return socket.terminate();
                const members = references ? references.split(",") : [];
                if (members.length > MAX_SESSION_CLAIM_BATCH) return socket.terminate();
                const ids = members.map(remember).filter(id => id !== undefined);
                if (kind === "claimed" && clearClaim(socket) && ids.length === 0) {
                    readySessions.clear();
                    moreClaimable = false;
                }
                for (const id of ids) {
                    readySessions.delete(id);
                    claimedDuringPoll.add(id);
                }
                if (members.length) send(socket, "registered:" + batch);
            } else if (frame.startsWith("released:")) {
                forget(frame.slice("released:".length));
                offered = false;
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
            reclaimable.delete(socket);
            if (reclaiming.delete(socket)) requestCheck();
            awaitingPong.delete(socket);
            if (clearClaim(socket)) requestCheck();
            for (const id of owned) forget(id);
            for (const id of advertised) dropRoute(id);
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
                if (channel === commandChannel) return commands.wake();
                if (channel !== SESSION_WAKE_CHANNEL) return;
                if (payload?.startsWith("stop:")) {
                    const owner = owners.get(payload.split(":")[1]);
                    for (const socket of owner?.sockets ?? []) if (socket.readyState === WebSocket.OPEN) send(socket, payload);
                } else if (payload?.startsWith("session:")) {
                    const owner = owners.get(payload.slice("session:".length));
                    for (const socket of owner?.sockets ?? []) {
                        if (socket.readyState === WebSocket.OPEN) send(socket, payload);
                    }
                } else {
                    routeMail(payload);
                }
                requestCheck();
            });
            try {
                await client.connect();
                await client.query("LISTEN " + SESSION_WAKE_CHANNEL);
                await client.query("LISTEN " + commandChannel);
                commands.wake();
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
    const commands = startPlatformCommands(options.databaseUrl, options.onError);
    const listener = listen();
    const stopTimers = options.kafkaTopic ? undefined : startTurnTimers(pool, defaultPollMs, options.onError);
    requestCheck();
    const heartbeat = setInterval(() => {
        for (const socket of sockets.clients) {
            if (socket.readyState !== WebSocket.OPEN) continue;
            if (awaitingPong.has(socket)) socket.terminate();
            else {
                awaitingPong.add(socket);
                socket.ping();
            }
        }
    }, options.heartbeatMs ?? 15_000);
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
            clearInterval(heartbeat);
            for (const socket of claiming.keys()) clearClaim(socket);
            clearInterval(timer);
            clearImmediate(scheduled);
            abort.abort();
            routes?.close();
            for (const socket of sockets.clients) socket.terminate();
            await Promise.all([listener, polling, new Promise<void>((resolve) => server.close(() => resolve()))]);
            await commands.close();
            await stopTimers?.();
            await pool.end();
        },
    };
}
