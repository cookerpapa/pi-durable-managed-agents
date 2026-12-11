import { EventEmitter } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { BACKGROUND_CONTEXT, withAbortSignal } from "@earendil-works/chord/context";
import type { Models } from "@earendil-works/pi-ai/models";
import { createRegistry, Harness, type AgentChange, type ConversationId, type Extension } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { WebSocket } from "ws";
import type { KafkaWriter } from "./kafka-writer.ts";
import type { KafkaSessionStorage } from "./kafka-storage.ts";
import { withCompleteToolCalls } from "./complete-tool-calls.ts";
import { EntryHistoryCache } from "./entry-history-cache.ts";
import { PlatformMailbox, platformMailRequestId } from "./platform-mailbox.ts";
import { createPlatformMailDelivery } from "./platform-mail-delivery.ts";
import { PlatformTurns } from "./platform-turns.ts";
import { MAX_SESSION_CLAIM_BATCH, SessionLeaseLost, SessionLeases, type TurnClaim } from "./session-leases.ts";
import { SessionWakeNotifier, STEER_REFRESH_FRAME } from "./session-wake-notifier.ts";
import { SteerHints } from "./steer-hints.ts";
import { PostgresStorage } from "./storage.ts";
import { createSubagentExtension } from "./subagent.ts";
import type { PlatformTurn } from "./turn-record.ts";

type WorkerOptions = {
    pool: Pool;
    schedulerUrl: string;
    secret: string;
    maxSessions: number;
    claimBatchSize?: number;
    leaseMs: number;
    historyCacheBytes?: number;
    kafka?: KafkaWriter;
    models: Models;
    agent: AgentChange;
    extensions?: readonly Extension[];
    onError?: (error: unknown) => void;
};

type OwnedSession = {
    epoch: string;
    steerHints: SteerHints;
    abort: AbortController;
    finished: Promise<void>;
    events: EventEmitter;
};

function waitForProgress(events: EventEmitter, signal: AbortSignal, timeoutMs: number): Promise<void> {
    if (signal.aborted) return Promise.resolve();
    return new Promise((resolve) => {
        const timer = setTimeout(finish, timeoutMs);
        events.once("progress", finish);
        signal.addEventListener("abort", finish, { once: true });
        function finish() {
            clearTimeout(timer);
            events.off("progress", finish);
            signal.removeEventListener("abort", finish);
            resolve();
        }
    });
}

async function within(work: Promise<unknown>, ms: number): Promise<boolean> {
    const timer = new AbortController();
    try {
        return await Promise.race([
            work.then(() => true),
            delay(ms, false, { signal: timer.signal }),
        ]);
    } finally {
        timer.abort();
    }
}

export function startSessionWorker(options: WorkerOptions) {
    if (!Number.isSafeInteger(options.maxSessions) || options.maxSessions < 1) throw new Error("Invalid Worker capacity");
    const batchSize = options.claimBatchSize ?? 8;
    if (!Number.isSafeInteger(batchSize) || batchSize < 1 || batchSize > MAX_SESSION_CLAIM_BATCH) {
        throw new Error("Invalid Worker claim batch size");
    }
    if (!options.secret) throw new Error("The Worker socket requires a management secret");
    const models = withCompleteToolCalls(options.models);
    const wake = new SessionWakeNotifier(options.pool.options, options.onError);
    const mailbox = new PlatformMailbox(options.pool, wake);
    const turns = new PlatformTurns(options.pool);
    const leases = new SessionLeases(options.pool, options.leaseMs, wake, options.kafka?.topic);
    const sessions = new Map<string, OwnedSession>();
    const stats = { claims: 0 };
    const cadenceMs = Math.max(1, Math.floor(options.leaseMs / 3));
    let socket: WebSocket | undefined;
    const history = new EntryHistoryCache(options.historyCacheBytes, (id, ttl) => {
        if (socket?.readyState === WebSocket.OPEN) socket.send(ttl ? "warm:" + id + ":" + ttl : "cold:" + id);
    });
    let reconnect: ReturnType<typeof setTimeout> | undefined;
    let claiming: Promise<void> | undefined;
    let repairing: Promise<void> | undefined;
    let stopped = false;
    let offered = false;

    function offer(): void {
        if (stopped || offered || claiming || sessions.size >= options.maxSessions || socket?.readyState !== WebSocket.OPEN) return;
        offered = true;
        const connection = socket;
        const capacity = Math.min(batchSize, options.maxSessions - sessions.size);
        connection.send("ready:" + capacity, (error) => { if (error) connection.terminate(); });
    }

    async function loadSteers(destinations: ReadonlyMap<string, SteerHints>): Promise<void> {
        if (destinations.size === 0) return;
        for (const target of await mailbox.pendingSteerTargets([...destinations.keys()])) {
            destinations.get(target.sessionId)?.mark(target.conversationId);
        }
    }

    function repairSteers(): void {
        if (stopped || repairing || sessions.size === 0) return;
        // The snapshot holds the hint objects from these exact lease instances.
        const held = new Map([...sessions].map(([id, owner]) => [id, owner.steerHints]));
        repairing = loadSteers(held).catch((error) => options.onError?.(error)).finally(() => {
            repairing = undefined;
        });
    }

    async function drive(
        lease: TurnClaim, abort: AbortController, claimedAt: number, events: EventEmitter,
        steerHints: SteerHints, bootstrap: Promise<void>,
    ): Promise<void> {
        const context = withAbortSignal(abort.signal, BACKGROUND_CONTEXT);
        let harness: Harness | undefined;
        let recover = true;
        let closingLease = false;
        let renewal: Promise<void> | undefined;
        const loseLease = () => abort.abort(new SessionLeaseLost(lease.sessionId));
        const deadline = setTimeout(loseLease, Math.max(0, claimedAt + options.leaseMs - performance.now()));
        let deadlineTimer = deadline;
        const heartbeat = setInterval(() => {
            if (abort.signal.aborted || renewal) return;
            const began = performance.now();
            renewal = leases.renew(lease).then((renewed) => {
                if (closingLease || abort.signal.aborted) return;
                if (!renewed) { loseLease(); return; }
                clearTimeout(deadlineTimer);
                deadlineTimer = setTimeout(loseLease, Math.max(0, began + options.leaseMs - performance.now()));
            }).catch((error) => {
                options.onError?.(error);
                loseLease();
            }).finally(() => { renewal = undefined; });
        }, cadenceMs);

        let kafkaStorage: KafkaSessionStorage | undefined;
        try {
            await bootstrap;
            if (options.kafka) {
                const { KafkaSessionStorage } = await import("./kafka-storage.ts");
                if (!lease.position) throw new Error("Kafka lease is missing its projected position");
                kafkaStorage = await KafkaSessionStorage.open(options.pool, options.kafka, lease, lease.position, abort.signal);
            }
            const storage = kafkaStorage ?? await PostgresStorage.open(options.pool, lease.sessionId, lease, history);
            const registry = createRegistry();
            registry.install(createSubagentExtension(storage, async (draft) => {
                const target = { sessionId: lease.sessionId, conversationId: draft.target };
                if (!await turns.manages(target)) return;
                const message = await mailbox.accept(target, {
                    source: "agent", senderId: String(draft.sender), requestKey: draft.requestKey,
                    mode: draft.mode, content: draft.content,
                }, lease);
                return message.id;
            }));
            for (const extension of options.extensions ?? []) registry.install(extension);
            const delivery = createPlatformMailDelivery(mailbox, lease.sessionId, () => harness!, lease, steerHints);
            registry.install(delivery.extension);
            harness = await Harness.open(storage, { models, registry }, context);
            const current = harness;
            let progress = 0;
            events.on("progress", () => { progress++; });
            current.subscribeCommits(({ changes }) => {
                if (changes.some((change) => change.type === "task" && change.value.state.status === "terminal")) {
                    events.emit("progress");
                }
            });
            await current.root(context, { agent: { ...options.agent, model: lease.turn.model } });

            async function startTurn(turn: PlatformTurn): Promise<void> {
                const requestId = platformMailRequestId(turn.openingMessageId);
                const receipt = kafkaStorage
                    ? await storage.submissionByRequest(turn.conversationId, requestId, context)
                    : await turns.openingReceipt(turn);
                if (!receipt) {
                    const conversation = await current.conversation(turn.conversationId, context);
                    if (!conversation) throw new Error("The Turn's Pi Conversation does not exist");
                    await conversation.configure({ model: turn.model, cwd: turn.workspace?.cwd ?? null }, context);
                    await conversation.submit({
                        type: "input", whenBusy: "reject", content: turn.openingContent,
                        requestId,
                    }, context);
                }
                await kafkaStorage?.waitUntilProjected(abort.signal);
                await turns.markOpeningHandedOff(turn, lease);
            }

            for (const turn of await turns.running(lease.sessionId)) await startTurn(turn);
            harness.resume();
            while (!abort.signal.aborted) {
                const observed = progress;
                for (const turn of await turns.claimOwned(lease)) await startTurn(turn);
                if ((await harness.inspect(context)).tasks.length === 0 && !await turns.hasActive(lease.sessionId)) {
                    recover = false;
                    break;
                }
                if (observed === progress) await waitForProgress(events, abort.signal, cadenceMs);
            }
        } catch (error) {
            if (!abort.signal.aborted) options.onError?.(error);
        } finally {
            let closed = false;
            try {
                await harness?.close(BACKGROUND_CONTEXT);
                closed = true;
            } finally {
                closingLease = true;
                clearInterval(heartbeat);
                clearTimeout(deadlineTimer);
                await renewal;
                const clean = closed && !recover && !abort.signal.aborted;
                const returned = await leases.finish(lease, !clean, kafkaStorage?.committedPosition);
                if (clean && returned) history.keep(lease.sessionId);
                else history.discard(lease.sessionId);
            }
        }
    }

    async function claim(preferredSession?: string): Promise<string[]> {
        stats.claims++;
        const began = performance.now();
        // The single in-flight claim owns these locally free slots until it returns.
        const limit = Math.min(batchSize, options.maxSessions - sessions.size);
        const claimed = await leases.claimBatch(limit, [...sessions.keys()], preferredSession);
        if (stopped) {
            await Promise.all(claimed.map((lease) => leases.finish(lease, true)));
            return [];
        }
        const hints = new Map(claimed.map((lease) => [lease.sessionId, new SteerHints()]));
        const bootstrap = loadSteers(hints);
        for (const lease of claimed) {
            history.begin(lease.sessionId);
            const abort = new AbortController();
            const events = new EventEmitter();
            const steerHints = hints.get(lease.sessionId)!;
            const finished = drive(lease, abort, began, events, steerHints, bootstrap).catch((error) => options.onError?.(error)).finally(() => {
                sessions.delete(lease.sessionId);
                if (socket?.readyState === WebSocket.OPEN) socket.send("released:" + lease.sessionId);
                offer();
            });
            sessions.set(lease.sessionId, { epoch: lease.epoch, steerHints, abort, finished, events });
        }
        return claimed.map((lease) => lease.sessionId + "@" + lease.epoch);
    }

    function connect(): void {
        if (stopped) return;
        const connection = new WebSocket(options.schedulerUrl, { headers: { Authorization: "Bearer " + options.secret } });
        socket = connection;
        connection.on("open", () => {
            for (const [id, owner] of sessions) connection.send("owned:" + id + "@" + owner.epoch);
            history.advertise();
            repairSteers();
            offer();
        });
        connection.on("error", (error) => { if (!stopped) options.onError?.(error); });
        connection.on("message", (payload) => {
            const kind = payload.toString();
            if (stopped || connection !== socket) return;
            if (kind.startsWith("session:")) {
                sessions.get(kind.slice("session:".length))?.events.emit("progress");
                return;
            }
            if (kind === STEER_REFRESH_FRAME) {
                repairSteers();
                return;
            }
            if (kind.startsWith("steer:")) {
                const [sessionId, epoch, rawConversation] = kind.slice("steer:".length).split(":");
                const conversation = Number(rawConversation);
                const owner = sessions.get(sessionId);
                if (owner && owner.epoch === epoch && Number.isSafeInteger(conversation) && conversation > 0) {
                    owner.steerHints.mark(conversation as ConversationId);
                }
                return;
            }
            if (!offered || claiming || sessions.size >= options.maxSessions || (kind !== "wake" && !kind.startsWith("wake:"))) return;
            offered = false;
            const preferred = kind.startsWith("wake:") ? kind.slice("wake:".length) : undefined;
            claiming = claim(preferred).catch((error) => {
                options.onError?.(error);
                return [];
            }).then((ids) => {
                if (socket?.readyState === WebSocket.OPEN) socket.send("claimed:" + ids.join(","));
            }).finally(() => {
                claiming = undefined;
                offer();
            });
        });
        connection.on("close", () => {
            if (socket !== connection) return;
            socket = undefined;
            offered = false;
            if (!stopped) reconnect = setTimeout(connect, 500);
        });
    }

    const repairTimer = setInterval(repairSteers, cadenceMs);
    connect();
    return {
        stats,
        get activeSessions() { return sessions.size; },
        async stop(graceMs = 30_000): Promise<boolean> {
            stopped = true;
            clearTimeout(reconnect);
            clearInterval(repairTimer);
            socket?.terminate();
            const drained = Promise.all([claiming, repairing, ...[...sessions.values()].map((session) => session.finished)]);
            try {
                if (await within(drained, graceMs)) return true;
                for (const session of sessions.values()) session.abort.abort(new Error("Worker drain deadline reached"));
                return await within(drained, 2_000);
            } finally {
                await wake.close();
            }
        },
    };
}
