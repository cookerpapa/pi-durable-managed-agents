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
import { IdleHarnessCache } from "./idle-harness-cache.ts";
import { PlatformMailbox } from "./platform-mailbox.ts";
import { createPlatformMailDelivery } from "./platform-mail-delivery.ts";
import { PlatformTurns } from "./platform-turns.ts";
import { MAX_SESSION_CLAIM_BATCH, SessionLeaseLost, SessionLeases, type TurnClaim } from "./session-leases.ts";
import { SessionWakeNotifier, MAIL_REFRESH_FRAME } from "./session-wake-notifier.ts";
import { MailHints } from "./mail-hints.ts";
import { PostgresStorage } from "./storage.ts";
import { createSubagentExtension } from "./subagent.ts";

type WorkerOptions = {
    pool: Pool;
    schedulerUrl: string;
    secret: string;
    maxSessions: number;
    claimBatchSize?: number;
    leaseMs: number;
    cleanupTimeoutMs?: number;
    retireDrainMs?: number;
    historyCacheBytes?: number;
    kafka?: KafkaWriter;
    models: Models;
    agent: AgentChange;
    extensions?: readonly Extension[];
    onError?: (error: unknown) => void;
};

type OwnedSession = {
    epoch: string;
    mailHints: MailHints;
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
    const stats = { claims: 0, warmHarnessHits: 0, harnessOpens: 0, storageRefreshes: 0 };
    const cadenceMs = Math.max(1, Math.floor(options.leaseMs / 3));
    let socket: WebSocket | undefined;
    function notifyWarm(id: string, ttl: number) {
        if (socket?.readyState === WebSocket.OPEN) socket.send(ttl ? "warm:" + id + ":" + ttl : "cold:" + id);
    }
    const history = new EntryHistoryCache(options.historyCacheBytes, notifyWarm);
    const idleHarnesses = new IdleHarnessCache(notifyWarm, options.onError);
    let reconnect: ReturnType<typeof setTimeout> | undefined;
    let claiming: Promise<void> | undefined;
    let repairing: Promise<void> | undefined;
    let stopped = false;
    let offered = false;
    let retiring = false;
    let drainDeadline: NodeJS.Timeout | undefined;
    let finishRetirement!: () => void;
    const retired = new Promise<void>((resolve) => { finishRetirement = resolve; });

    function checkDrain(): void {
        if (!retiring) return;
        for (const session of sessions.values()) if (!session.abort.signal.aborted) return;
        clearTimeout(drainDeadline);
        finishRetirement();
    }

    function retire(): void {
        if (stopped || retiring) return;
        retiring = true;
        offered = false;
        if (socket?.readyState === WebSocket.OPEN) socket.send("draining");
        drainDeadline = setTimeout(() => {
            for (const session of sessions.values()) session.abort.abort(new Error("Worker retirement deadline reached"));
            finishRetirement();
        }, options.retireDrainMs ?? 60_000);
        checkDrain();
    }

    function offer(): void {
        if (stopped || retiring || offered || claiming || sessions.size >= options.maxSessions || socket?.readyState !== WebSocket.OPEN) return;
        offered = true;
        const connection = socket;
        const capacity = Math.min(batchSize, options.maxSessions - sessions.size);
        connection.send("ready:" + capacity, (error) => { if (error) connection.terminate(); });
    }

    async function loadMailHints(destinations: ReadonlyMap<string, MailHints>): Promise<void> {
        if (destinations.size === 0) return;
        for (const target of await mailbox.pendingMailTargets([...destinations.keys()])) {
            const hints = destinations.get(target.sessionId);
            hints?.mark(target.conversationId);
            const current = sessions.get(target.sessionId);
            if (current && current.mailHints === hints) current.events.emit("progress");
        }
    }

    function repairMailHints(): void {
        if (stopped || repairing || sessions.size === 0) return;
        // The snapshot holds the hint objects from these exact lease instances.
        const held = new Map([...sessions].map(([id, owner]) => [id, owner.mailHints]));
        repairing = loadMailHints(held).catch((error) => options.onError?.(error)).finally(() => {
            repairing = undefined;
        });
    }

    async function drive(
        lease: TurnClaim, abort: AbortController, claimedAt: number, events: EventEmitter,
        mailHints: MailHints, bootstrap: Promise<void>,
    ): Promise<void> {
        const context = withAbortSignal(abort.signal, BACKGROUND_CONTEXT);
        let harness: Harness | undefined;
        let registry: ReturnType<typeof createRegistry> | undefined;
        let observation: ReturnType<Harness["observeCommits"]> | undefined;
        let settled = false;
        let closingLease = false;
        let renewal: Promise<void> | undefined;
        let cleanupDeadline: NodeJS.Timeout | undefined;
        function watchCleanup() {
            if (retiring) checkDrain();
            if (stopped || cleanupDeadline) return;
            cleanupDeadline = setTimeout(() => {
                abort.abort();
                retire();
                options.onError?.(new Error("Session cleanup exceeded its deadline: " + lease.sessionId));
            }, options.cleanupTimeoutMs ?? 30_000);
        }
        abort.signal.addEventListener("abort", watchCleanup, { once: true });
        const loseLease = () => abort.abort(new SessionLeaseLost(lease.sessionId));
        const deadline = setTimeout(loseLease, Math.max(0, claimedAt + options.leaseMs - performance.now()));
        let deadlineTimer = deadline;
        let kafkaStorage: KafkaSessionStorage | undefined;
        const heartbeat = setInterval(() => {
            if (closingLease || abort.signal.aborted || renewal) return;
            const began = performance.now();
            const storage = kafkaStorage?.refreshDue && !stopped && !retiring ? kafkaStorage : undefined;
            const result = storage ? leases.renewWithProjection(lease) : leases.renew(lease);
            renewal = result.then((renewed) => {
                if (closingLease || abort.signal.aborted) return;
                if (!renewed) { loseLease(); return; }
                clearTimeout(deadlineTimer);
                deadlineTimer = setTimeout(loseLease, Math.max(0, began + options.leaseMs - performance.now()));
                if (storage && typeof renewed === "object" && !stopped && !retiring) {
                    void storage.refresh(renewed).then(changed => {
                        if (changed) stats.storageRefreshes++;
                    }).catch(error => options.onError?.(error));
                }
            }).catch((error) => {
                options.onError?.(error);
                loseLease();
            }).finally(() => { renewal = undefined; });
        }, cadenceMs);

        try {
            await bootstrap;
            if (options.kafka) {
                const cached = idleHarnesses.take(lease.sessionId);
                if (cached?.storage.rebind(lease, abort.signal)) {
                    ({ harness, registry, storage: kafkaStorage } = cached);
                    stats.warmHarnessHits++;
                } else {
                    if (cached) idleHarnesses.dispose(cached);
                    const { KafkaSessionStorage } = await import("./kafka-storage.ts");
                    kafkaStorage = await KafkaSessionStorage.open(options.pool, options.kafka, lease, abort.signal);
                }
            }
            const storage = kafkaStorage ?? await PostgresStorage.open(options.pool, lease.sessionId, lease, history);
            registry ??= createRegistry();
            const deliveryFailed = (error: unknown) => {
                if (abort.signal.aborted) return;
                abort.abort(error);
                if (!(error instanceof SessionLeaseLost)) options.onError?.(error);
            };
            registry.install(createSubagentExtension(storage, async (draft) => {
                abort.signal.throwIfAborted();
                const target = { sessionId: lease.sessionId, conversationId: draft.target };
                const message = await mailbox.accept(target, {
                    source: "agent", senderId: String(draft.sender), requestKey: draft.requestKey,
                    mode: draft.mode, content: draft.content,
                }, lease).catch(error => {
                    deliveryFailed(error);
                    throw error;
                });
                mailHints.mark(target.conversationId);
                events.emit("progress");
                return message.id;
            }));
            for (const extension of options.extensions ?? []) registry.install(extension);
            const delivery = createPlatformMailDelivery(mailbox, lease.sessionId, () => harness!, lease, mailHints,
                abort.signal, deliveryFailed, kafkaStorage?.beginReservedDelivery.bind(kafkaStorage), async conversationId => ({
                    ...await turns.settings({ sessionId: lease.sessionId, conversationId }),
                    cwd: lease.turn.workspace?.cwd ?? null,
                }));
            registry.install(delivery.extension);
            if (!harness) {
                harness = await Harness.open(storage, { models, registry, settings: { steeringMode: "all", followUpMode: "one-at-a-time", progress: { persistWithinMs: 0 } } }, context);
                stats.harnessOpens++;
            }
            const current = harness;
            let progress = 0;
            events.on("progress", () => { progress++; });
            observation = current.observeCommits({
                advance(publication) {
                    delivery.observe(publication);
                    if (publication.changes.some((change) => change.type === "task" && change.value.state.status === "terminal")) {
                        // The publishing task still counts as active until its invocation unwinds.
                        setImmediate(() => events.emit("progress"));
                    }
                },
                end(reason) {
                    if (abort.signal.aborted) return;
                    const error = "error" in reason ? reason.error : new Error("Session observer ended");
                    abort.abort(error);
                    options.onError?.(error);
                },
            });
            const prepare = async () => {
                await current.root(context, { agent: options.agent });
            };

            if ((await current.inspect(context)).tasks.length > 0) {
                await delivery.start(context, true);
            } else {
                while (!abort.signal.aborted) {
                    if (await delivery.start(context, false, prepare)) break;
                    if ((await current.inspect(context)).tasks.length > 0) break;
                    // Empty startup has no native Task transition to settle the Turn.
                    await kafkaStorage?.waitUntilProjected(abort.signal);
                    if (await turns.finishEmpty(lease, lease.turn.id)) {
                        settled = true;
                        break;
                    }
                }
            }

            if (!settled) harness.resume();
            while (!settled && !abort.signal.aborted) {
                const observed = progress;
                await delivery.deliverReserved(context);
                await delivery.deliverNotified(context);
                if (!harness.wake().active && (await harness.inspect(context)).tasks.length === 0) {
                    const state = await turns.leaseState(lease, lease.turn.id);
                    if (state !== "running") {
                        settled = state === "completed";
                        break;
                    }
                }
                if (observed === progress) await waitForProgress(events, abort.signal, cadenceMs);
            }
        } catch (error) {
            if (!abort.signal.aborted && !(error instanceof SessionLeaseLost)) options.onError?.(error);
        } finally {
            const completed = settled && !abort.signal.aborted;
            closingLease = true;
            clearInterval(heartbeat);
            clearTimeout(deadlineTimer);
            watchCleanup();
            if (!completed) abort.abort();
            observation?.detach();
            let released = false;
            try {
                let cached = false;
                try {
                    if (completed && !stopped && !retiring && harness && registry && kafkaStorage) {
                        const idle = await harness.inspect(context);
                        if (!idle.tasks.length && !idle.submissions.length && await kafkaStorage.park(lease) && !stopped && !retiring) {
                            cached = idleHarnesses.put(lease.sessionId, { harness, registry, storage: kafkaStorage });
                        }
                    }
                } finally {
                    if (completed && kafkaStorage) abort.abort();
                    if (!cached) await harness?.close(BACKGROUND_CONTEXT);
                    released = true;
                }
            } finally {
                try {
                    await renewal;
                    if (completed && released) {
                        if (!kafkaStorage) history.keep(lease.sessionId);
                    } else {
                        history.discard(lease.sessionId);
                        await leases.expire(lease);
                    }
                } finally {
                    clearTimeout(cleanupDeadline);
                    abort.signal.removeEventListener("abort", watchCleanup);
                }
            }
        }
    }

    async function claim(preferredSession?: string): Promise<string[]> {
        stats.claims++;
        const began = performance.now();
        // The single in-flight claim owns these locally free slots until it returns.
        const limit = Math.min(batchSize, options.maxSessions - sessions.size);
        const claimed = await leases.claimBatch(limit, [...sessions.keys()], preferredSession);
        if (stopped || retiring) {
            await Promise.all(claimed.map((lease) => leases.expire(lease)));
            return [];
        }
        const hints = new Map(claimed.map((lease) => [lease.sessionId, new MailHints()]));
        const bootstrap = loadMailHints(hints);
        for (const lease of claimed) {
            history.begin(lease.sessionId);
            const abort = new AbortController();
            const events = new EventEmitter();
            const mailHints = hints.get(lease.sessionId)!;
            const finished = drive(lease, abort, began, events, mailHints, bootstrap).catch((error) => options.onError?.(error)).finally(() => {
                sessions.delete(lease.sessionId);
                checkDrain();
                if (socket?.readyState === WebSocket.OPEN) socket.send("released:" + lease.sessionId);
                offer();
            });
            sessions.set(lease.sessionId, { epoch: lease.epoch, mailHints, abort, finished, events });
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
            idleHarnesses.advertise();
            repairMailHints();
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
            if (kind === MAIL_REFRESH_FRAME) {
                repairMailHints();
                return;
            }
            if (kind.startsWith("mail:")) {
                const [sessionId, epoch, rawConversation] = kind.slice("mail:".length).split(":");
                const conversation = Number(rawConversation);
                const owner = sessions.get(sessionId);
                if (owner && owner.epoch === epoch && Number.isSafeInteger(conversation) && conversation > 0) {
                    owner.mailHints.mark(conversation as ConversationId);
                    owner.events.emit("progress");
                }
                return;
            }
            if (retiring || !offered || claiming || sessions.size >= options.maxSessions || (kind !== "wake" && !kind.startsWith("wake:"))) return;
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

    const repairTimer = setInterval(repairMailHints, cadenceMs);
    connect();
    return {
        stats,
        retired,
        get retiring() { return retiring; },
        get activeSessions() { return sessions.size; },
        async stop(graceMs = 30_000): Promise<boolean> {
            stopped = true;
            clearTimeout(reconnect);
            clearInterval(repairTimer);
            socket?.terminate();
            const drained = Promise.all([idleHarnesses.close(), claiming, repairing,
                ...[...sessions.values()].map((session) => session.finished)]);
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
