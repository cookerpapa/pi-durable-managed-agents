import { EventEmitter, once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { BACKGROUND_CONTEXT, withAbortSignal } from "@earendil-works/chord/context";
import type { Models } from "@earendil-works/pi-ai/models";
import { createRegistry, defineExtension, hook, GenerationTask, LiveDoc, ROOT_CONVERSATION_ID, type Harness, type LiveState, type Wake, type AgentChange, type ConversationId, type Extension } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { WebSocket } from "ws";
import type { KafkaWriter } from "./kafka-writer.ts";
import { KafkaSessionStorage, REFRESH_GROWTH_BYTES } from "./kafka-storage.ts";
import { workspaceContext } from "./workspace-context.ts";
import { deferWorkspaceProgress } from "./sandbox-tools.ts";
import { openAgentHarness } from "./agent-harness.ts";
import { withCompleteToolCalls } from "./complete-tool-calls.ts";
import { EntryHistoryCache } from "./entry-history-cache.ts";
import { IdleHarnessCache } from "./idle-harness-cache.ts";
import { PlatformMailbox } from "./platform-mailbox.ts";
import { createPlatformMailDelivery } from "./platform-mail-delivery.ts";
import { PlatformTurns } from "./platform-turns.ts";
import { MAX_SESSION_CLAIM_BATCH, SessionLeaseLost, SessionLeases, type TurnClaim } from "./session-leases.ts";
import { chooseWaits, durableWait, loadSampler, waitResidency, WorkerCapacity, type PressureSlot, type Load } from "./worker-capacity.ts";
import { deliverReplies, SessionJobs, ShortToolWaits } from "./tool-replies.ts";
import { SessionWakeNotifier, MAIL_REFRESH_FRAME } from "./session-wake-notifier.ts";
import { WorkerRenewals } from "./worker-renewals.ts";
import { WorkerRegistration } from "./worker-registration.ts";
import { MailHints } from "./mail-hints.ts";
import { PostgresStorage } from "./storage.ts";
import { installMcp, type McpAccess } from "./mcp-tools.ts";
import { skillExtension, type SkillAccess } from "./skill-tool.ts";
import { agentControl } from "./agent-control.ts";
import { createSubagentExtension } from "./subagent.ts";
import { WorkerPreviews, type WorkerPreviewOptions } from "./worker-preview.ts";

type WorkerOptions = {
    pool: Pool;
    schedulerUrl: string;
    secret: string;
    maxSessions: number;
    initialCapacity?: number;
    waitResidencyMs?: number;
    memoryBudgetBytes?: number;
    claimBatchSize?: number;
    leaseMs: number;
    cleanupTimeoutMs?: number;
    retireDrainMs?: number;
    historyCacheBytes?: number;
    kafka?: KafkaWriter;
    live?: WorkerPreviewOptions;
    models: Models;
    usageProxy?: string;
    agent: AgentChange;
    extensions?: readonly Extension[];
    skills?: SkillAccess;
    mcp?: McpAccess;
    sessionExtensions?: (jobs: SessionJobs) => readonly Extension[];
    underMemoryPressure?: () => boolean;
    sampleLoad?: () => Load;
    memoryCheckMs?: number;
    viewGrowthLimitBytes?: number;
    onError?: (error: unknown) => void;
};

type OwnedSession = PressureSlot & {
    turnId: string;
    leaseId: string;
    expires: number;
    assignment?: TurnClaim["managed"];
    stop: boolean;
    reply: boolean;
    settlementHint?: boolean;
    deferProgress?: boolean;
    short?: ShortToolWaits;
    freezeMail?: () => void;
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
    const capacity = new WorkerCapacity(options.maxSessions, options.initialCapacity);
    if (options.memoryBudgetBytes !== undefined &&
        (!Number.isSafeInteger(options.memoryBudgetBytes) || options.memoryBudgetBytes < 1)) throw new Error("Invalid Worker memory budget");
    const residency = options.waitResidencyMs ?? 0;
    if (!Number.isSafeInteger(residency) || residency < 0) throw new Error("Invalid wait residency");
    const batchSize = options.claimBatchSize ?? 8;
    if (!Number.isSafeInteger(batchSize) || batchSize < 1 || batchSize > MAX_SESSION_CLAIM_BATCH) {
        throw new Error("Invalid Worker claim batch size");
    }
    if (!options.secret) throw new Error("The Worker socket requires a management secret");
    const growthLimit = options.viewGrowthLimitBytes ?? 32 * 1024 * 1024;
    if (!Number.isSafeInteger(growthLimit) || growthLimit < REFRESH_GROWTH_BYTES) throw new Error("View growth limit must be at least 8 MiB");
    const wake = new SessionWakeNotifier(options.pool.options, options.onError);
    const mailbox = new PlatformMailbox(options.pool, wake);
    const turns = new PlatformTurns(options.pool);
    const leases = new SessionLeases(options.pool, options.leaseMs, wake, options.kafka?.topic);
    const sessions = new Map<string, OwnedSession>();
    const stats = { claims: 0, warmHarnessHits: 0, harnessOpens: 0, storageRefreshes: 0, parks: 0, trimmed: 0,
        storagePauses: 0, storageWaiting: 0, refreshSkips: 0, refreshFailures: 0 };
    const cadenceMs = Math.max(1, Math.floor(options.leaseMs / 3));
    const renewals = new WorkerRenewals(options.maxSessions, cadenceMs);
    let socket: WebSocket | undefined;
    let registration: WorkerRegistration | undefined;
    const previews = options.live && new WorkerPreviews(options.live, (lease, port) => {
        if (socket?.readyState === WebSocket.OPEN) socket.send(`live:${lease}:${port}`);
    }, options.onError);
    function notifyWarm(id: string, ttl: number) {
        if (socket?.readyState === WebSocket.OPEN) socket.send(ttl ? "warm:" + id + ":" + ttl : "cold:" + id);
    }
    const history = new EntryHistoryCache(options.historyCacheBytes, notifyWarm);
    const idleHarnesses = new IdleHarnessCache(notifyWarm, options.onError);
    let reconnect: ReturnType<typeof setTimeout> | undefined;
    let claiming: Promise<void> | undefined;
    let repairing: Promise<void> | undefined;
    let stopped = false;
    let offered = 0;
    let reserved = 0;
    let retiring = false;
    const sampler = loadSampler(capacity.min < capacity.max && !options.sampleLoad, options.memoryBudgetBytes);
    function readLoad() {
        const load = options.sampleLoad?.() ?? sampler.read();
        return options.underMemoryPressure?.() ? { ...load, memory: 1 } : load;
    }
    capacity.observeMemory(readLoad().memory);
    const waiting = new Set<OwnedSession>();
    const interruptible = new Set<OwnedSession>();
    let reported = 0;
    let reclaiming = false;
    function reclaimable() {
        return waiting.size + (residency ? 0 : interruptible.size);
    }
    function reportWaits() {
        const count = !stopped && !retiring && !claiming && !reclaiming && capacity.canReclaim(sessions.size)
            ? Math.min(reclaimable(), batchSize) : 0;
        if (count !== reported && socket?.readyState === WebSocket.OPEN) {
            reported = count;
            socket.send("reclaimable:" + count);
        }
    }

    function requestReclaim(count: number, urgent = false) {
        const chosen = chooseWaits(urgent ? sessions.values() : waiting, count);
        if (urgent || !residency) {
            for (const owner of interruptible) {
                if (chosen.length >= count) break;
                if (!owner.reclaim && !owner.closing && !owner.stop) chosen.push(owner);
            }
        }
        return Promise.all(chosen.map(owner => new Promise<void>(resolve => {
            waiting.delete(owner);
            interruptible.delete(owner);
            owner.reclaim = resolve;
            owner.short?.interrupt();
            owner.events.emit("progress");
        })));
    }

    function canSend(sessionId: string, owner: OwnedSession) {
        return sessions.get(sessionId) === owner && !owner.stop && !owner.closing
            && !owner.abort.signal.aborted && performance.now() < owner.expires;
    }

    function stopWork(owner: OwnedSession) {
        waiting.delete(owner);
        interruptible.delete(owner);
        reportWaits();
        owner.stop = true;
        owner.freezeMail?.();
        owner.events.emit("progress");
    }

    // A warm Harness can be rebound. Look up the owner at notification time.
    function onWake(sessionId: string) {
        return (_wake: Wake) => sessions.get(sessionId)?.events.emit("progress");
    }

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
        offered = 0;
        if (socket?.readyState === WebSocket.OPEN) socket.send("draining");
        drainDeadline = setTimeout(() => {
            for (const session of sessions.values()) session.abort.abort(new Error("Worker retirement deadline reached"));
            finishRetirement();
        }, options.retireDrainMs ?? 60_000);
        void requestReclaim(sessions.size, true);
        checkDrain();
    }

    function offer(): void {
        if (stopped || retiring || socket?.readyState !== WebSocket.OPEN) return;
        const limit = capacity.available(sessions.size, batchSize);
        if (offered > limit) {
            offered = 0;
            socket.send("draining");
        }
        reportWaits();
        if (!limit || offered || claiming) return;
        offered = limit;
        const connection = socket;
        connection.send("ready:" + limit, (error) => { if (error) connection.terminate(); });
    }

    async function loadHints(destinations: ReadonlyMap<string, MailHints>): Promise<void> {
        if (destinations.size === 0) return;
        for (const item of await mailbox.pendingWork([...destinations.keys()])) {
            const owner = sessions.get(item.session_id);
            if (!owner || owner.mailHints !== destinations.get(item.session_id)) continue;
            if (item.stop_id !== null) {
                if (item.stop_id === owner.turnId) stopWork(owner);
                continue;
            }
            if (item.conversation_id !== null) owner.mailHints.mark(Number(item.conversation_id) as ConversationId);
            else owner.reply = true;
            owner.events.emit("progress");
        }
    }

    let repairAgain = false;
    function repairHints(): void {
        if (stopped || sessions.size === 0) return;
        if (repairing) { repairAgain = true; return; }
        repairAgain = false;
        // The snapshot holds the hint objects from these exact lease instances.
        const held = new Map([...sessions].map(([id, owner]) => [id, owner.mailHints]));
        repairing = loadHints(held).catch((error) => options.onError?.(error)).finally(() => {
            repairing = undefined;
            if (repairAgain) repairHints();
        });
    }

    async function drive(
        lease: TurnClaim, owner: OwnedSession, bootstrap: Promise<void>,
    ): Promise<void> {
        const {abort,events,mailHints}=owner;
        const context = withAbortSignal(abort.signal, BACKGROUND_CONTEXT);
        let harness: Harness | undefined;
        let registry: ReturnType<typeof createRegistry> | undefined;
        let observation: ReturnType<Harness["observeCommits"]> | undefined;
        let settled = false;
        let parked = false;
        let closingLease = false;
        let stopSettled = false;
        let renewal: Promise<number | void> | undefined;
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
        let deadlineTimer = setTimeout(loseLease, Math.max(0, owner.expires - performance.now()));
        let kafkaStorage: KafkaSessionStorage | undefined;
        let retryMs = 25;
        const untrack = renewals.track(owner.expires - options.leaseMs, () => {
            if (closingLease || abort.signal.aborted || renewal) return;
            const began = performance.now();
            const storage = kafkaStorage?.refreshDue ? kafkaStorage : undefined;
            if (began >= owner.expires) return loseLease();
            return renewal = leases.renewWorker(lease, !!storage).then((renewed) => {
                if (closingLease || abort.signal.aborted) return;
                if (!renewed || performance.now() >= owner.expires) return loseLease();
                if (renewed.busy) {
                    const wait = Math.min(retryMs, cadenceMs);
                    retryMs = Math.min(retryMs * 2, 500);
                    return wait;
                }
                retryMs = 25;
                if (renewed.stop && !owner.stop) stopWork(owner);
                clearTimeout(deadlineTimer);
                owner.expires = began + options.leaseMs;
                deadlineTimer = setTimeout(loseLease, Math.max(0, owner.expires - performance.now()));
                if (storage && renewed.projection) {
                    void storage.refresh(renewed.projection).then(changed => {
                        if (changed) stats.storageRefreshes++;
                        else stats.refreshSkips++;
                        if (changed || storage.pendingAllocation) events.emit("view");
                    }).catch(error => {
                        stats.refreshFailures++;
                        options.onError?.(error);
                    });
                }
            }).catch((error) => {
                options.onError?.(error);
                loseLease();
            }).finally(() => { renewal = undefined; });
        });
        abort.signal.addEventListener("abort", untrack, { once: true });
        const pause = (ms: number) => waitForProgress(events, abort.signal, ms);

        try {
            await bootstrap;
            if (performance.now() >= owner.expires) return loseLease();
            if (options.kafka) {
                const cached = idleHarnesses.take(lease.sessionId);
                if (cached?.storage.rebind(lease, abort.signal)) {
                    ({ harness, registry, storage: kafkaStorage } = cached);
                    stats.warmHarnessHits++;
                } else {
                    if (cached) idleHarnesses.dispose(cached);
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
            registry.install(workspaceContext(lease.turn.workspace));
            const refuse = (reason: "stopped" | "fenced") => {
                if (reason === "fenced") loseLease();
                else stopWork(owner);
            };
            registry.install(createSubagentExtension(storage, agentControl(options.pool, lease)));
            if (kafkaStorage) {
                const live = kafkaStorage;
                registry.install(defineExtension({
                    name: "pma-view-capacity",
                    hooks: [hook(GenerationTask, {
                        async beforeRequest(_request, _api, ctx): Promise<undefined> {
                            if (live.growthBytes < growthLimit || live.pendingAllocation) return;
                            const signal = ctx.abortSignal ? AbortSignal.any([ctx.abortSignal, abort.signal]) : abort.signal;
                            stats.storagePauses++;
                            stats.storageWaiting++;
                            try {
                                await once(events, "view", { signal });
                            } finally {
                                stats.storageWaiting--;
                            }
                        },
                    })],
                }));
            }
            if (options.sessionExtensions) {
                owner.short = new ShortToolWaits(active => {
                    if (active) {
                        waiting.delete(owner);
                        if (stopped || retiring || owner.reclaim) owner.short!.interrupt();
                        else if (!owner.stop && !owner.closing) interruptible.add(owner);
                    } else interruptible.delete(owner);
                    reportWaits();
                }, () => {
                    owner.reply = true;
                    events.emit("progress");
                });
            }
            const jobs = new SessionJobs(options.pool, lease, refuse, () => canSend(lease.sessionId, owner), owner.short);
            registry.install(jobs.extension());
            if (lease.managed && options.skills) registry.install(skillExtension(options.skills,lease,jobs));
            for (const extension of options.sessionExtensions?.(jobs) ?? []) registry.install(extension);
            for (const extension of options.extensions ?? []) registry.install(extension);
            const delivery = createPlatformMailDelivery(mailbox, lease.sessionId, () => harness!, lease, mailHints,
                abort.signal, deliveryFailed, kafkaStorage?.beginReservedDelivery.bind(kafkaStorage), async conversationId => ({
                    ...await turns.settings({ sessionId: lease.sessionId, conversationId }),
                    cwd: lease.turn.workspace?.cwd ?? null,
                }));
            owner.freezeMail = delivery.close;
            if (owner.stop) delivery.close();
            registry.install(delivery.extension);
            if (!harness) {
                const sessionId = lease.sessionId;
                const authorizedModels = withCompleteToolCalls(options.models, true, () => {
                    // Take a fresh grant per invocation, but never give its HTTP retries a different owner.
                    const live = sessions.get(sessionId);
                    if (!live) return;
                    return {
                        active: () => canSend(sessionId, live),
                        owner: options.usageProxy && live.assignment
                            ? { ...live.assignment, sessionId, proxy: options.usageProxy } : undefined,
                    };
                });
                harness = await openAgentHarness(storage, {
                    models: authorizedModels, registry, onWake: onWake(lease.sessionId),
                    settings: () => ({
                        steeringMode: "all", followUpMode: "one-at-a-time",
                        progress: { partialIntervalMs: 250, persistWithinMs: sessions.get(sessionId)?.deferProgress ? 100 : 0 },
                    }),
                }, context);
                stats.harnessOpens++;
            }
            const current = harness;
            const tasks = (await current.inspect(context)).tasks;
            const busy = tasks.length > 0;
            if (lease.managed && options.mcp)
                await installMcp(registry,current,context,busy,jobs,lease,options.mcp);
            const preview = previews?.attach(lease.sessionId, lease.leaseId, abort.signal,
                () => !owner.closing && performance.now() < owner.expires && sessions.get(lease.sessionId) === owner,
                busy ? await current.snapshot(LiveDoc, ROOT_CONVERSATION_ID, context) : undefined);
            let progress = 0;
            let committed = 0;
            events.on("progress", () => { progress++; });
            observation = current.observeCommits({
                advance(publication) {
                    committed++;
                    preview?.advance(publication);
                    delivery.observe(publication);
                    owner.short?.observe(publication);
                    for (const change of publication.changes) {
                        if (change.type === "document" && change.conversationId === ROOT_CONVERSATION_ID &&
                            change.record.kind === LiveDoc.definition.kind) {
                            owner.deferProgress = deferWorkspaceProgress(change.kind === "retire" ? undefined : change.value as LiveState);
                        }
                    }
                    if (publication.changes.some((change) => change.type === "task" && change.value.state.status === "terminal")) {
                        // The publishing task still counts as active until its invocation unwinds.
                        setImmediate(() => events.emit("progress"));
                    }
                },
                end(reason) {
                    if (owner.closing || abort.signal.aborted) return;
                    const error = "error" in reason ? reason.error : new Error("Session observer ended");
                    abort.abort(error);
                    options.onError?.(error);
                },
            });
            const prepare = async () => {
                await current.root(context, { agent: options.agent });
            };

            if (!owner.stop && busy) {
                await delivery.start(context, true);
            } else {
                while (!abort.signal.aborted && !owner.stop) {
                    if (await delivery.start(context, false, prepare)) break;
                    if ((await current.inspect(context)).tasks.length > 0) break;
                    if (lease.turn.continuedFrom && await delivery.continueRun(lease.turn.id, context)) break;
                    await kafkaStorage?.waitUntilProjected(abort.signal, pause);
                    if (await turns.finishEmpty(lease, lease.turn.id)) {
                        settled = true;
                        break;
                    }
                }
            }

            if (!settled && !owner.stop && !owner.reply) current.resume();
            let deadlineAt: number | undefined;
            let probeAt: number | undefined;
            let retryProbeMs = 100;
            while (!settled && !abort.signal.aborted) {
                const observed = progress;
                if (owner.stop) {
                    owner.wait = undefined;
                    delivery.close();
                    watchCleanup();
                    const pending = await current.inspect(context);
                    const ids = new Set([...pending.tasks.map(t=>t.record.conversationId), ...pending.submissions.map(s=>s.conversationId)]);
                    for (const t of pending.tasks) {
                        if (t.record.owner === undefined) await current.abortTask(t.record.id,context);
                    }
                    for (const id of ids) await (await current.conversation(id,context))?.abort(context,{background:true});
                    const drained = await current.inspect(context);
                    if (drained.tasks.length || drained.submissions.length || current.wake().active) {
                        if (observed === progress) await pause(100);
                        continue;
                    }
                    clearTimeout(cleanupDeadline);
                    cleanupDeadline = undefined;
                    await kafkaStorage?.waitUntilProjected(abort.signal, pause);
                    const state = await turns.leaseState(lease, lease.turn.id);
                    stopSettled = state === "completed" || (state === "running" && await turns.finishEmpty(lease, lease.turn.id));
                    break;
                }
                if (owner.reply) {
                    owner.reply = false;
                    await deliverReplies(options.pool,lease.sessionId,current,context,()=>owner.stop,owner.short);
                    if (!owner.stop) current.resume();
                }
                if (owner.stop) continue;
                if (deadlineAt !== undefined && deadlineAt <= Date.now()) current.resume();
                await delivery.deliverReserved(context);
                await delivery.deliverNotified(context);
                if (owner.stop) continue;
                const wakeState=current.wake();
                deadlineAt=wakeState.at;
                if (!wakeState.active) {
                    const view=await current.inspect(context);
                    const wakeNow=current.wake();
                    if (owner.stop || owner.reply || observed !== progress || wakeNow.active) continue;
                    if (view.tasks.length===0) {
                        owner.wait = undefined;
                        probeAt ??= performance.now() + retryProbeMs;
                        const remaining = probeAt - performance.now();
                        if (!owner.settlementHint && remaining > 0) {
                            await pause(remaining);
                            continue;
                        }
                        owner.settlementHint = false;
                        const state = await turns.leaseState(lease, lease.turn.id);
                        if (state !== "running") {
                            settled = state === "completed";
                            break;
                        }
                        retryProbeMs = Math.min(2_000, retryProbeMs * 2);
                        probeAt = performance.now() + retryProbeMs;
                        continue;
                    } else {
                        owner.wait=delivery.hasReservations ? undefined :
                            durableWait(view,wakeNow.at,owner.wait?.since ?? Date.now());
                        if (owner.wait && (owner.reclaim || stopped || retiring)) {
                            owner.closing=true;
                            delivery.close();
                            const before=committed;
                            watchCleanup();
                            await current.close(BACKGROUND_CONTEXT);
                            harness=undefined;
                            abort.signal.throwIfAborted();
                            if (committed !== before) break;
                            if (options.kafka) {
                                await options.kafka.publish({kind:"work_parked",sessionId:lease.sessionId,
                                    epoch:lease.epoch,leaseId:lease.leaseId,wakeAt:wakeNow.at});
                                parked=true;
                            } else {
                                parked=await turns.park(lease,wakeNow.at);
                            }
                            if (parked) stats.parks++;
                            break;
                        }
                    }
                } else {
                    owner.wait=undefined;
                    current.resume();
                }
                probeAt = undefined;
                retryProbeMs = 100;
                if (owner.reclaim && !owner.short?.parking) {
                    owner.reclaim();
                    owner.reclaim=undefined;
                }
                const now = Date.now();
                const hold = owner.wait ? waitResidency(owner.wait, residency, now) : 0;
                if (owner.wait && !hold) waiting.add(owner);
                else waiting.delete(owner);
                reportWaits();
                const ms = deadlineAt === undefined ? cadenceMs : Math.min(cadenceMs, Math.max(0, deadlineAt - now));
                if (observed === progress) await waitForProgress(events, abort.signal, hold ? Math.min(ms, hold) : ms);
            }
        } catch (error) {
            if (!abort.signal.aborted && !(error instanceof SessionLeaseLost)) options.onError?.(error);
        } finally {
            owner.closing=true;
            waiting.delete(owner);
            interruptible.delete(owner);
            owner.wait=undefined;
            reportWaits();
            const completed = settled && !abort.signal.aborted;
            closingLease = true;
            untrack();
            abort.signal.removeEventListener("abort", untrack);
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
                        if (!parked && !stopSettled) await leases.expire(lease);
                    }
                } finally {
                    clearTimeout(cleanupDeadline);
                    abort.signal.removeEventListener("abort", watchCleanup);
                }
            }
        }
    }

    async function claim(limit: number, preferredSession?: string): Promise<void> {
        stats.claims++;
        const began = performance.now();
        // The single in-flight claim owns these locally free slots until it returns.
        reserved = limit;
        const claimed = await leases.claimBatch(limit, [...sessions.keys()], preferredSession);
        reserved = 0;
        if (stopped || retiring) {
            await Promise.all(claimed.map((lease) => leases.expire(lease)));
            return;
        }
        if (!claimed.length) { void registration?.claim([]); return; }
        const hints = new Map(claimed.map((lease) => [lease.sessionId, new MailHints()]));
        const registered = registration?.claim(claimed) ?? Promise.resolve();
        const bootstrap = registered.then(() => loadHints(hints));
        for (const lease of claimed) {
            history.begin(lease.sessionId);
            const abort = new AbortController();
            const events = new EventEmitter();
            const mailHints = hints.get(lease.sessionId)!;
            const owner: OwnedSession = {
                epoch:lease.epoch,turnId:lease.turn.id,leaseId:lease.leaseId,stop:!!lease.turn.stopRequested,reply:false,
                expires: began + options.leaseMs, assignment: lease.managed,
                mailHints,abort,events,finished:Promise.resolve(),
            };
            sessions.set(lease.sessionId, owner);
            owner.finished = drive(lease, owner, bootstrap).catch((error) => options.onError?.(error)).finally(() => {
                sessions.delete(lease.sessionId);
                owner.reclaim?.();
                checkDrain();
                if (socket?.readyState === WebSocket.OPEN) socket.send("released:" + lease.sessionId);
                offer();
            });
        }
    }

    function connect(): void {
        if (stopped) return;
        const connection = new WebSocket(options.schedulerUrl, { headers: { Authorization: "Bearer " + options.secret } });
        socket = connection;
        const routes = new WorkerRegistration(connection, Math.min(cadenceMs, 550), repairHints);
        registration = routes;
        connection.on("open", () => {
            if (stopped || connection !== socket) return;
            void routes.reconnect([...sessions].map(([sessionId, owner]) => ({ sessionId, epoch: owner.epoch })));
            previews?.announce();
            history.advertise();
            idleHarnesses.advertise();
            offer();
        });
        connection.on("error", (error) => { if (!stopped) options.onError?.(error); });
        connection.on("message", (payload) => {
            const kind = payload.toString();
            if (stopped || connection !== socket) return;
            if (kind.startsWith("registered:")) {
                routes.confirm(Number(kind.slice("registered:".length)));
                return;
            }
            if (kind.startsWith("stop:")) {
                const [,id,turn] = kind.split(":");
                const owner=sessions.get(id);
                if (owner?.turnId===turn) stopWork(owner);
                return;
            }
            if (kind.startsWith("reply:")) {
                const [,id,epoch]=kind.split(":");
                const owner=sessions.get(id);
                if(owner?.epoch===epoch) {owner.reply=true;owner.events.emit("progress");}
                return;
            }
            if (kind.startsWith("reclaim:")) {
                const count=Number(kind.slice(8));
                if (!Number.isSafeInteger(count)||count<1||count>MAX_SESSION_CLAIM_BATCH||reclaiming) return;
                reported=0;
                reclaiming=true;
                const needed = capacity.canReclaim(sessions.size) && !claiming ? count : 0;
                void requestReclaim(needed).finally(()=>{
                    reclaiming=false;
                    if (connection.readyState===WebSocket.OPEN) connection.send("reclaimed");
                    offer();
                });
                return;
            }
            if (kind.startsWith("session:")) {
                const owner = sessions.get(kind.slice("session:".length));
                if (owner) {
                    owner.settlementHint = true;
                    owner.events.emit("progress");
                }
                return;
            }
            if (kind === MAIL_REFRESH_FRAME) {
                repairHints();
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
            if (retiring || !offered || claiming || (kind !== "wake" && !kind.startsWith("wake:"))) return;
            const limit = capacity.available(sessions.size, offered);
            if (!limit) return offer();
            offered = 0;
            const preferred = kind.startsWith("wake:") ? kind.slice("wake:".length) : undefined;
            claiming = claim(limit, preferred).catch((error) => {
                options.onError?.(error);
                void registration?.claim([]);
            }).finally(() => {
                reserved = 0;
                claiming = undefined;
                offer();
            });
        });
        connection.on("close", () => {
            routes.close();
            if (socket !== connection) return;
            registration = undefined;
            socket = undefined;
            reported = 0;
            offered = 0;
            if (!stopped) reconnect = setTimeout(connect, 500);
        });
    }

    let trimming = false;
    const checkCapacity = setInterval(() => {
        if (stopped || retiring) return;
        capacity.sample(sessions.size + reserved, batchSize, readLoad());
        offer();
        if (trimming || !capacity.trimIdle) return;
        const discarded = history.trimIdle() + idleHarnesses.size;
        stats.trimmed += discarded;
        if (!discarded && !capacity.blocked) return;
        trimming = true;
        const release = discarded ? idleHarnesses.close() : requestReclaim(1, true);
        reportWaits();
        void release.finally(() => { trimming = false; });
    }, options.memoryCheckMs ?? 1000);
    const repairTimer = setInterval(repairHints, cadenceMs);
    connect();
    return {
        stats,
        retired,
        get retiring() { return retiring; },
        get reclaimableSlots() { return reclaimable(); },
        get targetCapacity() { return capacity.target; },
        get reservedSlots() { return reserved; },
        get memoryLimited() { return capacity.blocked; },
        get activeSessions() { return sessions.size; },
        async stop(graceMs = 30_000): Promise<boolean> {
            stopped = true;
            clearTimeout(reconnect);
            clearInterval(checkCapacity);
            sampler.close();
            clearInterval(repairTimer);
            for (const owner of sessions.values()) {
                owner.short?.interrupt();
                owner.events.emit("progress");
            }
            socket?.terminate();
            previews?.close();
            const drained = Promise.all([idleHarnesses.close(), claiming, repairing,
                ...[...sessions.values()].map((session) => session.finished)]);
            try {
                if (await within(drained, graceMs)) return true;
                for (const session of sessions.values()) session.abort.abort(new Error("Worker drain deadline reached"));
                return await within(drained, 2_000);
            } finally {
                renewals.close();
                await wake.close();
            }
        },
    };
}
