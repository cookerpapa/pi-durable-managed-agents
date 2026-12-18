// Record only identities and outcomes, never prompts, arguments, output or images.
export function toolTrace(writes) {
    const events = [];
    for (const { type, value: v } of writes) {
        if (type === "task" && v.kind === "pi.tool") {
            const { status, outcome } = v.state;
            if (status === "pending" || status === "terminal") {
                events.push({
                    phase: status, task: v.id, callId: v.input.callId, assistant: v.input.assistant,
                    outcome: outcome?.status, result: outcome?.result?.entryId,
                });
            }
        } else if (type === "submission" && v.status === "unanswered" && v.reason === "aborted") {
            events.push({ phase: "interrupted" });
        } else if (type === "entry" && v.kind === "pi.assistant") {
            const message = v.model?.[0];
            if (message?.stopReason === "aborted") events.push({ phase: "interrupted" });
            for (const part of message?.content ?? []) {
                if (part.type === "toolCall") {
                    events.push({ phase: "call", callId: part.id, assistant: v.id, name: part.name });
                }
            }
        } else if (type === "entry" && v.kind === "pi.tool-result") {
            const message = v.model?.[0];
            events.push({
                phase: "result", callId: message?.toolCallId, name: message?.toolName,
                result: v.id, failed: message?.isError,
            });
        }
    }
    return events.length ? events : undefined;
}

const platformTools = new Set(["subagent", "send_message", "schedule"]);

// Pi can complete normally with an error result when the dispatch gate refuses
// the command. Observe that branch directly without reading result text.
export function observeWorkspace(jobs, write) {
    return {
        async workspace(api, context, timeout, command, channel) {
            let sid, allowed, sent = false, refused = false;
            const result = await jobs.workspace(api, context, timeout, command, {
                async take(lease, signal, ms, canSend) {
                    sid = lease.sessionId;
                    allowed = canSend;
                    const ticket = await channel.take(lease, signal, ms, canSend);
                    refused = ticket === "stopped";
                    return ticket;
                },
                async send(route, request) {
                    sent = true;
                    const response = await channel.send(route, request);
                    refused = response.decision === "stopped";
                    return response;
                },
            });
            if (result.isError && (refused || (!sent && allowed && !allowed()))) {
                write("dispatchStopped", { sid, task: api.taskId, callId: api.callId, stage: sent ? "admission" : "local" });
            }
            return result;
        },
    };
}

function requireMatch(ok, detail) {
    if (!ok) throw Error("Tool trace mismatch: " + detail);
}

export function auditTools({ model, guest, publish, post, claim, dispatchStopped = [] }) {
    const calls = new Map();
    const proposals = new Map();
    const tasks = new Set();
    const resultIds = new Set();
    const interruptions = [];
    const stops = post.filter((e) => e.kind === "stop" && e.status === "requested");
    const counts = { proposed: 0, beforeTask: 0, accepted: 0, platform: 0, beforeGuest: 0, refused: 0, guest: 0, results: 0 };
    const id = (sid, callId) => sid + "/" + callId;
    for (const r of model) {
        for (const proposal of r.calls) {
            const key = id(r.sid, proposal.callId);
            requireMatch(proposal.callId && !calls.has(key), "missing or repeated model call ID");
            requireMatch(!proposals.has(proposal.key), "repeated simulator key");
            const record = { proposal, request: r };
            proposals.set(proposal.key, record);
            calls.set(key, record);
            counts.proposed++;
        }
    }
    for (const g of guest) {
        const record = proposals.get(g.key);
        requireMatch(record && !record.guest && record.proposal.name === g.name, "orphan or repeated Guest call");
        record.guest = true;
        counts.guest++;
    }
    for (const e of dispatchStopped) {
        const record = calls.get(id(e.sid, e.callId));
        requireMatch(record && !record.refusal && !record.guest, "unexpected dispatch refusal");
        record.refusal = e;
    }
    for (const e of publish) {
        if (e.state?.includes("pi.tool/pending") || e.state?.includes("pi.tool/terminal")) {
            for (const phase of ["pending", "terminal"]) {
                requireMatch(e.state.filter((label) => label === "pi.tool/" + phase).length ===
                    e.tools?.filter((row) => row.phase === phase).length, "untraced " + phase + " Task");
            }
        }
        if (!e.tools) continue;
        for (const row of e.tools) {
            if (row.phase === "interrupted") {
                interruptions.push(e);
                continue;
            }
            const record = calls.get(id(e.sid, row.callId));
            requireMatch(["call", "pending", "terminal", "result"].includes(row.phase), "unrecognized phase");
            requireMatch(record && !record[row.phase], "orphan or repeated " + row.phase);
            record[row.phase] = { ...row, p: e.p, o: e.o };
        }
    }

    // Same Session and claimed Turn, including a parked Turn that changed Workers.
    // A nearby HTTP request alone is insufficient evidence of cancellation.
    function stopped(request, beforeTask = false) {
        const owner = (time) => claim.findLast((e) => e.sid === request.sid && e.t <= time)?.turn;
        const turn = owner(request.from);
        if (!turn) return false;
        const stop = stops.find((e) => e.sid === request.sid && e.turn === turn && request.from <= e.t);
        if (!stop) return false;
        if (beforeTask) {
            if (request.calls.some((c) => calls.get(id(request.sid, c.callId)).call)) return false;
            if (model.some((e) => e.sid === request.sid && !e.compact &&
                e.from > request.from && owner(e.from) === turn)) return false;
        }
        return interruptions.some((e) => e.sid === request.sid && e.t >= stop.from && e.t >= request.from && owner(e.from) === turn);
    }

    for (const { proposal, request, guest: started, call, pending, terminal, result, refusal } of calls.values()) {
        const { name, key } = proposal;
        const ref = name + " #" + key;
        if (!call && !pending && !terminal && !result && !started && !refusal) {
            requireMatch(stopped(request, true), "proposal disappeared before adoption " + ref);
            counts.beforeTask++;
            continue;
        }
        requireMatch(call && call.name === name && pending && terminal && result, "incomplete lifecycle " + ref);
        requireMatch(Number.isSafeInteger(pending.task) && pending.task === terminal.task &&
            Number.isSafeInteger(call.assistant) && pending.assistant === call.assistant &&
            terminal.assistant === call.assistant, "wrong Task or assistant Entry " + ref);
        requireMatch(Number.isSafeInteger(result.result) && terminal.result === result.result &&
            result.name === name && terminal.p === result.p && terminal.o === result.o,
            "wrong or separately committed result " + ref);
        requireMatch(call.p === pending.p && pending.p === terminal.p &&
            call.o <= pending.o && pending.o <= terminal.o, "out of order " + ref);
        const taskKey = id(request.sid, pending.task), resultKey = id(request.sid, result.result);
        requireMatch(!tasks.has(taskKey) && !resultIds.has(resultKey), "reused Task or result Entry " + ref);
        tasks.add(taskKey);
        resultIds.add(resultKey);
        counts.accepted++;
        counts.results++;
        if (platformTools.has(name)) {
            requireMatch(!started && !refusal, "platform command reached workspace " + ref);
            counts.platform++;
        } else if (!started) {
            if (refusal) {
                requireMatch(refusal.task === pending.task && ["local", "admission"].includes(refusal.stage), "wrong refusal " + ref);
                counts.refused++;
            }
            requireMatch((terminal.outcome === "aborted" || (terminal.outcome === "completed" && refusal)) &&
                result.failed === true && stopped(request),
                "missing Guest execution " + ref);
            counts.beforeGuest++;
        }
    }
    return counts;
}
