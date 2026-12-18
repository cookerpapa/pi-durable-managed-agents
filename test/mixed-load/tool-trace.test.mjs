import { expect, it } from "vitest";
import { SessionJobs } from "../../src/tool-replies.ts";
import { auditTools, observeWorkspace, toolTrace } from "./tool-trace.mjs";

function fixture(names = ["read"]) {
    const sid = "S", turn = "T";
    const calls = names.map((name, i) => ({ key: i, callId: "call-" + i, name }));
    const request = { sid, from: 10, done: 30, calls };
    const records = calls.map(({ callId, name }, i) => {
        const common = { callId, task: 10 + i, assistant: 9 };
        return [
            { phase: "call", callId, assistant: 9, name },
            { phase: "pending", ...common },
            { phase: "terminal", ...common, result: 30 + i, outcome: "completed" },
            { phase: "result", callId, result: 30 + i, name, failed: false },
        ];
    });
    const batch = (o, tools) => ({ sid, t: 30 + o, from: 29 + o, p: 1, o, tools });
    const started = batch(1, records.flatMap((items) => items.slice(0, 2)));
    const finished = records.map((items, i) => batch(2 + i, items.slice(2)));
    return {
        model: [request], guest: calls.filter((c) => c.name !== "subagent"),
        claim: [{ sid, t: 2, turn }], publish: [started, ...finished], post: [],
        stop() {
            this.post.push({ sid, kind: "stop", status: "requested", from: 28, t: 33, turn });
            this.publish.push(batch(6, [{ phase: "interrupted" }]));
        },
    };
}

it("traces the native identities without storing prompts, arguments or result bodies", () => {
    const task = { kind: "pi.tool", id: 4, input: { callId: "id", assistant: 3 }, state: { status: "pending" } };
    const tracked = toolTrace([
        { type: "entry", value: { id: 3, kind: "pi.assistant", model: [{ content: [
            { type: "text", text: "secret" }, { type: "toolCall", id: "id", name: "read", arguments: "secret" },
        ] }] } },
        { type: "task", value: task },
        { type: "entry", value: { id: 5, kind: "pi.tool-result", model: [
            { toolCallId: "id", toolName: "read", isError: false, content: "secret" },
        ] } },
        { type: "task", value: { ...task, state: { status: "terminal", outcome: { status: "completed", result: { entryId: 5 } } } } },
    ]);
    expect(JSON.stringify(tracked)).not.toContain("secret");
    expect(tracked.map((e) => e.phase)).toEqual(["call", "pending", "result", "terminal"]);
    expect(tracked[3]).toMatchObject({ task: 4, callId: "id", assistant: 3, result: 5 });
});

it("matches concurrent calls and platform tools independent of trace file order", () => {
    const f = fixture(["read", "read", "subagent"]);
    f.publish.reverse();
    f.guest.reverse();
    expect(auditTools(f)).toEqual({ proposed: 3, beforeTask: 0, accepted: 3, platform: 1, beforeGuest: 0, refused: 0, guest: 2, results: 3 });
});

it("requires a matching Stop and interrupted run for a final proposal without a Task", () => {
    const f = fixture();
    f.publish = [];
    f.guest = [];
    f.stop();
    expect(auditTools(f).beforeTask).toBe(1);
    f.post[0].turn = "another";
    expect(() => auditTools(f)).toThrow(/disappeared/);
    f.post[0].turn = "T";
    f.model.push({ sid: "S", from: 31, calls: [] });
    expect(() => auditTools(f)).toThrow(/disappeared/);
    f.model.pop();
    f.publish = [];
    expect(() => auditTools(f)).toThrow(/disappeared/);
});

it("requires an aborted Task with an error result before excusing a missing Guest", () => {
    const f = fixture(["bash", "read"]);
    f.guest.pop();
    f.stop();
    const [terminal, result] = f.publish[2].tools;
    expect(() => auditTools(f)).toThrow(/missing Guest/);
    result.failed = true;
    expect(() => auditTools(f)).toThrow(/missing Guest/);
    terminal.outcome = "aborted";
    expect(auditTools(f)).toMatchObject({ accepted: 2, results: 2, beforeGuest: 1, guest: 1 });
    f.publish[2].tools.pop();
    expect(() => auditTools(f)).toThrow(/incomplete/);
});

it("rejects crossed results even when the totals still match", () => {
    const f = fixture(["read", "read"]);
    const [, a, b] = f.publish;
    [a.tools[1].result, b.tools[1].result] = [b.tools[1].result, a.tools[1].result];
    expect(() => auditTools(f)).toThrow(/wrong or separately committed/);
});

it("does not excuse a partially lost parallel proposal or an incomplete trace", () => {
    const f = fixture(["read", "read"]);
    f.guest.pop();
    f.publish.pop();
    f.publish[0].tools = f.publish[0].tools.slice(0, 2);
    f.stop();
    expect(() => auditTools(f)).toThrow(/disappeared/);
    f.publish[0].state = ["pi.tool/pending", "pi.tool/pending"];
    expect(() => auditTools(f)).toThrow(/untraced/);
});

it("rejects duplicate Guest dispatch, duplicate model IDs and wrong Session or Task", () => {
    const f = fixture();
    f.guest.push(f.guest[0]);
    expect(() => auditTools(f)).toThrow(/repeated Guest/);
    f.guest.pop();
    f.model.push(f.model[0]);
    expect(() => auditTools(f)).toThrow(/model call ID/);
    f.model.pop();
    f.publish[0].sid = "B";
    expect(() => auditTools(f)).toThrow(/orphan/);
    f.publish[0].sid = "S";
    f.publish[1].tools[0].task += 1;
    expect(() => auditTools(f)).toThrow(/wrong Task/);
});

it.each(["local", "admission"])("checks the %s refusal against the completed Task", async (stage) => {
    const f = fixture(["edit"]);
    f.guest = [];
    f.stop();
    f.publish[1].tools[1].failed = true;
    let active = true, sent = 0;
    const lease = { sessionId: "S", leaseId: "L", epoch: "1" };
    const jobs = new SessionJobs({}, lease, () => { active = false; }, () => active);
    const api = {
        taskId: 10, callId: "call-0", now: () => 100,
        async memo(_key, value, context) {
            if (!context) return undefined;
            if (stage === "local") active = false;
            return value;
        },
    };
    const dispatchStopped = [];
    const tracked = observeWorkspace(jobs, (type, e) => dispatchStopped.push({ type, ...e }));
    const channel = {
        take: () => ({ id: "op" }),
        send() { sent++; return { decision: "stopped" }; },
    };
    const reply = await tracked.workspace(api, {}, 1000, { name: "edit", arguments: {} }, channel);
    expect(reply.isError).toBe(true);
    expect(sent).toBe(stage === "local" ? 0 : 1);
    expect(dispatchStopped).toEqual([{ type: "dispatchStopped", task: 10, sid: "S", callId: "call-0", stage }]);
    expect(auditTools({ ...f, dispatchStopped })).toMatchObject({ beforeGuest: 1, refused: 1 });
    dispatchStopped[0].task++;
    expect(() => auditTools({ ...f, dispatchStopped })).toThrow(/wrong refusal/);
    dispatchStopped[0].task--;
    f.post = [];
    expect(() => auditTools({ ...f, dispatchStopped })).toThrow(/missing Guest/);
});
