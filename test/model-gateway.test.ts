import { randomUUID } from "node:crypto";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { expect, it, vi } from "vitest";
import { withCompleteToolCalls } from "../src/complete-tool-calls.ts";
import { gatewayArguments } from "../src/model-gateway.ts";
import { context } from "./fixtures/harness.ts";

const owner = () => ({
    proxy: "https://proxy.test/v1/", sessionId: randomUUID(), tenant_id: randomUUID(), assigned_user_id: randomUUID(),
});

it("tags physical HTTP sends independently without modifying Pi headers or following redirects", async () => {
    const who = owner();
    const received: string[][] = [];
    const send: typeof fetch = async (_, init) => {
        expect(init?.redirect).toBe("error");
        const headers = new Headers(init?.headers);
        expect(headers.get("authorization")).toBe("test");
        received.push(headers.get("x-pma-request")!.split(" "));
        return new Response();
    };
    const headers = new Headers({ authorization: "test", "x-pma-request": "discard" });
    const original = { fetch: send };
    const tagged = gatewayArguments({ active: () => true, owner: who }, "streamSimple", [null, null, original])[2] as typeof original;
    await tagged.fetch(who.proxy + "responses", { headers });
    await tagged.fetch(new Request(who.proxy + "responses", { headers }));
    expect(received[0][0]).not.toBe(received[1][0]);
    for (const [request, ...scope] of received) {
        expect(request).toMatch(/^[a-f0-9-]{36}$/);
        expect(scope).toEqual([who.sessionId, who.tenant_id, who.assigned_user_id, "generation"]);
    }
    expect(headers.get("x-pma-request")).toBe("discard");
    expect(original.fetch).toBe(send);
    expect(() => tagged.fetch("https://elsewhere.test/v1/responses")).toThrow("destination");
    expect(() => tagged.fetch(who.proxy + "models")).toThrow("destination");
    expect(received).toHaveLength(2);
});

it("rechecks the local lease on SDK retries even with usage tagging disabled", async () => {
    const send = vi.fn(async () => new Response());
    let live = true;
    const opts = gatewayArguments({ active: () => live }, "completeSimple", [null, null, { fetch: send }])[2] as { fetch: typeof fetch };
    await opts.fetch("https://proxy.test/v1/responses");
    live = false;
    expect(() => opts.fetch("https://proxy.test/v1/responses")).toThrow("grant ended");
    expect(send).toHaveBeenCalledTimes(1);
});

it("uses the current grant for generation and compaction through the pinned Pi models port", async () => {
    const base = createModels();
    const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
    base.setProvider(faux.provider);
    const grants = [owner(), owner(), owner()];
    const received: string[][] = [];
    const send = vi.spyOn(globalThis, "fetch").mockImplementation(async (_, init) => {
        received.push(new Headers(init?.headers).get("x-pma-request")!.split(" "));
        return new Response();
    });
    const methods = new Proxy(base, {
        get(t, key) {
            const fn = Reflect.get(t, key, t);
            if (key === "streamSimple" || key === "completeSimple") return (...args: unknown[]) => {
                const opts = args[2] as { fetch: typeof fetch };
                void opts.fetch("https://proxy.test/v1/responses");
                return Reflect.apply(fn, t, args);
            };
            return typeof fn === "function" ? fn.bind(t) : fn;
        },
    });
    let i = 0;
    const models = withCompleteToolCalls(methods, true, () => i < grants.length ? { active: () => true, owner: grants[i++] } : undefined);
    faux.setResponses(["First answer", "Second answer", "Summary"].map(text => fauxAssistantMessage(text)));
    const harness = await Harness.open(await openNodeSqliteStorage(":memory:"), {
        models, registry: createRegistry(), settings: { compaction: { enabled: false, keepRecentTokens: 50 } },
    }, context);
    try {
        const model = faux.getModel();
        const root = await harness.root(context, { agent: { model: { provider: model.provider, modelId: model.id } } });
        for (const text of ["Synthetic ".repeat(160), "Follow up ".repeat(45)]) {
            const ticket = await root.submit({ type: "input", content: text }, context);
            await ticket.wait(context);
            await root.waitForIdle(context);
        }
        await harness.waitForTask(await root.compact("summarize", context), context);
        expect(received.map(x => x.slice(1))).toEqual(grants.map((g, n) =>
            [g.sessionId, g.tenant_id, g.assigned_user_id, n === 2 ? "compaction" : "generation"]));
        const denied = await models.completeSimple(model, { messages: [] });
        expect(denied.stopReason).toBe("aborted");
        expect(send).toHaveBeenCalledTimes(3);
    } finally {
        send.mockRestore();
        await harness.close(context);
    }
});
