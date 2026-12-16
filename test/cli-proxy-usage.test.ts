import { randomUUID as uuid } from "node:crypto";
import { once } from "node:events";
import { spawn } from "node:child_process";
import { copyFile, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import kafka, { KafkaJS, type Message } from "@confluentinc/kafka-javascript";
import { expect, it } from "vitest";
import { gatewayArguments } from "../src/model-gateway.ts";

const brokers = process.env.PMA_TEST_KAFKA_BROKERS;
const binary = process.env.PMA_TEST_CPA_BINARY;
const port = (server: ReturnType<typeof createServer>) => (server.address() as AddressInfo).port;

it.skipIf(!brokers || !binary)("runs the official gateway with synthetic credentials, upstream retries and Kafka", async () => {
    const dir = await mkdtemp(join(tmpdir(), "pma-usage-"));
    const topic = "pma-usage-" + uuid();
    const admin = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers!.split(",") } }).admin();
    const downstream = uuid(), upstream = uuid(), canary = uuid(), model = "gpt-6-luna";
    const identity = { sessionId: uuid(), tenant_id: uuid(), assigned_user_id: uuid() };
    let tries = 0, exposed = false;
    const stub = createServer(async (req, res) => {
        let text = "";
        for await (const chunk of req) text += chunk;
        exposed ||= req.headers["x-pma-request"] !== undefined ||
            Object.values(identity).some(value => text.includes(value));
        if (++tries === 1) {
            res.writeHead(503, { "Content-Type": "application/json", "Retry-After": "1" });
            return res.end(JSON.stringify({ error: { type: "server_error", message: canary } }));
        }
        const response = { id: "resp_" + tries, object: "response", status: "completed", model, output: [],
            usage: { input_tokens: 100, output_tokens: 10, total_tokens: 110,
                input_tokens_details: { cached_tokens: 30 }, output_tokens_details: { reasoning_tokens: 4 } } };
        res.writeHead(200, { "Content-Type": "text/event-stream" });
        res.end("event: response.completed\ndata: " + JSON.stringify({ type: "response.completed", response }) + "\n\n");
    });
    const consumer = new kafka.KafkaConsumer({ "metadata.broker.list": brokers!, "group.id": topic, "enable.auto.commit": false });
    let child: ReturnType<typeof spawn> | undefined;
    let created = false;
    try {
        await admin.connect();
        await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 3,
            configEntries: [{ name: "min.insync.replicas", value: "2" }] }] });
        created = true;
        stub.listen(0, "127.0.0.1");
        await once(stub, "listening");
        const reserve = createServer().listen(0, "127.0.0.1");
        await once(reserve, "listening");
        const chosen = port(reserve);
        reserve.close();
        const proxy = "http://127.0.0.1:" + chosen + "/v1";
        const plugins = join(dir, "plugins");
        await mkdir(join(plugins, "linux/amd64"), { recursive: true });
        await mkdir(join(dir, "auth"));
        await copyFile("gateway/pmausage.so", join(plugins, "linux/amd64/pmausage.so"));
        const config = join(dir, "config.yaml");
        await writeFile(config, JSON.stringify({
            "config-version": 8,
            server: { host: "127.0.0.1", port: chosen, "server-id": uuid(), "kv-store": { disabled: true } },
            management: { "disable-control-panel": true, "disable-auto-update-panel": true },
            access: { "api-keys": [downstream] }, oauth: { "auth-dir": join(dir, "auth") },
            routing: { retry: { "request-retry": 1, "max-retry-interval": 2 } },
            plugins: { enabled: true, dir: plugins, configs: { pmausage: { enabled: true } } },
            "api-keys": { codex: [{ name: "mock", "base-url": "http://127.0.0.1:" + port(stub), "proxy-url": "direct",
                models: [{ name: model }], keys: [{ "api-key": upstream }] }] },
        }), { mode: 0o600 });
        child = spawn(resolve(binary!), ["-config", config, "-local-model"], {
            cwd: dir, stdio: "ignore", env: { HOME: dir, TMPDIR: dir, NO_PROXY: "*", PATH: process.env.PATH,
                LD_LIBRARY_PATH: process.env.LD_LIBRARY_PATH, PMA_KAFKA_BROKERS: brokers, PMA_USAGE_TOPIC: topic },
        });
        const headers = { Authorization: "Bearer " + downstream, "Content-Type": "application/json" };
        await expect.poll(async () => {
            const res = await fetch(proxy + "/models", { headers }).catch(() => null);
            return res?.ok && (await res.text()).includes(model);
        }, { timeout: 10000 }).toBe(true);
        const sender = gatewayArguments({ active: () => true, owner: { ...identity, proxy } }, "streamSimple", [null, null, {}])[2] as { fetch: typeof fetch };
        const result = await sender.fetch(proxy + "/responses", { method: "POST", headers, signal: AbortSignal.timeout(9000),
            body: JSON.stringify({ model, stream: true, input: [{ role: "user", content: canary }] }) });
        expect(result.status).toBe(200);
        await result.text();
        expect(tries).toBe(2);
        expect(exposed).toBe(false);
        await new Promise<void>((yes, no) => consumer.connect(undefined, e => e ? no(e) : yes()));
        consumer.assign([{ topic, partition: 0, offset: 0 }]);
        consumer.setDefaultConsumeTimeout(150);
        const messages: Message[] = [];
        for (let i = 0; i < 40 && messages.length < 2; i++) {
            messages.push(...await new Promise<Message[]>((yes, no) => consumer.consume(5, (e, m) => e ? no(e) : yes(m))));
            if (messages.length < 2) await delay(20);
        }
        expect(messages).toHaveLength(2);
        const attempts = messages.map(m => {
            const raw = m.value!.toString();
            expect([canary, downstream, upstream].some(x => raw.includes(x))).toBe(false);
            const event = JSON.parse(raw);
            expect(event).toMatchObject({ version: 1, type: "model.attempt", purpose: "generation", session_id: identity.sessionId,
                tenant_id: identity.tenant_id, user_id: identity.assigned_user_id, request_id: m.key!.toString() });
            return event;
        });
        expect(attempts[0].request_id).toBe(attempts[1].request_id);
        expect(attempts[0].execution_id).not.toBe(attempts[1].execution_id);
        expect(attempts.find(x => x.outcome === "failed")?.usage).toBeNull();
        expect(attempts.find(x => x.outcome === "succeeded")?.usage).toMatchObject({ total: 110, cached: 30, reasoning: 4 });
    } finally {
        if (child?.pid && child.exitCode === null && child.signalCode === null) {
            const closed = once(child, "exit");
            child.kill();
            await closed;
        }
        stub.closeAllConnections();
        stub.close();
        if (consumer.isConnected()) await new Promise<void>(done => consumer.disconnect(() => done()));
        if (created) await admin.deleteTopics({ topics: [topic] });
        await admin.disconnect();
        await rm(dir, { recursive: true, force: true });
    }
}, 40000);
