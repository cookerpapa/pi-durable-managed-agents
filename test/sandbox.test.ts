import { describe, expect, it } from "vitest";
import { once } from "node:events";
import { randomUUID as id } from "node:crypto";
import { mkdir, mkdtemp, rename, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Pool } from "pg";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { connectKafkaWriter } from "../src/kafka-writer.ts";
import { runKafkaProjector } from "../src/kafka-projector.ts";
import { createModels } from "@earendil-works/pi-ai/models";
import type { CompactionResult, LiveState, TaskId } from "@earendil-works/pi-durable";
import {
    fauxProvider,
    fauxAssistantMessage as msg,
    fauxToolCall as call,
} from "@earendil-works/pi-ai/providers/faux";
import { migratePostgres, startSessionWorker, startWakeScheduler } from "../src/index.ts";
import { createAccountServer } from "../src/account-api.ts";
import { provisionUser } from "../src/authentication.ts";
import { boxliteProvider } from "../src/boxlite.ts";
import { WorkspaceStorage } from "../src/workspace-storage.ts";
import { deferWorkspaceProgress, sandboxTools } from "../src/sandbox-tools.ts";
import { sandboxClient, startSandboxService } from "../src/sandbox-service.ts";

it("only defers progress during a pure workspace tool round", () => {
    const slot = (name: string) => ({ name, callId: id(), status: "pending" as const });
    const tools = ["bash", "read", "edit", "write"].map(slot);
    expect(deferWorkspaceProgress({ tools })).toBe(true);
    const immediate: (LiveState | undefined)[] = [
        undefined, {}, { tools: [] }, { tools: [...tools, slot("subagent")] },
        { tools: [{ ...slot("bash"), unoffered: true }] },
        { tools, generation: { attempt: 1 } },
        { tools, compactions: [{ taskId: 3 as TaskId<CompactionResult>, trigger: "threshold", blocking: false, attempt: 1 }] },
        { tools, nestedTools: [{ ...slot("bash"), parentCallId: id(), parentTaskId: 3 as TaskId, taskId: 4 as TaskId, arguments: {} }] },
    ];
    for (const live of immediate) expect(deferWorkspaceProgress(live)).toBe(false);
});

it("does not recreate a lost volume or adopt a replacement under the same workspace name", async () => {
    const root = await mkdtemp(join(tmpdir(), "volumes-"));
    const storage = new WorkspaceStorage({ poolId: id(), root });
    const w = id();
    try {
        await expect(storage.check()).rejects.toThrow();
        await storage.initialize();
        const v = await storage.volume(w, null);
        expect(await storage.volume(w, null)).toEqual(v);
        await rename(v.path, join(root, "original-data"));
        await mkdir(v.path);
        await expect(storage.volume(w, v.receipt)).rejects.toThrow("identity");
        await rename(join(root, w), join(root, "old"));
        await expect(storage.volume(w, v.receipt)).rejects.toThrow();
        const other = await storage.volume(w, null);
        await expect(storage.destroy(w, v.receipt)).rejects.toThrow();
        expect(await storage.volume(w, other.receipt)).toEqual(other);
    } finally {
        await rm(root, { recursive: true, force: true });
    }
});

const base = process.env.PMA_TEST_DATABASE_URL;
const image = process.env.PMA_TEST_BOXLITE_IMAGE;
describe.skipIf(!base || !image)("real managed sandbox", () => {
    it("schedules a managed Session and reopens the same volume on a replacement VM", async () => {
        const name = "vm_" + id().replaceAll("-", "");
        const admin = new Pool({ connectionString: base });
        await admin.query("CREATE DATABASE " + name);
        const url = new URL(base!);
        url.pathname = "/" + name;
        const pool = new Pool({ connectionString: url.href });
        const dir = await mkdtemp(join(process.env.PMA_TEST_VOLUME_PARENT ?? tmpdir(), "sandbox-"));
        const poolId = id(),
            origin = "https://app.example",
            secret = id();
        const settings = {
            pool,
            origin,
            secret,
            defaults: { agent: { model: { provider: "lab", modelId: "faux-1" } } },
        };
        const api = createAccountServer(settings);
        const cleanup: Array<() => Promise<unknown>> = [];
        const errors: unknown[] = [];
        try {
            await migratePostgres(pool);
            await migratePostgres(pool);
            const creds = { username: "grace", password: id() };
            await provisionUser(settings, creds);
            api.server.listen(0, "127.0.0.1");
            await once(api.server, "listening");
            const port = (api.server.address() as { port: number }).port;
            let cookie = "";
            async function http(path: string, body?: object) {
                const response = await fetch("http://127.0.0.1:" + port + "/v1/" + path, {
                    method: body ? "POST" : "GET",
                    headers: { origin, cookie, "content-type": "application/json" },
                    body: body ? JSON.stringify(body) : undefined,
                });
                expect(response.ok, path + " " + response.status).toBe(true);
                return response;
            }
            cookie = (await http("auth/login", creds)).headers.get("set-cookie")!.split(";")[0];
            const tenant = (await (await http("me")).json()).spaces[0].tenantId;
            const prefix = "tenants/" + tenant + "/";
            const workspace = (await (await http(prefix + "workspaces", { name: "Repo" })).json()).workspaceId;
            const sessionId = id();
            const ceph = process.env.PMA_TEST_CEPH_ROOT;
            const storage = new WorkspaceStorage(
                ceph
                    ? {
                          poolId: process.env.PMA_TEST_CEPH_POOL!,
                          root: ceph,
                          ceph: {
                              filesystem: process.env.PMA_TEST_CEPH_FS!,
                              group: process.env.PMA_TEST_CEPH_GROUP!,
                          },
                      }
                    : { poolId, root: dir },
            );
            if (!ceph) await storage.initialize();
            const provider = await boxliteProvider({
                home: join(dir, "runtime"),
                image: image!,
                cpus: 1,
                memoryMib: 512,
            });
            let service = await startSandboxService({
                pool,
                secret,
                backend: "test",
                storage,
                provider,
                onError: (m) => errors.push(m),
            });
            cleanup.push(() => service.close());
            let transport = sandboxClient("http://127.0.0.1:" + service.port, secret);
            const bad = sandboxClient("http://127.0.0.1:" + service.port, id());
            await expect(bad.submit({} as never)).rejects.toThrow("unavailable");
            const brokers = process.env.PMA_TEST_KAFKA_BROKERS;
            const topic = brokers ? "vm-" + id() : undefined;
            let kafka;
            if (brokers && topic) {
                const admin = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin();
                await admin.connect();
                await admin.createTopics({
                    topics: [
                        {
                            topic,
                            numPartitions: 3,
                            replicationFactor: 3,
                            configEntries: [{ name: "min.insync.replicas", value: "2" }],
                        },
                    ],
                });
                cleanup.push(async () => {
                    await admin.deleteTopics({ topics: [topic] });
                    await admin.disconnect();
                });
                const writer = await connectKafkaWriter(brokers, topic);
                kafka = writer;
                cleanup.push(() => writer.disconnect());
                const cancel = new AbortController();
                const projecting = runKafkaProjector({
                    pool,
                    brokers,
                    topic,
                    signal: cancel.signal,
                    onError: (e) => errors.push(e),
                });
                cleanup.push(async () => {
                    cancel.abort();
                    await projecting;
                });
            }
            const scheduler = await startWakeScheduler({ databaseUrl: url.href, secret, kafkaTopic: topic });
            cleanup.push(() => scheduler.close());
            const models = createModels();
            const faux = fauxProvider({ api: "lab-api", provider: "lab", tokensPerSecond: 999999 });
            models.setProvider(faux.provider);
            const worker = startSessionWorker({
                pool,
                models,
                kafka,
                secret,
                agent: settings.defaults.agent,
                maxSessions: 2,
                leaseMs: 30000,
                schedulerUrl: "ws://127.0.0.1:" + scheduler.port + "/worker",
                sessionExtensions: (jobs) => [sandboxTools(jobs, transport)],
                onError: (e) => errors.push(e),
            });
            cleanup.push(() => worker.stop(2000));
            const send = (content: string, first = false) =>
                http(prefix + "sessions" + (first ? "" : "/" + sessionId + "/messages"), {
                    content,
                    mode: "steer",
                    requestKey: id(),
                    ...(first ? { sessionId, workspaceId: workspace } : {}),
                });
            const completed = async () =>
                (await pool.query("select id from pma_platform.turns where state='completed'")).rowCount;
            const allocation = async () =>
                (await pool.query("select * from pma_platform.workspace_allocations")).rows[0];
            faux.setResponses([msg("hello")]);
            await send("hi", true);
            await expect.poll(completed, { timeout: 8000 }).toBe(1);
            expect(await allocation()).toBeUndefined();
            const use = (tool: string, args: Record<string, string | number>) =>
                msg(call(tool, args), { stopReason: "toolUse" });
            let history = "";
            faux.setResponses([
                use("bash", {
                    command: `node -e 'console.error("hidden-first-line\\n" + "log\\n".repeat(2300) + "failure-on-last-line")'; exit 23`,
                }),
                use("write", { path: "app.js", content: "console.log(2+2)" }),
                use("edit", { path: "app.js", oldText: "2+2", newText: "3+4" }),
                use("bash", { command: "node app.js; echo temp > /tmp/pma-test; echo ran-tests" }),
                use("read", { path: "app.js" }),
                use("bash", {
                    command: `python3 - <<'PY'
import json, pathlib, sqlite3, ssl, sysconfig
assert sysconfig.get_paths()["stdlib"]
assert ssl.OPENSSL_VERSION
db = sqlite3.connect(":memory:")
value = db.execute("SELECT 6 * 7").fetchone()[0]
pathlib.Path("value.json").write_text(json.dumps(value))
print("python-ready", value)
PY`,
                }),
                use("bash", { command: "printf '\\211PNG\\r\\n\\032\\n\\000\\000\\000\\015IHDR' > broken.png" }),
                use("read", { path: "broken.png" }),
                use("edit", { path: "app.js", oldText: "missing", newText: "wrong" }),
                use("bash", { command: "echo stderr-marker >&2; exit 17" }),
                use("bash", {
                    command: `node -e 'process.stdout.write("hidden-prefix" + "x".repeat(1048576) + "界" + "z".repeat(32760) + "-final")'`,
                }),
                use("bash", {
                    command: `node -e 'require("fs").writeFileSync("long.txt", "skip-this-line\\n" + "r".repeat(32767) + "界hidden-suffix")'`,
                }),
                use("read", { path: "long.txt", offset: 2 }),
                use("bash", { command: "echo before-sleep; sleep 6", timeout: 1 }),
                ({ messages }) => {
                    history = JSON.stringify(messages.filter((m) => m.role === "toolResult"));
                    return msg("built");
                },
            ]);
            await send("build");
            await expect.poll(completed, { timeout: 20000 }).toBe(2);
            expect(history).toContain("ran-tests");
            expect(history).toContain("python-ready 42");
            expect(history).toContain("Unable to decode image");
            expect(history).toContain("7\\n");
            expect(history).toContain("console.log(3+4)");
            expect(history).toContain("match exactly once");
            expect(history).toContain("stderr-marker");
            expect(history).toContain("Exit 17");
            expect(history).not.toContain("hidden-first-line");
            expect(history).toContain("failure-on-last-line");
            expect(history).toContain("Exit 23");
            expect(history).toMatch(/\[Sandbox [a-f0-9]{12}\] Environment activated/);
            expect(history).not.toContain("hidden-prefix");
            expect(history).toContain("z".repeat(32760) + "-final\\n[Output truncated]");
            expect(history).not.toContain("skip-this-line");
            expect(history).toContain("r".repeat(32767) + "\\n[Output truncated]");
            expect(history).not.toContain("hidden-suffix");
            expect(history).not.toContain("\uFFFD");
            expect(history).toContain("before-sleep");
            expect(history).toContain("Command timed out");
            expect(history).toContain('"isError":true');
            const x = await allocation();
            expect(x.phase).toBe("ready");
            expect((await pool.query("select * from pma_platform.sandbox_turn_uses")).rowCount).toBe(1);
            const endpoint = prefix + "sessions/" + sessionId;
            const choose = (workspaceId: string, cwd = "/workspace") =>
                http(endpoint + "/workspace", { workspaceId, cwd });
            const workspaceSections = async () =>
                (
                    await pool.query(
                        "SELECT record::json #>> '{model,0,sections,workspace}' AS section FROM pi_durable.entries " +
                            "WHERE session_id=$1 AND record::json #>> '{model,0,sections,workspace}' IS NOT NULL ORDER BY id",
                        [sessionId],
                    )
                ).rows.map((row) => row.section);
            // Pure chat and repeated tool rounds kept one description of this workspace.
            expect(await workspaceSections()).toEqual([expect.stringContaining(workspace)]);
            const reap = async () => {
                await pool.query(
                    "update pma_platform.sandbox_turn_uses set release_at=now()-interval '1 second' where release_at is not null",
                );
                await service.manager.sweep();
                await expect.poll(allocation, { timeout: 5000 }).toBeUndefined();
            };
            await reap();
            if (ceph && process.env.PMA_TEST_CEPH_SECOND) {
                await service.close();
                const nextVolume = new WorkspaceStorage({
                    root: process.env.PMA_TEST_CEPH_SECOND,
                    poolId: storage.poolId,
                    ceph: {
                        filesystem: process.env.PMA_TEST_CEPH_FS!,
                        group: process.env.PMA_TEST_CEPH_GROUP!,
                    },
                });
                const nextHost = await boxliteProvider({
                    home: join(dir, "runtime-b"),
                    image: image!,
                    cpus: 1,
                    memoryMib: 512,
                });
                service = await startSandboxService({
                    pool,
                    secret,
                    backend: "second",
                    storage: nextVolume,
                    provider: nextHost,
                    onError: (m) => errors.push(m),
                });
                transport = sandboxClient("http://127.0.0.1:" + service.port, secret);
            }
            faux.setResponses([
                use("bash", {
                    command: `test ! -e /tmp/pma-test && test "$(node app.js)" = 7 &&
                        python3 -c 'import json; assert json.load(open("value.json")) == 42' && echo preserved`,
                }),
                ({ messages }) => {
                    history = JSON.stringify(messages.filter((m) => m.role === "toolResult"));
                    return msg("verified");
                },
            ]);
            await send("check");
            await expect.poll(completed, { timeout: 16000 }).toBe(3);
            expect(history).toContain("preserved");
            expect(new Set(history.match(/\[Sandbox [a-f0-9]{12}\]/g)).size).toBe(2);
            expect((await allocation()).instance_id).not.toBe(x.instance_id);
            if (ceph && process.env.PMA_TEST_CEPH_SECOND)
                expect((await allocation()).backend_id).toBe("second");
            const missing = "/workspace/gone";
            await choose(workspace, missing);
            let extra = 0;
            const unexpectedlyContinued = () => {
                extra++;
                return msg("Unexpected additional model turn");
            };
            faux.setResponses([use("bash", { command: "echo should-not-run" }), unexpectedlyContinued]);
            await send("enter missing folder");
            await expect.poll(completed, { timeout: 8000 }).toBe(4);
            const transcript = await (await http(endpoint + "/messages")).json();
            expect(transcript.entries.at(-1)).toMatchObject({
                type: "toolResult",
                failed: true,
                unavailableDirectory: { workspaceId: workspace, cwd: missing },
            });
            expect(extra).toBe(0);
            // Another call in the same reply has no terminate control.
            faux.setResponses([
                msg([call("read", { path: "app.js" }), call("edit", {})], { stopReason: "toolUse" }),
                unexpectedlyContinued,
            ]);
            await send("parallel");
            await expect.poll(completed, { timeout: 8000 }).toBe(5);
            expect(extra).toBe(0);
            await choose(workspace);
            faux.setResponses([
                use("bash", { command: "echo 'Working directory unavailable:'; exit 1" }),
                msg("ordinary failure"),
            ]);
            await send("retry in root");
            await expect.poll(completed, { timeout: 8000 }).toBe(6);
            expect((await (await http(endpoint + "/messages")).json()).entries.at(-1)).toMatchObject({
                outcome: "complete",
            });
            await reap();

            const [other] = await (await http(prefix + "workspaces")).json();
            expect(other.workspaceId).not.toBe(workspace);
            await choose(other.workspaceId);
            let modelInput = "";
            faux.setResponses([
                ({ messages }) => {
                    modelInput = JSON.stringify(messages.filter((m) => m.role === "system").at(-1));
                    return msg("new workspace");
                },
            ]);
            await send("same path on another volume");
            await expect.poll(completed, { timeout: 8000 }).toBe(7);
            expect(modelInput).toContain(other.workspaceId);
            expect(modelInput).toContain("/workspace");
            expect(modelInput).not.toContain(workspace);
            expect(await workspaceSections()).toEqual([
                expect.stringContaining(workspace),
                expect.stringContaining(missing),
                expect.stringContaining(workspace),
                expect.stringContaining(other.workspaceId),
            ]);
            expect(await allocation()).toBeUndefined();
            const deleting = Date.now();
            let destroyed: number | undefined;
            const remove = service.manager.options.storage.destroy.bind(service.manager.options.storage);
            service.manager.options.storage.destroy = async (w, r) => {
                await remove(w, r);
                destroyed = Date.now();
            };
            await http(prefix + "workspaces/" + workspace + "/delete", {});
            await service.manager.sweep();
            await expect
                .poll(
                    async () =>
                        (
                            await pool.query(
                                "SELECT storage_pool_id FROM pma_platform.workspaces WHERE workspace_id=$1",
                                [workspace],
                            )
                        ).rows[0].storage_pool_id,
                    { timeout: 35000 },
                )
                .toBeNull();
            expect(destroyed).toBeDefined();
            if (ceph)
                console.log(
                    "Ceph removal and PG confirmation (ms)",
                    destroyed! - deleting,
                    Date.now() - deleting,
                );
            expect(errors).toEqual([]);
        } finally {
            for (const fn of cleanup.reverse()) await fn();
            await api.close();
            await pool.end();
            await admin.query("DROP DATABASE " + name);
            await admin.end();
            await rm(dir, { recursive: true, force: true });
        }
    }, 100000);
});
