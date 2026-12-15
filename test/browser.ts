import assert from "node:assert/strict";
import { randomUUID as uuid } from "node:crypto";
import { once } from "node:events";
import { createServer, type AddressInfo } from "node:net";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { chromium, type Page } from "playwright-core";
import { Pool } from "pg";
import { createModels } from "@earendil-works/pi-ai/models";
import {
    fauxAssistantMessage as answer,
    fauxToolCall as tool,
    fauxProvider,
} from "@earendil-works/pi-ai/providers/faux";
import { createAccountServer } from "../src/account-api.ts";
import { startWakeScheduler, startSessionWorker, migratePostgres } from "../src/index.ts";
import { startFencePublisher } from "../src/fence-publisher.ts";
import { connectKafkaWriter } from "../src/kafka-writer.ts";
import type { TranscriptEntry } from "../src/transcript.ts";
import { maxSessionRecordBytes } from "../src/session-log.ts";
import { runKafkaProjector } from "../src/kafka-projector.ts";

import { boxliteProvider } from "../src/boxlite.ts";
import { WorkspaceStorage } from "../src/workspace-storage.ts";
import { getCurrentTools } from "@earendil-works/pi-ai/utils/transcript";
import { exampleMcp } from "./fixtures/mcp.ts";
import { mcpCatalog, skillCatalog } from "../src/catalog-client.ts";
import { sandboxTools } from "../src/sandbox-tools.ts";
import { sandboxClient, startSandboxService } from "../src/sandbox-service.ts";

const base = process.env.PMA_TEST_DATABASE_URL;
if (!base) throw Error("Set PMA_TEST_DATABASE_URL to a disposable database");
const admin = new Pool({ connectionString: base });
const db = "browser_" + uuid().replaceAll("-", "");
await admin.query("CREATE DATABASE " + db);
const url = new URL(base);
url.pathname = "/" + db;
const databaseUrl = url.href;
const pool = new Pool({ connectionString: databaseUrl });
const brokers = process.env.PMA_TEST_KAFKA_BROKERS;
const topic = "browser-" + uuid();
const errors: unknown[] = [];
const onError = (e: unknown) => {
    errors.push(e);
    console.error(e);
};
const stop = new AbortController();
const cleanup: (() => Promise<unknown>)[] = [];
let page: Page | undefined;
const screenshots = process.env.PMA_SCREENSHOTS;
async function shot(name: string) {
    if (screenshots) await page!.screenshot({ path: screenshots + "/" + name + ".png" });
}
try {
    await migratePostgres(pool);
    const secret = uuid(),
        liveSecret = uuid();
    if (brokers) {
        const { KafkaJS } = await import("@confluentinc/kafka-javascript");
        const client = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin();
        await client.connect();
        await client.createTopics({
            topics: [
                {
                    topic,
                    numPartitions: 3,
                    replicationFactor: 3,
                    configEntries: [
                        { name: "min.insync.replicas", value: "2" },
                        { name: "max.message.bytes", value: String(maxSessionRecordBytes) },
                        { name: "retention.ms", value: "-1" },
                    ],
                },
            ],
        });
        cleanup.push(async () => {
            await client.deleteTopics({ topics: [topic] });
            await client.disconnect();
        });
        const projector = runKafkaProjector({ pool, topic, brokers, signal: stop.signal, onError });
        cleanup.push(() => {
            stop.abort();
            return projector;
        });
        const writer = await connectKafkaWriter(brokers, topic);
        const fences = startFencePublisher({ pool, kafka: writer, refreshMs: 100, onError });
        cleanup.push(async () => {
            await fences.close();
            await writer.disconnect();
        });
    }
    const scheduler = await startWakeScheduler({
        databaseUrl,
        secret,
        liveSecret,
        kafkaTopic: brokers ? topic : undefined,
    });
    cleanup.push(() => scheduler.close());
    const schedulerUrl = "ws://127.0.0.1:" + scheduler.port + "/worker";
    const model = { provider: "web-test", modelId: "faux-1" };
    const reserve = createServer().listen(0, "127.0.0.1");
    await once(reserve, "listening");
    const port = (reserve.address() as AddressInfo).port;
    const origin = "http://127.0.0.1:" + port;
    const image = process.env.PMA_TEST_BOXLITE_IMAGE;
    const mcpToken=uuid(), mcpCalls:string[]=[];
    async function sandbox(image: string) {
        const root = await mkdtemp(join(tmpdir(), "web-guest-"));
        const key = uuid(),
            fileSecret = uuid();
        const fileLocks = join(root, "locks");
        await mkdir(fileLocks, { mode: 0o700 });
        const storage = new WorkspaceStorage({ poolId: uuid(), root });
        await storage.initialize();
        const provider = await boxliteProvider({ home: join(root, "runtime"), image, cpus: 1, memoryMib: 512 });
        const service = await startSandboxService({
            pool,
            secret: key,
            fileSecret,
            fileLocks,
            backend: "browser",
            mcp: {key:Buffer.from(uuid().replaceAll("-","")),remote:exampleMcp(mcpToken,async name=>{
                mcpCalls.push(name);
                return "Created #42";
            })},
            storage,
            provider,
            onError,
        });
        cleanup.push(async () => {
            try {
                await pool.query(
                    "UPDATE pma_platform.sandbox_turn_uses SET release_at=now()-interval '1 second' WHERE release_at IS NOT NULL",
                );
                await service.manager.sweep();
            } finally {
                await service.close();
            }
            assert.equal((await pool.query("SELECT FROM pma_platform.workspace_allocations")).rowCount, 0);
            await rm(root, { recursive: true });
        });
        const url = "http://127.0.0.1:" + service.port;
        return { submit: sandboxClient(url, key), mcp:mcpCatalog(url,key), catalog: skillCatalog(url,key), files: { url, secret: fileSecret } };
    }
    const transport = image ? await sandbox(image) : undefined;
    const api = createAccountServer({
        files: transport?.files,
        mcpEnabled: !!transport,
        pool,
        origin,
        allowRegistration: true,
        secret: uuid(),
        defaults: {
            agent: { model },
            models: [
                { id: model.modelId, name: "GPT-6 Luna", thinkingLevels: ["off"] },
                { id: "faux-2", name: "GPT-6.3 Astra", thinkingLevels: ["low", "medium", "high"] },
            ],
        },
        live: { secret: liveSecret, schedulerUrl },
    });
    await new Promise((resolve) => reserve.close(resolve));
    api.server.listen(port, "127.0.0.1");
    await once(api.server, "listening");
    cleanup.push(() => api.close());
    const browser = await chromium.launch({ executablePath: process.env.PMA_CHROMIUM || "/usr/bin/chromium" });
    cleanup.push(() => browser.close());
    page = await browser.newPage({ viewport: { width: 1440, height: 940 } });
    const p = page;
    p.setDefaultTimeout(10000);
    p.on("pageerror", onError);
    const button = (name: string) => p.getByRole("button", { name, exact: true });
    const input = p.getByRole("textbox", { name: "消息", exact: true });
    const send = async (text: string, key = "Enter") => {
        await input.fill(text);
        await input.press(key);
    };
    const visible = (selector: string) => p.locator(selector).first().waitFor({ state: "visible" });
    await p.goto(origin);
    await button("创建账号").click();
    await p.locator("input[name=username]").fill("rayn_test");
    await p.locator("input[name=password]").fill(uuid());
    await button("注册并登录").click();
    await p.getByTitle("选择工作区").click();
    await p.locator("dialog select").selectOption("");
    await p.getByLabel("工作区名称").fill("pi-durable");
    await button("保存").click();
    await p.locator("header .location").filter({ hasText: "pi-durable" }).waitFor();
    await send("待撤回的第一封");
    await visible(".queueText");
    await send("第二封", "Alt+Enter");
    await p.locator(".queued").nth(1).waitFor();
    await p.locator(".queued").nth(1).getByTitle("上移").click();
    await p.locator(".queued").first().filter({ hasText: "第二封" }).waitFor();
    await p.locator(".queued").first().getByTitle("撤回到输入框").click();
    await p.waitForFunction(() => document.querySelector("textarea")?.value === "第二封");
    await input.fill("");
    await button("停止").click();
    await p.waitForFunction(() => document.querySelector("textarea")?.value === "待撤回的第一封");
    await p.locator(".new").click();
    await visible(".welcome");
    console.log("Browser login, workspace, queued mail and Stop passed");

    async function upload(name: string, value: string | Buffer) {
        await button("上传").waitFor();
        await p.waitForFunction(() => !!document.querySelector("dialog .primary:enabled"));
        await p.locator('dialog input[type="file"]').setInputFiles({
            name,
            mimeType: Buffer.isBuffer(value) ? "image/png" : "text/plain",
            buffer: Buffer.from(value),
        });
        await p.locator(".file-row").filter({ hasText: name }).waitFor();
    }
    if (transport) {
        const count = async () => (await pool.query("SELECT FROM pma_platform.turns")).rowCount;
        const before = await count();
        await input.fill("分析这个文件");
        await p.getByTitle("工作区文件", { exact: true }).click();
        await upload("hello.txt", "web-to-guest");
        await button("引用").click();
        assert.equal(await input.inputValue(), "分析这个文件\n/workspace/hello.txt");
        assert.equal(await count(), before);
        assert.equal((await pool.query("SELECT FROM pma_platform.workspace_allocations")).rowCount, 0);
        await input.fill("");
        console.log("Cold web upload and path insertion passed without scheduling a Turn or allocating a VM");
        const attach = p.locator(".composer input[type=file]");
        await attach.setInputFiles({
            name: "cancel.txt",
            mimeType: "text/plain",
            buffer: Buffer.from("draft only"),
        });
        await p.goBack();
        await visible(".status");
        assert.equal(await p.locator(".attachment").count(), 0);
        await p.goForward();
        await button("移除附件 cancel.txt").waitFor();
        await p.getByTitle("选择工作区").click();
        await p.locator("dialog select").selectOption({ label: "pi-durable" });
        await button("保存").click();
        await button("改用当前目录").waitFor();
        assert.ok(await button("发送").isDisabled());
        await button("改用当前目录").click();
        let release!: () => void;
        const hold = new Promise<void>((resolve) => {
            release = resolve;
        });
        let uploading = false;
        await p.route(
            (url) => url.searchParams.get("path") === "cancel.txt",
            async (route) => {
                uploading = true;
                await hold;
                await route.abort();
            },
            { times: 1 },
        );
        try {
            await button("发送").click();
            await button("取消上传").waitFor();
            assert.ok(uploading);
            await button("取消上传").click();
            await p.getByText(/已取消发送/).waitFor();
        } finally {
            release();
        }
        await button("移除附件 cancel.txt").click();
        assert.equal(await count(), before);
        await p.getByTitle("选择工作区").click();
        await p.locator("dialog select").selectOption({ label: "Default" });
        await button("保存").click();
        await p.locator("header .location").filter({ hasText: "Default" }).waitFor();
        console.log(
            "Local draft restored, workspace change requires retargeting, cancelled upload opened no Turn",
        );
    }
    const models = createModels();
    const faux = fauxProvider({
        provider: model.provider,
        api: "web-faux",
        models: [{ id: model.modelId }, { id: "faux-2", reasoning: true }],
        tokensPerSecond: 30,
        tokenSize: { min: 2, max: 2 },
    });
    models.setProvider(faux.provider);
    const calls: { id: string; level?: string; custom: boolean }[] = [];
    const replies = [
        answer(
            "已经查明原因。**正式回答**和流式草稿应在一次渲染里完成替换。\n\n`session.snapshot` 会补齐断开期间的消息。\n\n" +
                "我会用三种情况验证。\n\n- 回答生成期间刷新页面\n- 正式消息先于草稿清除事件到达\n- 断线后重新订阅并收到相同的已读回执",
        ),
        answer("下一项是测试停止时保留半句。".repeat(70)),
        answer("已经接着完成了检查。"),
    ];
    faux.setResponses(
        replies.map((reply) => (request, options, _state, selected) => {
            calls.push({
                id: selected.id,
                level: options?.reasoning,
                custom: JSON.stringify(request).includes("先说明验证方法"),
            });
            return reply;
        }),
    );
    const kafka = brokers ? await connectKafkaWriter(brokers, topic) : undefined;
    if (kafka) cleanup.push(() => kafka.disconnect());
    const worker = startSessionWorker({
        pool,
        models,
        secret,
        schedulerUrl,
        live: { secret: liveSecret },
        kafka,
        skills: transport,
        mcp:transport && {catalog:transport.mcp,submit:transport.submit},
        sessionExtensions: transport ? (jobs) => [sandboxTools(jobs, transport.submit)] : undefined,
        agent: { model },
        maxSessions: 2,
        leaseMs: 30000,
        onError,
    });
    cleanup.push(() => worker.stop(1500));
    const picker = p.getByLabel("模型", { exact: true });
    const level = p.getByLabel("思考强度", { exact: true });
    const custom = p.getByRole("textbox", { name: "自定义指令", exact: true });
    await picker.selectOption("faux-2");
    assert.equal(await level.inputValue(), "low");
    await level.selectOption("high");
    await button("自定义指令").click();
    await custom.fill("先说明验证方法，使用中文回答。");
    await shot("instructions");
    await button("保存").click();
    await send("修复重连后的重复消息");
    await visible(".writing");
    await pool.query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=current_database() AND application_name='pma-session-events'",
    );
    await visible(".ans strong");
    await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
    assert.equal(await p.locator(".receipt").innerText(), "已读");
    assert.equal(await p.locator(".ans strong").count(), 1);
    assert.equal(await p.locator(".writing").count(), 0);
    const original = p.url();
    assert.deepEqual(calls, [{ id: "faux-2", level: "high", custom: true }]);
    await p.reload();
    await visible(".ans strong");
    assert.equal(await picker.inputValue(), "faux-2");
    assert.equal(await level.inputValue(), "high");
    await shot("selected");
    await button("自定义指令").click();
    assert.equal(await custom.inputValue(), "先说明验证方法，使用中文回答。");
    await button("清空").click();
    await button("保存").click();
    await picker.selectOption("faux-1");
    await p.waitForFunction(
        () =>
            document.querySelector<HTMLSelectElement>('[aria-label="模型"]')?.value === "faux-1" &&
            document.querySelector<HTMLSelectElement>('[aria-label="思考强度"]')?.value === "off",
    );
    await send("那停止时呢？");
    await visible(".writing");
    assert.equal(calls[1].id, "faux-1");
    assert.equal(calls[1].level, undefined);
    if (kafka) assert.ok(worker.stats.warmHarnessHits >= 1);
    await button("停止").click();
    await button("继续运行").waitFor();
    const latest = await pool.query(
        `SELECT r.content::jsonb AS agent FROM pi_durable.document_revisions r
        JOIN pi_durable.documents d ON d.session_id=r.session_id AND d.id=r.document_id
        WHERE r.session_id=$1 AND d.kind='"pi.agent"' AND r.kind='base' ORDER BY r.seq DESC LIMIT 1`,
        [original.split("/").at(-1)],
    );
    assert.equal(latest.rows[0].agent.model.modelId, "faux-1");
    assert.equal(latest.rows[0].agent.instructions, undefined);
    console.log("Model and thinking selection, instruction reset and native configuration passed");
    await p.reload();
    await button("继续运行").click();
    await p.getByText("已经接着完成了检查。", { exact: true }).waitFor();
    await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
    await shot("chat");
    await button("新建分支").first().click();
    await p.waitForURL((next) => next.href !== original);
    await visible(".ans strong");
    assert.equal(await p.getByText("已经接着完成了检查。", { exact: true }).count(), 0);
    await p.goto(original);
    await button("删除后继").first().click();
    await button("确认删除").click();
    await p.getByText("已经接着完成了检查。", { exact: true }).waitFor({ state: "detached" });
    assert.equal(await p.locator(".ans strong").count(), 1);
    console.log("Browser drafts, reconnect, receipts, interrupted run, resume, fork and trim passed");

    if (transport) {
        faux.setResponses([
            answer(
                tool("bash", {
                    command:
                        "pwd; cat hello.txt; mkdir -p reports; echo guest-ok > reports/result.txt; for ((i=0; i<150; i++)); do if [[ -f reports/说明.txt ]]; then cat reports/说明.txt; break; fi; sleep 0.1; done",
                }),
                { stopReason: "toolUse" },
            ),
            answer("当前工作目录是 `/workspace`。"),
        ]);
        await send("查看当前工作目录");
        const {
            rows: [home],
        } = await pool.query("SELECT tenant_id,workspace_id FROM pma_platform.workspaces WHERE name='Default'");
        const files = "/v1/tenants/" + home.tenant_id + "/workspaces/" + home.workspace_id + "/files";
        await visible(".work");
        for (let attempt = 0; attempt < 40; attempt++) {
            const listing = await p.request.get(origin + files);
            assert.equal(listing.status(), 200);
            if ((await listing.json()).items.some((item: { name: string }) => item.name === "reports")) break;
            await p.waitForTimeout(200);
        }
        const allocation = async () =>
            (
                await pool.query(
                    "SELECT allocation_id FROM pma_platform.workspace_allocations WHERE phase='ready'",
                )
            ).rows;
        const prior = await allocation();
        assert.equal(prior.length, 1);
        await p.getByTitle("工作区文件", { exact: true }).click();
        await button("reports").click();
        await upload("说明.txt", "warm");
        await p.locator("dialog").getByTitle("关闭").click();
        await p.locator(".work button").filter({ hasText: "已完成" }).click();
        await p.locator(".output pre").last().filter({ hasText: "/workspace" }).waitFor();
        await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
        await p.reload();
        await p.locator(".work button").click();
        await p.locator(".output pre").last().filter({ hasText: "/workspace" }).waitFor();
        await p.locator(".output pre").last().scrollIntoViewIfNeeded();
        await p.locator(".scroller").evaluate((el) => (el.scrollTop = el.scrollHeight));
        await p.waitForFunction(
            () =>
                document.querySelector(".output pre:last-child")!.getBoundingClientRect().bottom <
                document.querySelector(".bottom")!.getBoundingClientRect().top,
        );
        await shot("tool");
        assert.match(await p.locator(".output pre").last().innerText(), /web-to-guestwarm/);
        await p.getByTitle("工作区文件", { exact: true }).click();
        await button("reports").click();
        await p.getByText("说明.txt", { exact: true }).waitFor();
        await p.waitForFunction(() => !!document.querySelector("dialog .primary:enabled"));
        await shot("files");
        await p.setViewportSize({ width: 360, height: 740 });
        await shot("files-mobile");
        assert.ok(await p.locator("dialog").evaluate((el) => el.scrollWidth <= el.clientWidth));
        await p.setViewportSize({ width: 1440, height: 940 });
        await upload("说明.txt", "replacement");
        await p.getByText(/已保留原文件/).waitFor();
        for (const [name, value] of [
            ["result.txt", "guest-ok\n"],
            ["说明.txt", "warm"],
        ]) {
            const downloading = p.waitForEvent("download");
            await p.locator(".file-row").filter({ hasText: name }).getByTitle("下载").click();
            const file = await downloading;
            assert.equal(file.suggestedFilename(), name);
            assert.equal(await readFile(await file.path(), "utf8"), value);
        }
        assert.deepEqual(await allocation(), prior);
        await p.getByTitle("上一级").click();
        await button("reports").waitFor();
        await p.locator("dialog").getByTitle("关闭").click();
        console.log("Live workspace upload, conflict, folder navigation and guest file download passed");
        console.log("BoxLite guest result remained on its call after refresh");
        const editWorkspace = () => p.locator("header .location").click();
        await editWorkspace();
        await p.getByLabel("工作目录", { exact: true }).fill("/workspace/missing");
        await button("保存").click();
        await p.locator("dialog").waitFor({ state: "detached" });
        await p.locator(".cwd").filter({ hasText: "/workspace/missing" }).waitFor();
        let more = 0;
        faux.setResponses([
            answer(tool("bash", { command: "pwd" }), { stopReason: "toolUse" }),
            () => {
                more++;
                return answer("Unexpected response");
            },
        ]);
        await send("确认目录");
        await p.getByText("确认目录", { exact: true }).waitFor();
        await button("重新选择目录").waitFor();
        await p.reload();
        await button("重新选择目录").waitFor();
        await p.locator(".work button").filter({ hasText: "失败" }).last().waitFor();
        assert.equal(more, 0);
        await shot("directory-missing");
        await button("重新选择目录").click();
        await button("浏览目录").click();
        await button("reports").waitFor();
        assert.equal(await p.locator("dialog input[type=file]").count(), 0);
        assert.equal(await p.getByText("hello.txt", { exact: true }).count(), 0);
        await shot("directory-picker");
        await button("reports").click();
        await button("选用当前目录").click();
        assert.equal(await p.getByLabel("工作目录", { exact: true }).inputValue(), "/workspace/reports");
        await p.setViewportSize({ width: 360, height: 740 });
        await shot("workspace-mobile");
        assert.ok(await p.locator("dialog").evaluate((el) => el.scrollWidth <= el.clientWidth));
        await button("保存").click();
        await p.setViewportSize({ width: 1440, height: 940 });
        await p.locator("dialog").waitFor({ state: "detached" });
        await p.locator(".cwd").filter({ hasText: "/workspace/reports" }).waitFor();
        await button("重新选择目录").waitFor({ state: "detached" });
        let location = "",
            output = "";
        faux.setResponses([
            ({ messages }) => {
                location = JSON.stringify(messages.filter((m) => m.role === "system").at(-1));
                return answer(tool("bash", { command: "pwd; cat result.txt" }), { stopReason: "toolUse" });
            },
            ({ messages }) => {
                output = JSON.stringify(messages.filter((m) => m.role === "toolResult").at(-1));
                return answer("已验证目录。");
            },
        ]);
        await send("确认新目录");
        await p.getByText("已验证目录。", { exact: true }).waitFor();
        await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
        assert.ok(location.includes("/workspace/reports"));
        assert.match(output, /workspace\/reports.*guest-ok/);
        assert.deepEqual(await allocation(), prior);

        const selecting = p.waitForEvent("filechooser");
        await button("添加附件").click();
        await (
            await selecting
        ).setFiles({ name: "only.txt", mimeType: "text/plain", buffer: Buffer.from("inside-reports") });
        assert.equal(await input.inputValue(), "");
        let fileContents = "";
        faux.setResponses([
            answer(tool("read", { path: "/workspace/reports/only.txt" }), { stopReason: "toolUse" }),
            ({ messages }) => {
                fileContents = JSON.stringify(messages.filter((m) => m.role === "toolResult").at(-1));
                return answer("子目录附件已读取。");
            },
        ]);
        await button("发送").click();
        await p.getByText("子目录附件已读取。", { exact: true }).waitFor();
        await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
        assert.ok(fileContents.includes("inside-reports"));
        await p.locator(".human").filter({ hasText: /^\/workspace\/reports\/only\.txt$/ }).waitFor();
        console.log("Attachment-only send used the selected working directory");

        await editWorkspace();
        await p.locator("dialog select").selectOption("");
        await p.getByLabel("工作区名称").fill("临时工作区");
        await button("保存").click();
        await p.locator("header .location").filter({ hasText: "临时工作区" }).waitFor();
        await editWorkspace();
        await button("删除工作区").click();
        await button("取消").click();
        await button("删除工作区").click();
        await shot("delete-workspace");
        await button("确认删除工作区").click();
        await button("选择工作区").waitFor();
        await input.fill("草稿");
        assert.ok(await button("发送").isDisabled());
        await button("选择工作区").click();
        await p.locator("dialog select").selectOption(home.workspace_id);
        assert.equal(await button("删除工作区").count(), 0);
        await button("保存").click();
        await p.locator("header .location").filter({ hasText: "Default" }).waitFor();
        assert.equal(await input.inputValue(), "草稿");
        await input.fill("");
        console.log("Workspace picker, directory failure, rebind and retirement passed");

        const prompts: string[] = [];
        const skillInput = "---\nname: pdf\ndescription: Review PDF files.\n---\nPRIVATE_SKILL_BODY";
        const localInput = "---\nname: review\ndescription: Check local changes.\n---\nLOCAL_BODY";
        const inspect = (messages: readonly { role: string }[]) => {
            prompts.push(JSON.stringify(messages.filter((m) => m.role === "system").at(-1)));
        };
        let got = "";
        faux.setResponses([
            answer(
                [
                    tool("write", { path: "/workspace/packages/pdf/SKILL.md", content: skillInput }),
                    tool("write", { path: "/workspace/packages/review/SKILL.md", content: localInput }),
                ],
                { stopReason: "toolUse" },
            ),
            answer(tool("skill", { action: "install", source: "/workspace/packages/pdf", scope: "user" }), {
                stopReason: "toolUse",
            }),
            ({ messages }) => {
                inspect(messages);
                return answer(tool("read", { path: "/skills/pdf/SKILL.md" }), { stopReason: "toolUse" });
            },
            ({ messages }) => {
                got = JSON.stringify(messages.filter((m) => m.role === "toolResult").at(-1));
                return answer("已安装文档技能。");
            },
        ]);
        await send("安装我的文档处理技能");
        await p.getByText("已安装文档技能。", { exact: true }).waitFor({ timeout: 26000 });
        await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
        assert.ok(prompts[0].includes("/skills/pdf/SKILL.md") && !prompts[0].includes("PRIVATE_SKILL_BODY"));
        assert.ok(got.includes("PRIVATE_SKILL_BODY"));
        await button("管理 Skill").click();
        await p.locator(".skill-item").filter({ hasText: "pdf" }).waitFor();
        await button("安装 Skill").click();
        await p.locator('dialog [name="source"]').fill("/workspace/packages/review");
        assert.equal(await p.locator('dialog [name="scope"]').inputValue(), "workspace");
        await shot("skill-install");
        await button("确认安装").click();
        await p.locator(".skill-item").filter({ hasText: "/workspace/.agents/skills/review/" }).waitFor();
        await shot("skills");
        await p.setViewportSize({ width: 390, height: 844 });
        await shot("skills-mobile");
        assert.ok(await p.locator("dialog").evaluate((el) => el.scrollWidth <= el.clientWidth));
        await p.setViewportSize({ width: 1440, height: 940 });
        await p.locator("dialog").getByTitle("关闭").click();
        faux.setResponses([
            ({ messages }) => {
                inspect(messages);
                return answer("已查看全部技能。");
            },
        ]);
        await send("列出当前技能");
        await p.getByText("已查看全部技能。", { exact: true }).waitFor();
        await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
        assert.ok(
            prompts[1].includes("/skills/pdf/SKILL.md") &&
                prompts[1].includes("/workspace/.agents/skills/review/"),
        );
        await editWorkspace();
        await p.locator("dialog select").selectOption({ label: "pi-durable" });
        await button("保存").click();
        await p.locator("header .location").filter({ hasText: "pi-durable" }).waitFor();
        faux.setResponses([
            ({ messages }) => {
                inspect(messages);
                return answer("已验证技能切换。");
            },
        ]);
        await send("检查切换后的技能");
        await p.getByText("已验证技能切换。", { exact: true }).waitFor();
        await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
        assert.ok(
            prompts[2].includes("/skills/pdf/SKILL.md") &&
                !prompts[2].includes("/workspace/.agents/skills/review/"),
        );
        await button("管理 Skill").click();
        await button("卸载 /skills/pdf/SKILL.md").click();
        await button("确认卸载").click();
        await p.getByText("还没有 Skill").waitFor();
        await p.locator("dialog").getByTitle("关闭").click();
        await button("管理 MCP").click();
        await button("添加连接").click();
        await p.locator('dialog input[name="name"]').fill("gitlab");
        await p.locator('dialog input[name="endpoint"]').fill("https://git.example/mcp");
        await p.locator('dialog input[name="token"]').fill(mcpToken);
        await button("保存连接").click();
        await button("授权此工作区").waitFor();
        await shot("mcp-off");
        await button("授权此工作区").click();
        await button("撤销当前授权").waitFor();
        await p.locator("dialog summary").click();
        await shot("mcp-on");
        await p.setViewportSize({ width: 390, height: 844 });
        await shot("mcp-mobile");
        assert.ok(await p.locator("dialog").evaluate((el) => el.scrollWidth <= el.clientWidth));
        await p.setViewportSize({ width: 1440, height: 940 });
        await p.locator("dialog").getByTitle("关闭").click();
        const offered: string[][] = [];
        let received = false,
            exposed = false;
        faux.setResponses([
            ({ messages }) => {
                offered.push(getCurrentTools(messages).map((t) => t.name));
                return answer(tool("tool_search", { query: "create_issue", limit: 1 }), {
                    stopReason: "toolUse",
                });
            },
            ({ messages }) => {
                const names = getCurrentTools(messages).map((t) => t.name);
                offered.push(names);
                return answer(
                    tool(names.find((n) => n.endsWith("__create_issue")) ?? "missing", { title: "Sample" }),
                    { stopReason: "toolUse" },
                );
            },
            ({ messages }) => {
                const raw = JSON.stringify(messages);
                received = raw.includes("Created #42");
                exposed = raw.includes(mcpToken) || raw.includes("https://git.example/mcp");
                return answer("已验证远程回包。");
            },
        ]);
        await send("测试 MCP 回包");
        await p.getByText("已验证远程回包。", { exact: true }).waitFor();
        await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
        assert.ok(offered[0].includes("tool_search") && !offered[0].some((n) => n.startsWith("mcp__")));
        assert.equal(offered[1].filter((n) => n.startsWith("mcp__")).length, 1);
        assert.ok(received && !exposed);
        await p.locator(".tool-heading").filter({ hasText: "gitlab · create_issue" }).waitFor();
        assert.deepEqual(mcpCalls, ["create_issue"]);
        await button("管理 MCP").click();
        await button("撤销当前授权").click();
        await button("授权此工作区").waitFor();
        await p.locator("dialog").getByTitle("关闭").click();
        faux.setResponses([
            ({ messages }) => {
                offered.push(getCurrentTools(messages).map((t) => t.name));
                return answer("已撤销工具。");
            },
        ]);
        await send("检查授权");
        await p.getByText("已撤销工具。", { exact: true }).waitFor();
        assert.ok(!offered[2].some((n) => n.startsWith("mcp__") || n === "tool_search"));
        console.log(
            "MCP add, explicit workspace grant, deferred search, remote call and warm revocation passed",
        );
        console.log(
            "Agent Skill install, immediate prompt, lazy read, web install, workspace switching and removal passed",
        );
        // Base64 pushes this screenshot past the previous Kafka message limit.
        const report = await browser.newPage({ viewport: { width: 1992, height: 1950 } });
        await report.setContent(
            '<body style="columns:4;height:100vh;font:13px/1.55 monospace;color:#263447">',
        );
        await report.evaluate(() => {
            let seed = 11;
            const next = () => (seed = (48271 * seed) % 2147483647);
            document.body.innerHTML = Array.from(
                { length: 120 },
                (_, i) =>
                    '<strong style="color:#334bcc">Test run ' +
                    i +
                    "</strong><pre>" +
                    Array.from(
                        { length: 6 },
                        () =>
                            next().toString(16) +
                            " " +
                            next().toString(16) +
                            " " +
                            next() +
                            " ms " +
                            next() +
                            " bytes",
                    ).join("\n") +
                    "</pre>",
            ).join("");
        });
        const png = await report.screenshot();
        await report.close();
        const encoded = png.toString("base64");
        assert.ok(encoded.length > 1050000 && encoded.length < 4500000);
        await p.locator(".new").click();
        await visible(".welcome");
        const picker = p.locator(".composer input[type=file]");
        const publishes: string[] = [];
        p.on("request", (request) => {
            const url = new URL(request.url());
            if (request.method() === "POST" && url.pathname.endsWith("/files"))
                publishes.push(url.searchParams.get("path")!);
        });
        await picker.setInputFiles({
            name: "remove.txt",
            mimeType: "text/plain",
            buffer: Buffer.from("discard"),
        });
        assert.ok(await button("发送").isEnabled());
        await button("移除附件 remove.txt").click();
        assert.ok(await button("发送").isDisabled());
        await input.fill("请查看截图");
        await picker.setInputFiles({ name: "report.png", mimeType: "image/png", buffer: png });
        await input.evaluate((el) => {
            const drop = new DataTransfer();
            drop.items.add(new File(["one"], "notes #1.md", { type: "text/markdown" }));
            drop.items.add(new File(["two"], "notes #1.md", { type: "text/markdown" }));
            el.dispatchEvent(new DragEvent("drop", { dataTransfer: drop, bubbles: true, cancelable: true }));
        });
        await input.evaluate((el) => {
            const clipboardData = new DataTransfer();
            const bytes = Uint8Array.from(
                atob(
                    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
                ),
                (c) => c.charCodeAt(0),
            );
            clipboardData.items.add(new File([bytes], "image.png", { type: "image/png" }));
            el.dispatchEvent(new ClipboardEvent("paste", { clipboardData, bubbles: true, cancelable: true }));
        });
        const cards = p.locator(".attachment");
        await cards.nth(3).waitFor();
        assert.equal(await input.inputValue(), "请查看截图");
        assert.match(await cards.nth(3).locator("bdi").innerText(), /^screenshot-[0-9a-f]{8}\.png$/);
        await p.waitForFunction(() => {
            const images = document.querySelectorAll<HTMLImageElement>(".attachment img");
            return images.length === 2 && Array.from(images).every((image) => image.naturalWidth > 0);
        });
        await shot("attachment-draft");
        await p.setViewportSize({ width: 390, height: 844 });
        await shot("attachment-mobile");
        assert.ok(await p.locator(".composer").evaluate((el) => el.scrollWidth <= el.clientWidth));
        await p.setViewportSize({ width: 1440, height: 940 });
        assert.equal(publishes.length, 0);
        const countTurns = async () =>
            Number((await pool.query("SELECT count(*) AS n FROM pma_platform.turns")).rows[0].n);
        const beforeUploads = await countTurns();
        await p.route(
            (u) => u.searchParams.get("path") === "notes #1.md",
            (route) => route.fulfill({ status: 507 }),
            { times: 1 },
        );
        await button("发送").click();
        await p.getByText("notes #1.md · 工作区空间不足").waitFor();
        assert.equal(await countTurns(), beforeUploads);
        assert.equal(await input.inputValue(), "请查看截图");
        assert.ok((await cards.first().textContent())?.includes("已上传"));
        assert.deepEqual(publishes, ["report.png", "notes #1.md"]);
        await shot("attachment-retry");
        let failedPost = "";
        await p.route(
            (url) => url.pathname.endsWith("/sessions"),
            async (route) => {
                if (route.request().method() !== "POST" || failedPost) return route.continue();
                failedPost = route.request().postData()!;
                return route.fulfill({ status: 503 });
            },
        );
        await input.press("Alt+Enter");
        await p.getByText("连接失败，请重试", { exact: true }).waitFor();
        assert.ok(failedPost);
        assert.equal(await countTurns(), beforeUploads);
        const totalUploads = publishes.length;
        const retry = p.waitForRequest(
            (req) => req.method() === "POST" && new URL(req.url()).pathname.endsWith("/sessions"),
        );
        const seen: string[] = [];
        faux.setResponses([
            answer(tool("read", { path: "/workspace/report.png" }), { stopReason: "toolUse" }),
            ({ messages }) => {
                for (const m of messages)
                    if (m.role === "toolResult")
                        for (const block of m.content) if (block.type === "image") seen.push(block.data);
                return answer("截图已读取。");
            },
        ]);
        await button("发送").click();
        await p.getByText("截图已读取。", { exact: true }).waitFor({ timeout: 30000 });
        await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
        assert.ok(seen.length === 1 && seen[0] === encoded);
        const [space, sid] = p.url().split("/").slice(-2);
        const link = origin + "/v1/tenants/" + space + "/sessions/" + sid;
        const pageData = await (await p.request.get(link + "/messages")).json();
        const letter = pageData.entries.find((e: TranscriptEntry) => e.type === "input");
        assert.match(
            letter.text,
            /^请查看截图\n\/workspace\/report\.png\n\/workspace\/notes #1\.md\n\/workspace\/notes #1-[a-f0-9]{8}\.md\n\/workspace\/screenshot-[a-f0-9]{8}\.png$/,
        );
        assert.equal(publishes.filter((s) => s === "report.png").length, 1);
        assert.equal(publishes.length, totalUploads);
        assert.equal((await retry).postData(), failedPost);
        assert.equal(await cards.count(), 0);
        const { rows: mailRows } = await pool.query(
            "SELECT mode FROM pma_platform.user_or_agent_messages WHERE session_id=$1 AND source='user'",
            [sid],
        );
        assert.deepEqual(mailRows, [{ mode: "followUp" }]);
        console.log("Composer paste, drop, picker, partial failure, duplicate names and follow-up passed");
        const picture = pageData.entries.find((e: TranscriptEntry) => e.type === "toolResult" && e.image);
        assert(picture && !JSON.stringify(pageData).includes(encoded.slice(0, 200)));
        const suffix = "/images/" + picture.position;
        const saved = await p.request.get(link + suffix);
        assert.equal(saved.headers()["content-type"], "image/png");
        assert.ok((await saved.body()).equals(png));
        assert.equal((await fetch(link + suffix)).status, 401);
        assert.equal((await p.request.get(link + "/images/" + pageData.entries[0].position)).status(), 404);
        faux.setResponses([
            answer(tool("write", { path: "/workspace/report.png", content: "modified" }), {
                stopReason: "toolUse",
            }),
            answer(tool("read", { path: "/workspace/report.png" }), { stopReason: "toolUse" }),
            answer("源文件已替换。"),
        ]);
        await send("替换源文件");
        await p.getByText("源文件已替换。", { exact: true }).waitFor();
        await p.locator(".status").filter({ hasText: "空闲" }).waitFor();
        await p.reload();
        await p.locator(".work button").filter({ hasText: "read /workspace/report.png" }).first().click();
        await p.waitForFunction(
            () => document.querySelector<HTMLImageElement>(".read-image img")?.naturalWidth === 1992,
        );
        await shot("image-result");
        const fork = uuid();
        const forkResult = await p.request.post(link + "/fork", {
            headers: { origin },
            data: {
                sessionId: fork,
                position: pageData.entries.at(-1).position,
            },
        });
        assert.ok(forkResult.ok());
        const inherited = await p.request.get(origin + "/v1/tenants/" + space + "/sessions/" + fork + suffix);
        assert.ok((await inherited.body()).equals(png));
        console.log(
            "Large PNG on a real Guest, model input, authenticated image, source replacement, history and Fork passed",
            png.length,
        );
    }
    await p.locator(".new").click();
    await visible(".welcome");
    let finishReview!: () => void;
    const review = new Promise<void>((resolve) => {
        finishReview = resolve;
    });
    const create = (name: string, task: string) =>
        answer(tool("subagent", { name, task, context: "fresh" }), { stopReason: "toolUse" });
    const respond = async ({ messages }: { messages: readonly { role: string }[] }) => {
        const last = messages.at(-1);
        const raw = JSON.stringify(last);
        if (last?.role === "toolResult") return answer("已确认，等待对方回复。");
        if (raw.includes("前端代码审查")) return create("frontend", "安排一次复核");
        if (raw.includes("安排一次复核")) return create("reviewer", "检查登录状态");
        if (raw.includes("检查登录状态")) {
            await review;
            return answer(
                tool("send_message", { target: "main", message: "登录检查已通过", mode: "followUp" }),
                { stopReason: "toolUse" },
            );
        }
        return answer("收到审查结论。");
    };
    faux.setResponses(Array.from({ length: 8 }, () => respond));
    await send("前端代码审查");
    const row = (address: string) => p.locator('nav .sess[title="' + address + '"]');
    try {
        await row("/frontend/reviewer").locator(".state-running").waitFor();
        await button("查看会话 /frontend").waitFor();
        await p.locator(".work").filter({ hasText: "已创建" }).waitFor();
        await shot("family");
        await button("收起 /frontend").click();
        await row("/frontend/reviewer").waitFor({ state: "detached" });
        await button("展开 /frontend").click();
        await row("/frontend/reviewer").waitFor();
    } finally {
        finishReview();
    }
    await row("/frontend/reviewer").locator(".state-idle").waitFor();
    await p.locator(".mail-note").filter({ hasText: "登录检查已通过" }).waitFor();
    await p.getByText("收到审查结论。", { exact: true }).waitFor();
    await shot("family-mail");
    await p.getByTitle("查看发信人 /frontend/reviewer").click();
    await p.locator("header h1").filter({ hasText: "reviewer" }).waitFor();
    await p.locator(".work").filter({ hasText: "已送达" }).waitFor();
    await button("返回上级会话").click();
    await p.locator("header h1").filter({ hasText: "frontend" }).waitFor();
    await button("查看会话 /frontend/reviewer").click();
    await button("查看会话 main").click();
    await p.locator("header h1").filter({ hasText: "前端代码审查" }).waitFor();
    await button("查看会话 /frontend").click();
    await p.locator("header h1").filter({ hasText: "frontend" }).waitFor();
    await p.setViewportSize({ width: 390, height: 844 });
    await p.locator("#open").click();
    await row("/frontend/reviewer").waitFor();
    await shot("family-mobile");
    await p.locator("#shade").click({ position: { x: 385, y: 120 } });
    assert.ok(await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    await p.setViewportSize({ width: 1440, height: 940 });
    console.log("Live agent tree, delivery, collapse, three-level navigation and mobile passed");

    await p.locator(".new").click();
    await visible(".welcome");
    faux.setResponses([
        answer(
            tool("schedule", { action: "create", after: "30m", name: "部署复查", message: "检查服务状态" }),
            { stopReason: "toolUse" },
        ),
        answer("已经安排复查。"),
        answer("服务状态正常。"),
    ]);
    await send("半小时后复查部署");
    await p.getByText("已经安排复查。", { exact: true }).waitFor();
    await button("定时任务").click();
    await p.locator(".plan-item").filter({ hasText: "部署复查" }).waitFor();
    await button("暂停").click();
    await button("恢复").click();
    await button("暂停").waitFor();
    await button("新建计划").click();
    await p.getByLabel("计划名称").fill("工作日报");
    await p.getByLabel("执行频率").selectOption("weekdays");
    await p.getByLabel("执行时间").fill("09:00");
    await p.getByLabel("时区").fill("Asia/Shanghai");
    await p.getByLabel("任务内容").fill("梳理改动，生成工作日报。");
    await shot("schedule-form");
    await button("保存计划").click();
    const daily = p.locator(".plan-item").filter({ hasText: "工作日报" });
    await daily.waitFor();
    await daily.getByText("编辑").click();
    await p.getByLabel("计划名称").fill("每周工作日报");
    await button("保存计划").click();
    await daily.getByText("每周工作日报").waitFor();
    await shot("schedule-list");
    await p.setViewportSize({ width: 390, height: 844 });
    await shot("schedule-mobile");
    assert.ok(
        await p.evaluate(
            () =>
                document.querySelector("dialog")!.scrollWidth <= document.querySelector("dialog")!.clientWidth,
        ),
    );
    await p.setViewportSize({ width: 1440, height: 940 });
    await daily.getByText("删除").click();
    await button("确认删除").click();
    await daily.waitFor({ state: "detached" });
    const scheduledSession = p.url().split("/").at(-1);
    await pool.query(
        "UPDATE pma_platform.schedules SET next_fire_at=now()-interval '1 minute' WHERE session_id=$1",
        [scheduledSession],
    );
    await p.locator(".plan-item").filter({ hasText: "已投递" }).waitFor();
    await button("删除").click();
    await button("确认删除").click();
    await p.getByText("还没有定时任务").waitFor();
    await p.locator("dialog button[title=关闭]").click();
    await p.getByText("服务状态正常。", { exact: true }).waitFor();
    await p.reload();
    await p
        .locator(".mail-note")
        .filter({ hasText: "定时任务 · 部署复查" })
        .filter({ hasText: "检查服务状态" })
        .waitFor();
    await shot("schedule-mail");
    console.log(
        "Agent reminder, browser create, edit, pause, resume, delete, timer wake and retained metadata passed",
    );
    const retained = (await pool.query("SELECT session_id FROM pma_platform.sessions WHERE auto_wake_paused"))
        .rows[0].session_id;
    const entries: object[] = Array.from({ length: 134 }, (_, i) =>
        i % 2
            ? {
                  id: i + 5,
                  conversationId: 1,
                  kind: "pi.assistant",
                  model: [answer("第 " + (i + 1) / 2 + " 次检查已完成。")],
              }
            : {
                  id: i + 5,
                  conversationId: 1,
                  kind: "pi.user",
                  model: [{ role: "user", content: "第 " + (i / 2 + 1) + " 次检查" }],
              },
    );
    const read = tool("read", { path: "/workspace/src/live-session.ts" });
    entries.splice(131, 1, {
        id: 136,
        conversationId: 1,
        kind: "pi.assistant",
        model: [answer(read, { stopReason: "toolUse" })],
    });
    entries.splice(132, 0, {
        id: 137,
        conversationId: 1,
        kind: "pi.tool-result",
        model: [
            {
                role: "toolResult",
                toolName: "read",
                toolCallId: read.id,
                content: [{ type: "text", text: "completed reading file" }],
                isError: false,
            },
        ],
    });
    Object.assign(entries[133], { id: 138 });
    Object.assign(entries[134], { id: 139 });
    await pool.query("INSERT INTO pi_durable.sessions(session_id,next_id,next_seq) VALUES($1,140,2)", [
        retained,
    ]);
    await pool.query(
        `INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
        SELECT $1,(v->>'id')::bigint,1,1,v::text FROM jsonb_array_elements($2) v`,
        [retained, JSON.stringify(entries)],
    );
    await p.goto(original.slice(0, original.lastIndexOf("/") + 1) + retained);
    await button("第 67 次检查").waitFor();
    assert.equal(await p.locator("#ticks button").count(), 20);
    await visible(".human:text-is('第 67 次检查')");
    await p.locator(".work button").click();
    await p.getByText("completed reading file").waitFor();
    await p.locator(".work button").click();
    await button("第 53 次检查").click();
    await p.locator(".human").filter({ hasText: "第 53 次检查" }).waitFor();
    await visible("#jump");
    await p.waitForFunction(() => {
        const item = Array.from(document.querySelectorAll(".human")).find(
            (el) => el.textContent === "第 53 次检查",
        );
        return item && item.getBoundingClientRect().y >= 55 && item.getBoundingClientRect().y < 200;
    });
    for (const marker of ["第 44 次检查", "第 19 次检查", "第 1 次检查"]) {
        const wait =
            marker === "第 1 次检查"
                ? undefined
                : p.waitForResponse((r) => r.url().includes("messages?before="));
        await p.locator(".scroller").evaluate((el) => (el.scrollTop = 0));
        await wait;
        if (wait) await p.waitForFunction(() => (document.querySelector(".scroller")?.scrollTop ?? 0) > 0);
        await p.waitForFunction((text) => {
            const item = Array.from(document.querySelectorAll(".human")).find((el) => el.textContent === text);
            return item && item.getBoundingClientRect().y >= 55 && item.getBoundingClientRect().y < 275;
        }, marker);
    }
    await button("回到最新").click();
    await visible(".human:text-is('第 67 次检查')");
    await shot("long");
    await p.setViewportSize({ width: 390, height: 844 });
    await p.locator("#open").click();
    await visible(".sess.active");
    await p.locator("#shade").click({ position: { x: 385, y: 120 } });
    await visible(".human:text-is('第 67 次检查')");
    await shot("mobile");
    assert.ok(await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    await p.locator("#open").click();
    await p.getByTitle("退出登录").click();
    await button("登录").waitFor();
    assert.deepEqual(errors, []);
    console.log("Browser virtual history, navigation, mobile and logout passed");
} catch (err) {
    if (page) {
        await shot("failure");
        console.error((await page.locator("body").innerText()).slice(-560));
    }
    throw err;
} finally {
    const failures = [];
    for (const close of cleanup.reverse()) {
        try {
            await close();
        } catch (error) {
            failures.push(error);
        }
    }
    await pool.end();
    try {
        if (failures.length) throw new AggregateError(failures, "Check test resources before removing " + db);
        await admin.query("DROP DATABASE " + db);
    } finally {
        await admin.end();
    }
}
