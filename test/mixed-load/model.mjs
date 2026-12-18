import { createServer } from "node:http";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { config, meter, now } from "./meter.mjs";
import { generation, plan } from "./workload.mjs";

const { dir, seed, roots, pace, model, lateReplies } = config();
const owners = new Map(roots.map((row) => [row.id, row]));
let burstAt;
let draining = false,
    inFlight = 0,
    next = 0;
const { write, close } = meter(dir, "model", () => ({ inFlight }));
const jobs = new Map();
const id = () => randomUUID().replaceAll("-", "");
const text = "Review the changed functions and check the boundary conditions. ";
function tool(spec, key) {
    const { name, ms, bytes } = spec;
    const label = `load_${key}_${ms}_${bytes}`;
    const path = "/workspace/" + label + (bytes === 0 ? ".png" : ".ts");
    const args =
        spec.args ??
        (name === "bash"
            ? { command: "pwd #" + label, ...(ms >= 120000 && !lateReplies ? { timeout: 600 } : {}) }
            : name === "edit"
              ? { path, oldText: "initial", newText: "changed" }
              : name === "write"
                ? { path, content: text.repeat(32) }
                : { path });
    return {
        id: "fc_" + id(),
        call_id: "call_" + id(),
        name,
        arguments: JSON.stringify(args),
        type: "function_call",
        status: "completed",
    };
}
async function respond(req, res) {
    if (req.url !== "/v1/responses") throw Error("Unexpected model route");
    const [, sid, , , purpose] = String(req.headers["x-pma-request"]).split(" ");
    if (!sid) throw Error("Missing model identity");
    const from = now();
    let size = 0;
    for await (const b of req) size += b.length;
    const owner = owners.get(sid);
    const profile = owner?.profile ?? "child";
    let job = jobs.get(sid);
    if (!job) {
        job = { round: 0, task: 0, token: owner?.index ?? "child" + jobs.size };
        jobs.set(sid, job);
    }
    const compact = purpose === "compaction";
    const batchKey = `${seed}-${job.token}-${job.task}`;
    if (!job.plan) job.plan = plan(profile, batchKey);
    const specs =
        draining || compact || ((profile === "team" || profile === "child") && job.task > 0)
            ? []
            : (job.plan[job.round] ?? []);
    const { first, rate, tokens } = generation(profile, batchKey + "-" + job.round, !specs.length);
    const step = job.round;
    if (!compact) {
        if (specs.length) job.round++;
        else {
            job.task++;
            job.round = 0;
            job.plan = null;
        }
    }
    const response = {
        id: "resp_" + id(),
        object: "response",
        created_at: Math.floor(Date.now() / 1000),
        model,
        status: "in_progress",
        output: [],
    };
    let seq = 0;
    const emit = (type, data) =>
        res.write("event: " + type + "\ndata: " + JSON.stringify({ type, sequence_number: seq++, ...data }) + "\n\n");
    const ctrl = new AbortController();
    res.once("close", () => ctrl.abort());
    res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
    emit("response.created", { response });
    let firstAt,
        produced = 0;
    const wait = async (deadline) => {
        const ms = deadline - now();
        if (ms > 0) await delay(ms, undefined, { signal: ctrl.signal });
    };
    const start = now();
    const rush = draining;
    const burst = !!burstAt && !compact && !rush && start < burstAt;
    const scheduled = burst ? burstAt : start + (rush ? 20 : compact ? 300 : first * pace);
    inFlight++;
    try {
        await wait(scheduled);
        firstAt = now();
        const output = [];
        const count = rush || burst ? 8 : compact ? 120 : tokens;
        if (count) {
            const message = {
                type: "message",
                id: "msg_" + id(),
                status: "in_progress",
                role: "assistant",
                content: [],
            };
            const part = { type: "output_text", annotations: [], text: "" };
            emit("response.output_item.added", { output_index: 0, item: message });
            emit("response.content_part.added", { output_index: 0, item_id: message.id, content_index: 0, part });
            const chunk = Math.max(3, Math.round(rate * 0.085));
            while (produced < count) {
                const n = Math.min(count - produced, chunk);
                const delta = text.slice(0, 4 * n);
                emit("response.output_text.delta", { output_index: 0, item_id: message.id, content_index: 0, delta });
                part.text += delta;
                produced += n;
                if (produced < count && !draining && !burst) await wait(firstAt + (produced * 1000 * pace) / rate);
            }
            emit("response.output_text.done", {
                output_index: 0,
                item_id: message.id,
                content_index: 0,
                text: part.text,
            });
            emit("response.content_part.done", { output_index: 0, item_id: message.id, content_index: 0, part });
            message.status = "completed";
            message.content = [part];
            emit("response.output_item.done", { output_index: 0, item: message });
            output.push(message);
        }
        const calls = [];
        for (const spec of specs) {
            const key = ++next;
            const item = tool(spec, key),
                output_index = output.length;
            emit("response.output_item.added", {
                output_index,
                item: { ...item, arguments: "", status: "in_progress" },
            });
            emit("response.function_call_arguments.delta", { output_index, item_id: item.id, delta: item.arguments });
            emit("response.function_call_arguments.done", {
                output_index,
                item_id: item.id,
                arguments: item.arguments,
            });
            emit("response.output_item.done", { output_index, item });
            calls.push({ key, callId: item.call_id + "|" + item.id, name: spec.name, ms: spec.ms, bytes: spec.bytes });
            output.push(item);
        }
        const input = Math.ceil(size / 4);
        const done = now();
        emit("response.completed", {
            response: {
                ...response,
                status: "completed",
                output,
                usage: { input_tokens: input, output_tokens: produced, total_tokens: input + produced },
            },
        });
        res.end("data: [DONE]\n\n");
        write("model", {
            sid,
            profile,
            from,
            start,
            firstAt,
            done,
            burst,
            late: firstAt - scheduled,
            step,
            size,
            tokens: produced,
            compact,
            calls,
            rush,
        });
    } catch (e) {
        if (!ctrl.signal.aborted) throw e;
        write("cancel", { sid, profile, from, start, firstAt, size });
    } finally {
        inFlight--;
    }
}
const server = createServer((req, res) =>
    respond(req, res).catch((e) => {
        res.destroy();
        console.error(e);
        process.exitCode = 1;
    }),
);
server.listen(0, "127.0.0.1");
await once(server, "listening");
process.send({ port: server.address().port });
process.on("message", async (cmd) => {
    if (cmd.burstAt) burstAt = cmd.burstAt;
    if (cmd === "drain") draining = true;
    if (cmd === "stop") {
        server.close();
        server.closeAllConnections();
        await close();
        process.disconnect();
    }
});
