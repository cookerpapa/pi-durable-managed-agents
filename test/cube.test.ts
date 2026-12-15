import { expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { once } from "node:events";
import { createServer } from "node:http";
import { cubeProvider } from "../src/cube.ts";

function frame(event: unknown, flags = 0) {
    const data = Buffer.from(JSON.stringify(event));
    const head = Buffer.alloc(5);
    head[0] = flags;
    head.writeUInt32BE(data.length, 1);
    return Buffer.concat([head, data]);
}

it("uses Cube private ingress, validates the pinned instance and consumes the Connect terminator", async () => {
    const receipts = await mkdtemp(join(tmpdir(), "cube-"));
    const allocation = randomUUID();
    const key = randomUUID(),
        traffic = randomUUID(),
        instance = "sb-1234";
    let creation: any,
        execution: any,
        deleteCode = 404;
    let valid = true,
        networking = true,
        complete = true;
    let stdout = "guest reply";
    const calls: string[] = [];
    const server = createServer(async (req, res) => {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const raw = Buffer.concat(chunks);
        calls.push(req.method + " " + req.url);
        if (req.url?.startsWith("/sandboxes")) {
            if (req.headers["x-api-key"] !== key || req.headers["cube-traffic-access-token"])
                return res.writeHead(401).end();
            if (req.method === "POST") {
                creation = JSON.parse(raw.toString());
                return res
                    .writeHead(201)
                    .end(
                        JSON.stringify({
                            sandboxID: instance,
                            trafficAccessToken: traffic,
                            clientID: "request",
                        }),
                    );
            }
            if (req.method === "DELETE") return res.writeHead(deleteCode).end();
            return res.end(
                JSON.stringify({
                    sandboxID: instance,
                    clientID: "node",
                    state: "running",
                    endAtStatus: "never",
                    allowInternetAccess: networking,
                    network: creation.network,
                    metadata: { pmaAllocation: valid ? allocation : "other" },
                }),
            );
        }
        if (
            req.url !== "/" + instance + "/process.Process/Start" ||
            req.headers["cube-traffic-access-token"] !== traffic ||
            req.headers["x-api-key"] ||
            req.headers.authorization !== "Basic " + Buffer.from("user:").toString("base64") ||
            raw.readUInt32BE(1) !== raw.length - 5
        )
            return res.writeHead(400).end();
        execution = JSON.parse(raw.subarray(5).toString());
        res.writeHead(200, { "Content-Type": "application/connect+json" });
        res.write(frame({ event: { start: { pid: 7 } } }));
        res.write(frame({ event: { data: { stdout: Buffer.from(stdout).toString("base64") } } }));
        res.write(frame({ event: { end: { exited: true } } }));
        res.end(complete ? frame({}, 2) : undefined);
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    try {
        const api = "http://127.0.0.1:" + (server.address() as { port: number }).port;
        const config = { api, apiKey: key, envd: api + "/{id}", receipts, template: "guest-v1", user: "user" };
        const provider = await cubeProvider(config);
        const target = { allocation, instance };
        expect(
            await provider.create(allocation, {
                workspaceId: randomUUID(),
                path: "/volumes/test/data",
                skills: "/private/tenant/member/data",
                receipt: randomUUID(),
            }),
        ).toBe(instance);
        expect(creation).toMatchObject({
            timeout: -1,
            restartPolicy: "Never",
            network: {
                allowPublicTraffic: false,
                denyOut: expect.arrayContaining(["10.0.0.0/8", "169.254.0.0/16", "127.0.0.0/8"]),
            },
            allow_internet_access: true,
        });
        expect(JSON.parse(creation.metadata["host-mount"])).toEqual([
            { hostPath: "/volumes/test/data", mountPath: "/workspace", readOnly: false },
            { hostPath: "/private/tenant/member/data", mountPath: "/skills", readOnly: true },
        ]);
        const other = await cubeProvider(config);
        expect(await other.find(allocation)).toBe(instance);
        expect(await other.find(randomUUID())).toBeUndefined();
        expect(await other.inspect(target)).toBe("running");
        valid = false;
        expect(await other.inspect(target)).toBe("unknown");
        valid = true;
        networking = false;
        expect(await other.inspect(target)).toBe("unknown");
        networking = true;
        creation.network.allowOut = ["10.0.0.0/8"];
        expect(await other.inspect(target)).toBe("unknown");
        delete creation.network.allowOut;
        creation.network.denyOut = creation.network.denyOut.filter((x: string) => x !== "169.254.0.0/16");
        expect(await other.inspect(target)).toBe("unknown");
        const cmd = { args: ["-v"], timeout: 5000 };
        expect(await other.execute(target, cmd)).toBe("guest reply");
        expect(execution).toMatchObject({ process: { cmd: "/usr/bin/node", args: cmd.args }, stdin: false });
        stdout = "x".repeat(1024*1024);
        expect((await other.execute(target, { ...cmd, imageRead: true })).length).toBe(stdout.length);
        await expect(other.execute(target,cmd)).rejects.toThrow("too large");
        stdout = "guest reply";
        complete = false;
        await expect(other.execute(target, cmd)).rejects.toThrow("Incomplete");
        await expect(other.destroy({ ...target, instance: "unknown" })).rejects.toThrow();
        await expect(other.destroy(target)).rejects.toThrow("not confirmed");
        expect(await other.find(allocation)).toBe(instance);
        deleteCode = 204;
        await other.destroy(target);
        expect(await other.find(allocation)).toBeUndefined();
        expect(calls.filter((x) => x === "POST /sandboxes")).toHaveLength(1);
        expect(calls.filter((x) => x.startsWith("DELETE "))).toEqual([
            "DELETE /sandboxes/" + instance,
            "DELETE /sandboxes/" + instance,
        ]);
    } finally {
        server.close();
        await rm(receipts, { recursive: true, force: true });
    }
});
