import { createHash, randomUUID } from "node:crypto";
import { readFile, unlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import type { Volume } from "./workspace-storage.ts";
import type { ImageContent } from "@earendil-works/pi-ai";
import { DEFAULT_IMAGE_LIMITS } from "@earendil-works/pi-durable/tools";
import { readImage } from "./read-image.ts";
import type { ToolCommand } from "./tool-executor.ts";

export type Instance = { allocation: string; instance: string };
export type Result = { text: string; isError: boolean; image?: ImageContent; cwdUnavailable?: true };
export type GuestProcess = { args: string[]; timeout: number; imageRead?: boolean };
export type SandboxProvider = {
    create(allocation: string, volume: Volume): Promise<string>;
    find(allocation: string): Promise<string | undefined>;
    inspect(target: Instance): Promise<"running" | "stopped" | "unknown">;
    execute(target: Instance, process: GuestProcess): Promise<string>;
    destroy(target: Instance): Promise<void>;
    close(): Promise<void>;
};

export function label(allocation: string) {
    return "pma-" + allocation;
}
export function sessionLabel(id: string) {
    return createHash("sha256").update(id).digest("hex").slice(0, 12);
}
export function guestProcess(source: string, data: unknown, timeout: number): GuestProcess {
    const encoded = Buffer.from(JSON.stringify(data)).toString("base64");
    if (encoded.length > 120_000) throw Error("Guest input too large");
    return { args: ["--input-type=module", "-e", source, encoded], timeout };
}

// Probe an unpredictable file created exclusively by the storage owner. Never adopt by name alone.
export async function verifyMount(provider: SandboxProvider, target: Instance, volume: Volume) {
    const name = ".pma-check-" + randomUUID();
    const value = randomUUID();
    const file = join(volume.path, name);
    await writeFile(file, value, { flag: "wx", mode: 0o644 });
    let checkedSkills = false;
    try {
        if (volume.skills) {
            await writeFile(join(volume.skills, name), value, { flag: "wx", mode: 0o644 });
            checkedSkills = true;
        }
        const output = await provider.execute(
            target,
            guestProcess(
                `import {readFileSync,openSync} from "node:fs";
                 import {networkInterfaces} from "node:os";
                 const name=JSON.parse(Buffer.from(process.argv[1],"base64"));
                 const data=readFileSync("/workspace/"+name);
                 if (Object.values(networkInterfaces()).flat().some(a=>a.family==="IPv6"&&!a.internal&&!a.address.startsWith("fe80:"))) throw Error("Unexpected IPv6 network");
                 if (${!!volume.skills}){
                     if(!data.equals(readFileSync("/skills/"+name))) throw Error("Incorrect skills mount");
                     try{openSync("/skills/"+name,"r+");throw Error("Writable skills mount")}
                     catch(e){if(e.code!=="EROFS")throw e}
                 }
                 process.stdout.write(data)`,
                name,
                10000,
            ),
        );
        if (output !== value) throw Error("Workspace identity not confirmed");
    } finally {
        await unlink(file);
        if (checkedSkills && volume.skills) await unlink(join(volume.skills, name));
    }
}

let program: Promise<string> | undefined;
export async function runGuest(
    provider: SandboxProvider,
    target: Instance,
    cwd: string,
    command: ToolCommand,
    deadline: number,
): Promise<Result> {
    const source = await (program ??= readFile(new URL("./guest.mjs", import.meta.url), "utf8"));
    const remaining = deadline - Date.now() - 500;
    if (remaining <= 500) return { text: "Deadline expired before dispatch.", isError: true };
    const timeoutMs = Math.min(remaining - 300, Number(command.arguments.timeout ?? 120) * 1000);
    const imageRead = command.name === "read";
    if (imageRead && !command.imageLimits) command = { ...command, imageLimits: DEFAULT_IMAGE_LIMITS };
    const process = guestProcess(source, { cwd, command, timeoutMs }, remaining);
    const raw = await provider.execute(target, { ...process, imageRead });
    const result = JSON.parse(raw);
    if (
        typeof result?.text !== "string" ||
        typeof result.isError !== "boolean" ||
        Buffer.byteLength(result.text) > 34000
    )
        throw Error("Invalid tool reply");
    const image = imageRead && !result.isError && readImage(result.image, command.imageLimits?.maxBytes);
    if (result.image !== undefined && !image)
        return { text: "Invalid or oversized image reply.", isError: true };
    return {
        ...(image && { image }),
        text: result.text,
        isError: result.isError,
        ...(result.isError && result.cwdUnavailable === true && { cwdUnavailable: true as const }),
    };
}
