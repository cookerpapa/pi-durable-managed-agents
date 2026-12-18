import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";

it.each(["pass", "runtime", "counts"])("reads trace chunks and preserves check outcomes (%s)", (kind) => {
    const failed = kind !== "pass";
    const dir = mkdtempSync(join(tmpdir(), "pma-report-"));
    try {
        const path = (name) => join(dir, name);
        const roots = [{ id: "s", profile: "chat" }];
        writeFileSync(path("run.json"), JSON.stringify({ roots, n: 1, workers: 1, opening: 0, start: 100, end: 5100, seconds: 5 }));
        writeFileSync(path("final.json"), JSON.stringify({ drained: 5200, final: [{ sid: "s", turns: 1 }] }));
        const events = [
            { type: "post", kind: "start", sid: "s", from: 0, t: 20, due: 0 },
            { type: "claim", sid: "s", t: 30 },
            { type: "db", operations: 0, queued: 0, checkpoints: 0, t: 110, wal: 0, lag: 1, running: 1 },
            { type: "publish", sid: "s", p: 0, o: 1, bytes: 100, failed: 0, entries: [], state: [], from: 120, t: 125 },
            { type: "project", p: 0, lo: 1, hi: 1, n: 1, from: 130, t: 140 },
            { type: "db", operations: 0, queued: 0, checkpoints: 0, t: 5000, wal: 1024, lag: 0, running: 0 },
        ];
        if (kind === "counts") {
            events[3].state = ["pi.tool/pending", "pi.tool/terminal"];
            events[3].entries = ["pi.tool-result"];
        }
        if (kind === "runtime") events.push({ type: "error", role: "projector0", t: 1100, message: "private".repeat(12000) });
        writeFileSync(path("trace.ndjson"), events.map((e) => JSON.stringify(e)).join("\n"));
        const script = fileURLToPath(new URL("./report.mjs", import.meta.url));
        const result = spawnSync(process.execPath, [script, dir], { encoding: "utf8" });
        expect(result.status, result.stderr).toBe(failed ? 1 : 0);
        expect(existsSync(path("report.json"))).toBe(!failed);
        expect(existsSync(path("report.failed.json"))).toBe(failed);
        const report = JSON.parse(readFileSync(path(failed ? "report.failed.json" : "report.json"), "utf8"));
        expect(report.all.visibleMs.p95).toBe(20);
        if (kind === "counts") {
            expect(report.check).toContain("Tool result count");
            expect(report.toolTaskUpdates).toEqual({ pending: 1, terminal: 1 });
        }
        if (kind === "runtime") expect(report.failures).toEqual([{ role: "projector0", seconds: 1 }]);
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});
