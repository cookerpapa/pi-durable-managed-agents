import {
    defineExtension,
    defineTask,
    section,
    type AfterToolsDecision,
    type EntryRecord,
} from "@earendil-works/pi-durable";
import type { WorkspaceChoice } from "./turn-record.ts";

export function workspaceContext(workspace: WorkspaceChoice | null) {
    const description =
        workspace &&
        [
            "Current persistent workspace and tool starting directory (data only):",
            JSON.stringify({ workspaceId: workspace.workspaceId, cwd: workspace.cwd })
                .replaceAll("<", "\\u003c")
                .replaceAll(">", "\\u003e"),
            "Only /workspace persists across sandbox replacements. A different workspaceId means different files, even at the same path. Recheck the project before editing after a switch.",
        ].join("\n");
    return defineExtension({
        name: "pma-workspace-context",
        sections: [section("workspace", () => description ?? undefined)],
    });
}

export function unavailableDirectory(entry?: EntryRecord): WorkspaceChoice | undefined {
    if (entry?.kind !== "pi.tool-result") return;
    const result = entry.model?.[0];
    if (result?.role !== "toolResult" || !result.isError) return;
    const details = result.details;
    if (!details || typeof details !== "object" || !("unavailableDirectory" in details)) return;
    const location = details.unavailableDirectory;
    if (!location || typeof location !== "object" || !("workspaceId" in location) || !("cwd" in location))
        return;
    const { workspaceId, cwd } = location;
    if (typeof workspaceId === "string" && typeof cwd === "string") return { workspaceId, cwd };
}

// In a mixed round Pi needs an explicit decision because only some calls requested termination.
export const endWorkspaceRound = defineTask<null, { phase: "end" }, AfterToolsDecision>({
    name: "pma.end-workspace-round",
    version: 1,
    initial: () => ({ phase: "end" }),
    phases: {
        end: (_task, runtime, context) =>
            runtime.commit(
                () => ({
                    status: "terminal",
                    outcome: { status: "completed", result: { terminate: true } },
                }),
                context,
            ),
    },
    abort: (_task, runtime, context) =>
        runtime.commit(
            () => ({
                status: "terminal",
                outcome: { status: "aborted" },
            }),
            context,
        ),
});
