import { createHash } from "node:crypto";
import { afterEach, expect, it, vi } from "vitest";
import { githubSkill, skillRequest } from "../src/skill-source.ts";

const commit = "b".repeat(40);
const text = "---\nname: demo\ndescription: Review\n---\nhello";
const sha = createHash("sha1")
    .update("blob " + text.length + "\0" + text)
    .digest("hex");
const file = { path: "skills/demo/SKILL.md", type: "blob", mode: "100644", size: text.length, sha };
afterEach(() => {
    vi.unstubAllGlobals();
});

it("only accepts a public repository or a pinned workspace-relative source", () => {
    expect(
        skillRequest({ action: "install", source: "https://github.com/example/skills/tree/v1/skills/demo/" }),
    ).toEqual({ action: "install", scope: "workspace", source: "example/skills/skills/demo", ref: "v1" });
    for (const source of [
        "/workspace",
        "/workspace/../other",
        "/workspace/./demo",
        "/skills/old",
        "https://example.com/repo",
        "https://github.com/user/repo/tree/main/../secret",
        "user/repo/../secret",
        "user/../x",
    ])
        expect(() => skillRequest({ action: "install", source })).toThrow();
    expect(() => skillRequest({ action: "remove", name: "../demo", scope: "user" })).toThrow();
    expect(() => skillRequest({ action: "install", source: "user/repo", scope: "session" })).toThrow();
});

it("resolves the ref once and checks only matching files from the immutable tree", async () => {
    const requests: string[] = [];
    const fetcher = vi.fn(async (url: string, options: RequestInit) => {
        requests.push(url);
        expect(options.redirect).toBe("error");
        expect(new Headers(options.headers).has("authorization")).toBe(false);
        if (url.endsWith("/commits/v1")) return new Response(commit);
        if (url.includes("/git/trees/"))
            return Response.json({ tree: [file, { path: "skills/else/bad", mode: "120000", type: "blob" }] });
        return new Response(text);
    });
    vi.stubGlobal("fetch", fetcher);
    const result = await githubSkill("example/skills/skills/demo", "v1");
    expect(requests).toEqual([
        "https://api.github.com/repos/example/skills/commits/v1",
        "https://api.github.com/repos/example/skills/git/trees/" + commit + "?recursive=1",
        "https://raw.githubusercontent.com/example/skills/" + commit + "/skills/demo/SKILL.md",
    ]);
    expect(result.files).toEqual([
        { path: "SKILL.md", data: Buffer.from(text).toString("base64"), executable: false },
    ]);
});
it("can recover a raw download failure by fetching the exact Git blob", async () => {
    const requests: string[] = [];
    const fetcher = vi.fn(async (url: string, options: RequestInit) => {
        requests.push(url);
        if (url.endsWith("/commits/HEAD")) return new Response(commit);
        if (url.includes("/git/trees/")) return Response.json({ tree: [file] });
        if (url.startsWith("https://raw.githubusercontent.com/"))
            throw new TypeError("temporary connection failure");
        expect(url).toBe("https://api.github.com/repos/example/skills/git/blobs/" + sha);
        expect(new Headers(options.headers).get("accept")).toBe("application/vnd.github.raw+json");
        return new Response(text);
    });
    vi.stubGlobal("fetch", fetcher);
    const result = await githubSkill("example/skills/skills/demo");
    expect(result.files).toHaveLength(1);
    expect(requests).toHaveLength(4);
});

it.each([
    { truncated: true },
    { mode: "120000" },
    { size: 3000000 },
    { sha: "0".repeat(40) },
    { path: "skills/demo/../../bad" },
])("refuses unsafe, incomplete or changed packages %j", async (mutation) => {
    vi.stubGlobal("fetch", async (url: string) =>
        url.includes("/commits/")
            ? new Response(commit)
            : url.includes("/git/trees/")
              ? Response.json({ truncated: "truncated" in mutation, tree: [{ ...file, ...mutation }] })
              : new Response(text),
    );
    await expect(githubSkill("example/skills/skills/demo")).rejects.toThrow();
});
