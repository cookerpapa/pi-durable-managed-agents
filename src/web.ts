import { readFile } from "node:fs/promises";
import type { ServerResponse } from "node:http";

const root = new URL("../web/dist/", import.meta.url);

export async function serveWeb(path: string, res: ServerResponse, registration: boolean) {
    const page = path === "/";
    if (!page && !/^\/assets\/[a-zA-Z0-9_-]+\.(js|css)$/.test(path)) return false;
    let file;
    try {
        file = await readFile(new URL(page ? "index.html" : path.slice(1), root));
    } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
        throw error;
    }
    res.setHeader(
        "Content-Security-Policy",
        "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'; object-src 'none'",
    );
    res.setHeader("Referrer-Policy", "no-referrer");
    res.setHeader("X-Content-Type-Options", "nosniff");
    if (!page) res.setHeader("Cache-Control", "public, max-age=31536000, immutable");
    res.setHeader(
        "Content-Type",
        (page ? "text/html" : path.endsWith(".css") ? "text/css" : "text/javascript") + "; charset=utf-8",
    );
    res.end(page ? file.toString().replace("__REGISTRATION__", String(registration)) : file);
    return true;
}
