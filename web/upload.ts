import { explain, Refusal } from "./feed.ts";

export const maxUpload = 256 * 1024 * 1024;

export function size(bytes: number) {
    if (bytes < 1024) return bytes + " B";
    const unit = Math.min(Math.floor(Math.log2(bytes) / 10), 4);
    return +(bytes / 1024 ** unit).toFixed(1) + " " + ["B", "KiB", "MiB", "GiB", "TiB"][unit];
}

export function upload(url: string, file: File, percent: (n: number) => void, signal: AbortSignal) {
    if (file.size > maxUpload) throw new Refusal(413);
    signal.throwIfAborted();
    return new Promise<string>((resolve, reject) => {
        const req = new XMLHttpRequest();
        req.open("POST", "/v1/" + url);
        req.responseType = "json";
        req.setRequestHeader("Content-Type", "application/octet-stream");
        req.upload.onprogress = (event) => {
            if (event.total) percent(Math.round((100 * event.loaded) / event.total));
        };
        const cancel = () => req.abort();
        signal.addEventListener("abort", cancel, { once: true });
        req.onloadend = () => {
            signal.removeEventListener("abort", cancel);
            if (req.status === 401) window.dispatchEvent(new Event("signed-out"));
            if (
                req.status === 201 &&
                req.response?.size === file.size &&
                typeof req.response.path === "string"
            )
                resolve(req.response.path);
            else reject(new Refusal(req.status === 201 ? 503 : req.status));
        };
        req.send(file);
    });
}

export function failure(error: unknown) {
    if (error instanceof Refusal) {
        switch (error.code) {
            case 400:
                return "请检查文件名和所在目录";
            case 404:
                return "工作区或目录已不存在";
            case 409:
                return "已有同名项目，已保留原文件";
            case 413:
                return "单个文件不能超过 256 MiB";
            case 507:
                return "工作区空间不足";
            case 0:
            case 503:
                return "无法确认上传结果，请刷新检查";
        }
    }
    return explain(error);
}
