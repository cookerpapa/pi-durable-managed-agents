import type { ImageContent } from "@earendil-works/pi-ai";
import { DEFAULT_IMAGE_LIMITS } from "@earendil-works/pi-durable/tools";

// Only the Guest decodes pixels. Bound the data and verify the declared raster format at ingress.
export function readImage(value: unknown, limit = DEFAULT_IMAGE_LIMITS.maxBytes): ImageContent | undefined {
    if (!value || typeof value !== "object") return;
    const { type, mimeType, data } = value as ImageContent;
    if (
        type !== "image" ||
        typeof data !== "string" ||
        !data.length ||
        data.length > Math.min(limit, DEFAULT_IMAGE_LIMITS.maxBytes) ||
        data.length % 4
    )
        return;
    const bytes = Buffer.from(data, "base64");
    if (bytes.toString("base64") !== data) return;
    switch (mimeType) {
        case "image/png":
            if (
                bytes.length < 33 ||
                bytes.readUInt32BE(0) !== 0x89504e47 ||
                bytes.readUInt32BE(4) !== 0x0d0a1a0a ||
                bytes.toString("latin1", 12, 16) !== "IHDR"
            )
                return;
            break;
        case "image/jpeg":
            if (bytes.length < 4 || bytes.readUInt16BE(0) !== 0xffd8 || bytes[2] !== 255) return;
            break;
        case "image/webp":
            if (bytes.toString("latin1", 0, 4) !== "RIFF" || bytes.toString("latin1", 8, 12) !== "WEBP")
                return;
            break;
        case "image/gif":
            if (!["GIF87a", "GIF89a"].includes(bytes.toString("latin1", 0, 6))) return;
            break;
        default:
            return;
    }
    return { type, mimeType, data };
}
