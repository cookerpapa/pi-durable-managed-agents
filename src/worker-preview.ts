import { createServer } from "node:http";
import {
    ROOT_CONVERSATION_ID,
    LiveDoc,
    type CommitPublication,
    type EntryRecord,
    type LiveState,
} from "@earendil-works/pi-durable";
import { LivePublisher } from "./live-transport.ts";
import { displayEntry, historyWindow, visibleText, type TranscriptEntry } from "./transcript.ts";

export type DraftChange = { op: "append" | "replace"; text: string } | { op: "clear" };
export type Preview = {
    sessionId: string;
    seq: number;
    snapshot: boolean;
    entries: { seq: number; item: TranscriptEntry }[];
    draft?: DraftChange;
    omitted: number;
};
export type WorkerPreviewOptions = { host?: string; port?: number; secret: string };
type Raw = { seq: number; entry: EntryRecord };
const entries = (rows: Raw[]) =>
    rows.flatMap(({ seq, entry }) => {
        const item = displayEntry(entry);
        return item ? [{ seq, item }] : [];
    });
type PartialMessage = NonNullable<LiveState["generation"]>["message"];
const text = (partial?: PartialMessage) => (partial ? visibleText(partial.content) : "");

// Keep one oversized transcript from repeatedly breaking the shared Worker socket.
function bounded(frame: Preview) {
    let budget = 7 * 1024 * 1024;
    if (frame.draft && frame.draft.op !== "clear") {
        budget -= Buffer.byteLength(JSON.stringify(frame.draft));
        if (budget < 0) {
            frame.draft = { op: "clear" };
            frame.omitted = frame.seq;
        }
    }
    for (let i = frame.entries.length - 1; i >= 0; i--) {
        budget -= Buffer.byteLength(JSON.stringify(frame.entries[i])) + 1;
        if (budget < 0) {
            frame.omitted = Math.max(frame.omitted, frame.entries[i].seq);
            frame.entries = frame.entries.slice(i + 1);
            break;
        }
    }
    return frame;
}

class LeasePreview {
    private readonly sessionId: string;
    private readonly leaseId: string;
    private readonly publisher: LivePublisher<Preview>;
    private readonly valid: () => boolean;
    private readonly tail: Raw[] = [];
    private partial?: PartialMessage;
    private seq = 0;
    private omitted = 0;

    constructor(
        sessionId: string,
        leaseId: string,
        publisher: LivePublisher<Preview>,
        valid: () => boolean,
        initial?: LiveState,
    ) {
        this.sessionId = sessionId;
        this.leaseId = leaseId;
        this.publisher = publisher;
        this.valid = valid;
        this.partial = initial?.generation?.message;
    }

    snapshot(): Preview | undefined {
        if (!this.valid()) return;
        return bounded({
            sessionId: this.sessionId,
            seq: this.seq,
            snapshot: true,
            omitted: this.omitted,
            entries: entries(this.tail),
            draft: { op: "replace", text: text(this.partial) },
        });
    }

    advance({ seq, changes }: CommitPublication) {
        if (!this.valid()) return;
        this.seq = seq;
        const previous = this.partial;
        const added: Raw[] = [];
        for (const change of changes) {
            if (change.type === "entry" && change.value.conversationId === ROOT_CONVERSATION_ID) {
                const row = { seq, entry: change.value };
                added.push(row);
            } else if (
                change.type === "document" &&
                change.conversationId === ROOT_CONVERSATION_ID &&
                change.record.kind === LiveDoc.definition.kind
            ) {
                this.partial = change.kind === "retire" ? undefined : (change.value as LiveState).generation?.message;
            }
        }
        if (added.length) {
            added.sort((a, b) => a.entry.id - b.entry.id);
            for (const row of added) {
                this.tail.push(row);
                if (this.tail.length > historyWindow) this.omitted = this.tail.shift()!.seq;
            }
        }
        const partial = this.partial;
        if ((previous === partial && !added.length) || !this.publisher.watched(this.leaseId)) return;
        const omitted = this.omitted;
        setImmediate(() => {
            if (!this.valid() || !this.publisher.watched(this.leaseId)) return;
            const before = text(previous),
                after = text(partial);
            const draft: DraftChange | undefined =
                before === after
                    ? undefined
                    : !after
                      ? { op: "clear" }
                      : before && after.startsWith(before)
                        ? { op: "append", text: after.slice(before.length) }
                        : { op: "replace", text: after };
            const next = entries(added);
            if (!draft && !next.length) return;
            const frame = bounded({ sessionId: this.sessionId, seq, snapshot: false, entries: next, draft, omitted });
            if (frame.omitted === seq) {
                const snapshot = this.snapshot();
                if (snapshot) this.publisher.publish(this.leaseId, snapshot);
            } else this.publisher.publish(this.leaseId, frame);
        });
    }
}

export class WorkerPreviews {
    private readonly server = createServer((_req, res) => res.writeHead(404).end());
    private readonly leases = new Map<string, LeasePreview>();
    private readonly publisher: LivePublisher<Preview>;
    private readonly advertise: (lease: string, port: number) => void;
    private port = 0;

    constructor(
        options: WorkerPreviewOptions,
        advertise: (lease: string, port: number) => void,
        onError?: (error: unknown) => void,
    ) {
        this.advertise = advertise;
        this.publisher = new LivePublisher(options.secret, (id) => this.leases.get(id)?.snapshot());
        this.server.on("upgrade", (req, socket, head) => this.publisher.upgrade(req, socket, head));
        this.server.on("error", (error) => onError?.(error));
        this.server.listen(options.port ?? 0, options.host ?? "127.0.0.1", () => {
            const address = this.server.address();
            if (address && typeof address !== "string") {
                this.port = address.port;
                this.announce();
            }
        });
    }
    announce() {
        if (this.port) for (const lease of this.leases.keys()) this.advertise(lease, this.port);
    }
    attach(sessionId: string, lease: string, signal: AbortSignal, valid: () => boolean, initial?: LiveState) {
        signal.throwIfAborted();
        const preview = new LeasePreview(sessionId, lease, this.publisher, () => !signal.aborted && valid(), initial);
        this.leases.set(lease, preview);
        if (this.port) this.advertise(lease, this.port);
        signal.addEventListener(
            "abort",
            () => {
                this.leases.delete(lease);
                this.advertise(lease, 0);
            },
            { once: true },
        );
        return preview;
    }
    close() {
        this.publisher.close();
        this.server.close();
    }
}
