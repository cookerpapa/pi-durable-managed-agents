import { WebSocket } from "ws";
import { MAX_SESSION_CLAIM_BATCH } from "./session-leases.ts";

type Destination = { sessionId: string; epoch: string };

export class WorkerRegistration {
    private readonly socket: WebSocket;
    private next = 0;
    private closed = false;
    private readonly pending = new Map<number, () => void>();
    private readonly timeoutMs: number;
    private readonly repair: () => void;

    constructor(socket: WebSocket, timeoutMs: number, repair: () => void) {
        this.socket = socket;
        this.timeoutMs = timeoutMs;
        this.repair = repair;
    }

    claim(members: Destination[]) {
        return this.send("claimed", members);
    }

    async reconnect(members: Destination[]) {
        const waiting = [];
        for (let i = 0; i < members.length; i += MAX_SESSION_CLAIM_BATCH)
            waiting.push(this.send("owned", members.slice(i, i + MAX_SESSION_CLAIM_BATCH)));
        if (waiting.length) {
            await Promise.all(waiting);
            if (!this.closed) this.repair();
        }
    }

    private send(kind: "claimed" | "owned", members: Destination[]): Promise<void> {
        if (this.closed || this.socket.readyState !== WebSocket.OPEN) return Promise.resolve();
        const batch = ++this.next;
        const ids = members.map(m => m.sessionId + "@" + m.epoch);
        this.socket.send(kind + ":" + batch + ":" + ids.join(","), error => {
            if (error) this.socket.terminate();
        });
        if (!ids.length) return Promise.resolve();
        return new Promise(resolve => {
            const finish = () => {
                clearTimeout(timer);
                this.pending.delete(batch);
                resolve();
            };
            const timer = setTimeout(finish, this.timeoutMs);
            this.pending.set(batch, finish);
        });
    }

    confirm(batch: number) {
        if (this.closed || !Number.isSafeInteger(batch) || batch < 1 || batch > this.next) return;
        const finish = this.pending.get(batch);
        if (finish) finish();
        else this.repair();
    }

    close() {
        this.closed = true;
        for (const finish of this.pending.values()) finish();
    }
}
