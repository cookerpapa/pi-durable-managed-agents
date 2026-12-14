import { timingSafeEqual } from "node:crypto";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { WebSocket, WebSocketServer } from "ws";

const maxFrame = 8 * 1024 * 1024;
const maxQueue = 16 * 1024 * 1024;
const leasePattern = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const heartbeat = 15_000;

function send(socket: WebSocket, data: string) {
    if (socket.readyState !== WebSocket.OPEN) return;
    if (socket.bufferedAmount > maxQueue || Buffer.byteLength(data) > maxFrame) return socket.terminate();
    socket.send(data, (error) => {
        if (error) socket.terminate();
    });
}

// An API replica subscribes once per lease, regardless of its browser count.
export class LivePublisher<T> {
    private server = new WebSocketServer({ noServer: true, maxPayload: 64, perMessageDeflate: false });
    private channels = new Map<string, Set<WebSocket>>();
    private readonly initial: (leaseId: string) => T | undefined;
    private readonly authorization: Buffer;
    private timer: NodeJS.Timeout;

    constructor(secret: string, initial: (leaseId: string) => T | undefined) {
        if (!secret) throw Error("Missing live stream secret");
        this.authorization = Buffer.from("Bearer " + secret);
        this.initial = initial;
        const waiting = new Set<WebSocket>();
        this.timer = setInterval(() => {
            for (const socket of this.server.clients) {
                if (waiting.has(socket)) socket.terminate();
                else if (socket.readyState === WebSocket.OPEN) {
                    waiting.add(socket);
                    socket.ping();
                }
            }
        }, heartbeat).unref();
        this.server.on("connection", (socket) => {
            const subscriptions = new Set<string>();
            const remove = (leaseId: string) => {
                subscriptions.delete(leaseId);
                const group = this.channels.get(leaseId);
                if (group?.delete(socket) && !group.size) this.channels.delete(leaseId);
            };
            socket.on("pong", () => waiting.delete(socket));
            socket.on("error", () => socket.terminate());
            socket.on("close", () => {
                waiting.delete(socket);
                for (const lease of subscriptions) remove(lease);
            });
            socket.on("message", (raw) => {
                const command = raw.toString(),
                    lease = command.slice(1);
                if (!leasePattern.test(lease)) return socket.terminate();
                if (command[0] === "-") return remove(lease);
                if (command[0] !== "+") return socket.terminate();
                const group = this.channels.get(lease) ?? new Set<WebSocket>();
                this.channels.set(lease, group);
                group.add(socket);
                subscriptions.add(lease);
                const value = this.initial(lease);
                if (value !== undefined) send(socket, JSON.stringify([lease, value]));
            });
        });
    }
    upgrade(req: IncomingMessage, socket: Duplex, head: Buffer) {
        const auth = Buffer.from(req.headers.authorization ?? "");
        if (
            req.url !== "/live" ||
            auth.length !== this.authorization.length ||
            !timingSafeEqual(auth, this.authorization)
        ) {
            socket.end("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n");
            return;
        }
        this.server.handleUpgrade(req, socket, head, (ws) => this.server.emit("connection", ws, req));
    }
    watched(lease: string) {
        return this.channels.has(lease);
    }
    publish(lease: string, value: T) {
        const group = this.channels.get(lease);
        if (!group) return;
        const data = JSON.stringify([lease, value]);
        for (const ws of group) send(ws, data);
    }
    close() {
        clearInterval(this.timer);
        for (const ws of this.server.clients) ws.terminate();
        this.server.close();
    }
}

type Channel<T> = {
    socket?: WebSocket;
    consumers: Map<string, (v: T) => void>;
    retry?: NodeJS.Timeout;
    timer?: NodeJS.Timeout;
};
export class LiveConnections<T> {
    private readonly secret: string;
    private readonly channels = new Map<string, Channel<T>>();
    constructor(secret: string) {
        if (!secret) throw Error("Missing live stream secret");
        this.secret = secret;
    }
    private connect(url: string, group: Channel<T>) {
        const socket = new WebSocket(url, {
            headers: { Authorization: "Bearer " + this.secret },
            handshakeTimeout: 4000,
            maxPayload: maxFrame,
            perMessageDeflate: false,
        });
        group.socket = socket;
        const reset = () => {
            clearTimeout(group.timer);
            group.timer = setTimeout(() => socket.terminate(), heartbeat * 3).unref();
        };
        socket.on("open", () => {
            reset();
            for (const id of group.consumers.keys()) send(socket, "+" + id);
        });
        socket.on("ping", reset);
        socket.on("error", () => socket.terminate());
        socket.on("message", (raw) => {
            if (socket !== group.socket) return;
            try {
                const [id, value] = JSON.parse(raw.toString());
                group.consumers.get(id)?.(value);
            } catch {
                socket.terminate();
            }
        });
        socket.on("close", () => {
            clearTimeout(group.timer);
            if (this.channels.get(url) !== group) return;
            group.retry = setTimeout(() => this.connect(url, group), 500).unref();
        });
    }
    subscribe(url: string, lease: string, receive: (value: T) => void) {
        const group: Channel<T> = this.channels.get(url) ?? { consumers: new Map() };
        group.consumers.set(lease, receive);
        if (!this.channels.has(url)) {
            this.channels.set(url, group);
            this.connect(url, group);
        } else if (group.socket) send(group.socket, "+" + lease);
        return () => {
            if (group.consumers.get(lease) !== receive) return;
            group.consumers.delete(lease);
            if (!group.consumers.size) {
                this.channels.delete(url);
                clearTimeout(group.retry);
                clearTimeout(group.timer);
                group.socket?.terminate();
            } else if (group.socket) send(group.socket, "-" + lease);
        };
    }
}
