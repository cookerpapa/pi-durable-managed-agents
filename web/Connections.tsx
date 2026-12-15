import { useEffect, useState } from "react";
import { Check, Plug, Plus, RefreshCw, Trash2 } from "lucide-react";
import { api, explain, Refusal } from "./feed.ts";
import "./skills.css";
import "./connections.css";

type Connection = {
    id: string;
    name: string;
    endpoint: string;
    authenticated: boolean;
    tools: string[];
    enabled: boolean;
};
type Catalog = { connections: Connection[] };

export default function Connections({ path, workspace }: { path: string; workspace: string }) {
    const [items, show] = useState<Connection[]>();
    const [error, report] = useState("");
    const [adding, edit] = useState(false);
    const [remove, confirm] = useState<string>();
    const [busy, wait] = useState(false);
    useEffect(() => {
        const controller = new AbortController();
        api<Catalog>(path, undefined, controller.signal)
            .then((result) => {
                if (!controller.signal.aborted) show(result.connections);
            })
            .catch((e) => {
                if (!controller.signal.aborted) report(explain(e));
            });
        return () => controller.abort();
    }, [path]);

    async function change(body: object) {
        if (busy) return;
        wait(true);
        report("");
        try {
            const result = await api<Catalog>(path, body);
            show(result.connections);
            edit(false);
            confirm(undefined);
        } catch (e) {
            const reasons: Record<number, string> = {
                400: "请检查连接名称和 HTTPS 地址，地址不能包含凭证、端口或查询参数。",
                409: "连接名称已存在，请换一个名称。",
                413: "远端工具目录太大，无法载入。",
                422: "没有发现可用的 MCP 工具。",
                502: "无法读取工具目录，请检查公网地址、访问令牌和服务状态。",
            };
            report(e instanceof Refusal ? (reasons[e.code] ?? explain(e)) : explain(e));
        } finally {
            wait(false);
        }
    }
    return (
        <div className="skills connections">
            {adding ? (
                <form
                    autoComplete="off"
                    onSubmit={(event) => {
                        event.preventDefault();
                        const data = new FormData(event.currentTarget);
                        void change({
                            action: "add",
                            name: String(data.get("name")).trim(),
                            endpoint: String(data.get("endpoint")).trim(),
                            token: String(data.get("token")).trim(),
                        });
                    }}
                >
                    <label>
                        连接名称
                        <input
                            name="name"
                            placeholder="gitlab"
                            required
                            maxLength={20}
                            pattern="[a-z][a-z0-9_]{0,19}"
                            autoFocus
                        />
                        <small>小写字母开头，可用小写字母、数字和下划线。</small>
                    </label>
                    <label>
                        服务地址
                        <input
                            name="endpoint"
                            type="url"
                            placeholder="https://example.com/mcp"
                            required
                            maxLength={2048}
                        />
                        <small>仅支持公网 HTTPS 的 Streamable HTTP 服务。请勿在地址中填写密钥。</small>
                    </label>
                    <label>
                        访问令牌（可选）
                        <input
                            type="password"
                            autoComplete="new-password"
                            name="token"
                            placeholder="Bearer Token"
                            maxLength={4096}
                        />
                        <small>只连接信任的服务。保存时会向该服务发送令牌以读取工具目录。</small>
                    </label>
                    <small>保存后默认关闭。你可以在每个工作区单独授权。</small>
                    <div className="row">
                        <button
                            type="button"
                            className="secondary"
                            disabled={busy}
                            onClick={() => {
                                edit(false);
                                report("");
                            }}
                        >
                            取消
                        </button>
                        <button className="primary" disabled={busy}>
                            {busy ? "正在读取工具…" : "保存连接"}
                        </button>
                    </div>
                </form>
            ) : (
                <>
                    <div className="row skill-head">
                        <strong className="fill">工作区 · {workspace}</strong>
                        <button
                            className="primary"
                            disabled={busy}
                            onClick={() => {
                                edit(true);
                                confirm(undefined);
                                report("");
                            }}
                        >
                            <Plus />
                            添加连接
                        </button>
                    </div>
                    {!items && !error && <small>正在读取连接…</small>}
                    {items?.length === 0 && (
                        <div className="skill-empty">
                            <Plug />
                            <strong>还没有 MCP 连接</strong>
                            <span>添加个人连接后，在需要的工作区分别授权。</span>
                        </div>
                    )}
                    {items?.map((c) => (
                        <section key={c.id} className="skill-item">
                            <div className="row">
                                <strong>{c.name}</strong>
                                {c.enabled && (
                                    <span className="granted">
                                        <Check />
                                        已授权
                                    </span>
                                )}
                                <span className="fill" />
                                <button
                                    title={"刷新工具 " + c.name}
                                    disabled={busy}
                                    onClick={() => change({ action: "refresh", id: c.id })}
                                >
                                    <RefreshCw />
                                </button>
                                <button
                                    title={"删除连接 " + c.name}
                                    disabled={busy}
                                    onClick={() => confirm(c.id)}
                                >
                                    <Trash2 />
                                </button>
                            </div>
                            <small>{c.endpoint}</small>
                            <div className="row mcp-grant">
                                <span className="fill">{c.authenticated ? "令牌认证" : "无需令牌"}</span>
                                <button
                                    disabled={busy}
                                    className={c.enabled ? "secondary" : "primary"}
                                    onClick={() =>
                                        change({ action: c.enabled ? "revoke" : "grant", id: c.id })
                                    }
                                >
                                    {c.enabled ? "撤销当前授权" : "授权此工作区"}
                                </button>
                            </div>
                            <details>
                                <summary>{c.tools.length} 个工具</summary>
                                {c.tools.map((t) => (
                                    <code key={t}>{t}</code>
                                ))}
                            </details>
                            {remove === c.id && (
                                <div className="skill-confirm">
                                    删除连接将撤销所有工作区对它的授权。已发出的请求仍可能完成。
                                    <div className="row">
                                        <button disabled={busy} onClick={() => confirm(undefined)}>
                                            取消
                                        </button>
                                        <button
                                            className="danger"
                                            disabled={busy}
                                            onClick={() => change({ action: "delete", id: c.id })}
                                        >
                                            确认删除连接
                                        </button>
                                    </div>
                                </div>
                            )}
                        </section>
                    ))}
                    <small>
                        授权后，当前工作区的会话、子 Agent
                        和定时任务在下次启动时可以使用这些工具。撤权立即阻止新调用。已发出的请求仍可能完成。
                    </small>
                </>
            )}
            {error && (
                <p className="issue" role="alert">
                    {error}
                </p>
            )}
        </div>
    );
}
