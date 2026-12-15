import { useEffect, useState } from "react";
import { BookOpen, Download, Folder, RefreshCw, Trash2, UserRound } from "lucide-react";
import { api, explain, Refusal } from "./feed.ts";
import type { SkillItem, SkillScope } from "../src/skill-source.ts";
import "./skills.css";

export default function Skills({ path, workspace }: { path: string; workspace: string }) {
    const [items, show] = useState<SkillItem[]>();
    const [issue, report] = useState("");
    const [revision, reload] = useState(0);
    const [adding, edit] = useState(false);
    const [scope, select] = useState<SkillScope>("workspace");
    const [remove, confirm] = useState<string>();
    const [busy, wait] = useState(false);
    useEffect(() => {
        const controller = new AbortController();
        api<{ items: SkillItem[] }>(path, undefined, controller.signal)
            .then((r) => {
                if (!controller.signal.aborted) show(r.items);
            })
            .catch((e) => {
                if (!controller.signal.aborted) report(explain(e));
            });
        return () => controller.abort();
    }, [path, revision]);

    async function change(body: object) {
        if (busy) return;
        wait(true);
        report("");
        try {
            await api(path, body);
            edit(false);
            select("workspace");
            confirm(undefined);
            reload((n) => n + 1);
        } catch (e) {
            const message: Record<number, string> = {
                400: "请检查来源和 SKILL.md 的名称及描述。目录不能包含符号链接。",
                404: "找不到指定目录、公开仓库或 SKILL.md。",
                409: "同名 Skill 已存在，或工作区状态已变化。请刷新列表。",
                413: "Skill 超出限制，每个文件最多 2 MiB，整个目录最多 128 个文件、8 MiB。",
                503: "未确认操作结果，请刷新查看。GitHub 可能暂时不可用。",
            };
            report(e instanceof Refusal ? (message[e.code] ?? explain(e)) : explain(e));
        } finally {
            wait(false);
        }
    }
    return (
        <div className="skills">
            {adding ? (
                <form
                    onSubmit={(e) => {
                        e.preventDefault();
                        const data = new FormData(e.currentTarget);
                        const ref = String(data.get("ref")).trim();
                        void change({
                            action: "install",
                            source: String(data.get("source")).trim(),
                            scope,
                            ...(ref && { ref }),
                        });
                    }}
                >
                    <label>
                        来源目录
                        <input
                            name="source"
                            required
                            maxLength={1024}
                            placeholder="anthropics/skills/skills/pdf"
                            autoFocus
                        />
                        <small>
                            支持公开 GitHub 目录链接、所有者/仓库/目录，或 /workspace/… 本地目录。目录应包含
                            SKILL.md。
                        </small>
                    </label>
                    <label>
                        GitHub 版本（可选）
                        <input name="ref" maxLength={160} placeholder="默认分支、标签或提交" />
                    </label>
                    <label>
                        安装范围
                        <select
                            name="scope"
                            value={scope}
                            onChange={(e) => select(e.target.value as SkillScope)}
                        >
                            <option value="workspace">当前工作区 · {workspace}</option>
                            <option value="user">当前空间内我的所有工作区</option>
                        </select>
                    </label>
                    <small>仅安装你信任的内容。Skill 可指导 Agent 在沙箱中执行脚本和访问网络。</small>
                    <div className="row">
                        <button
                            className="secondary"
                            disabled={busy}
                            type="button"
                            onClick={() => {
                                edit(false);
                                report("");
                                select("workspace");
                            }}
                        >
                            取消
                        </button>
                        <button className="primary" disabled={busy}>
                            {busy ? "正在安装…" : "确认安装"}
                        </button>
                    </div>
                </form>
            ) : (
                <>
                    <div className="row skill-head">
                        <div className="fill">工作区 · {workspace}</div>
                        <button
                            className="icon"
                            title="刷新 Skill 列表"
                            onClick={() => {
                                report("");
                                reload((n) => n + 1);
                            }}
                            disabled={busy}
                        >
                            <RefreshCw />
                        </button>
                        <button
                            className="primary"
                            disabled={busy}
                            onClick={() => {
                                edit(true);
                                report("");
                                confirm(undefined);
                            }}
                        >
                            <Download />
                            安装 Skill
                        </button>
                    </div>
                    {items?.length === 0 ? (
                        <div className="skill-empty">
                            <BookOpen />
                            <strong>还没有 Skill</strong>
                            <span>从 GitHub 或本地工作区安装，也可以请 Agent 创建。</span>
                        </div>
                    ) : (
                        (["workspace", "user"] as const).map((area) => {
                            const group = items?.filter((item) => item.scope === area);
                            if (!group?.length) return null;
                            return (
                                <section key={area}>
                                    <h3>
                                        {area === "workspace" ? <Folder /> : <UserRound />}
                                        {area === "workspace" ? "当前工作区" : "我的全部工作区"} ·{" "}
                                        {group.length}
                                    </h3>
                                    {group.map((item) => (
                                        <article className="skill-item" key={item.path}>
                                            <div className="row">
                                                <strong className="fill">{item.name}</strong>
                                                <button
                                                    aria-label={"卸载 " + item.path}
                                                    title="卸载"
                                                    disabled={busy}
                                                    onClick={() => confirm(item.path)}
                                                >
                                                    <Trash2 />
                                                </button>
                                            </div>
                                            <div>{item.description}</div>
                                            <code>{item.path}</code>
                                            {remove === item.path && (
                                                <div className="skill-confirm">
                                                    将删除整个 Skill 目录及其中的文件，影响
                                                    {area === "workspace"
                                                        ? "使用此工作区的所有会话"
                                                        : "当前空间内你的所有会话"}
                                                    。
                                                    <div className="row">
                                                        <button
                                                            disabled={busy}
                                                            onClick={() => confirm(undefined)}
                                                        >
                                                            取消
                                                        </button>
                                                        <button
                                                            className="primary danger"
                                                            disabled={busy}
                                                            onClick={() =>
                                                                change({
                                                                    action: "remove",
                                                                    scope: area,
                                                                    name: item.name,
                                                                })
                                                            }
                                                        >
                                                            确认卸载
                                                        </button>
                                                    </div>
                                                </div>
                                            )}
                                        </article>
                                    ))}
                                </section>
                            );
                        })
                    )}
                    <small>下次开始工作时自动加载。也可以让 Agent 立即刷新 Skill 目录。</small>
                </>
            )}
            {issue && (
                <p className="error" role="alert">
                    {issue}
                </p>
            )}
        </div>
    );
}
