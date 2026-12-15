import type { Session } from "./model.ts";

export function sessionTree(sessions: Session[]) {
    const nodes = new Map(sessions.map((s) => [s.sessionId, s]));
    const children = new Map<string, Session[]>();
    const roots: Session[] = [];
    for (const s of sessions) {
        const parent = s.parentSessionId;
        if (!parent || !nodes.has(parent)) roots.push(s);
        else {
            const group = children.get(parent) ?? [];
            group.push(s);
            children.set(parent, group);
        }
    }
    const addresses = new Map<string, string>();
    for (const root of roots) {
        const family = [root];
        addresses.set(root.sessionId, "main");
        for (const member of family) {
            const base = member === root ? "" : addresses.get(member.sessionId);
            for (const child of children.get(member.sessionId) ?? []) {
                family.push(child);
                addresses.set(child.sessionId, base + "/" + child.agentName);
            }
        }
    }
    return { nodes, children, roots, addresses };
}

export type SessionTree = ReturnType<typeof sessionTree>;
export type Navigation = {
    current: Session;
    sessionPath?: string;
    tree: SessionTree;
    open: (id: string) => void;
};

export function agentLink(nav: Navigation, id?: string, child = false) {
    if (!id || id === nav.current.sessionId) return;
    const member = nav.tree.nodes.get(id);
    if (!member || member.rootSessionId !== nav.current.rootSessionId) return;
    if (child && member.parentSessionId !== nav.current.sessionId) return;
    return { address: nav.tree.addresses.get(id), open: () => nav.open(id) };
}

export function replaceFamily(sessions: Session[], members: Session[]) {
    const root = members[0].rootSessionId;
    const updated = sessions.filter((s) => s.rootSessionId !== root).concat(members);
    return updated.sort(
        (a, b) =>
            (b.lastActiveAt ?? "").localeCompare(a.lastActiveAt ?? "") ||
            a.sessionId.localeCompare(b.sessionId),
    );
}
