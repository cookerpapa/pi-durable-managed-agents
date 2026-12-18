import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { open } from "node:fs/promises";
import { join } from "node:path";
import assert from "node:assert/strict";
import { auditTools } from "./tool-trace.mjs";

const dir = process.argv[2];
const json = (name) => JSON.parse(readFileSync(join(dir, name + ".json"), "utf8"));
const {
    roots,
    toolTrace,
    rate = 0,
    lateReplies,
    order,
    seed,
    opening,
    start,
    end,
    n,
    seconds,
    workers,
    slots = n / workers,
    initial = slots,
    holdMs = 0,
    burstAt,
    memoryMiB,
    projectors,
    pace,
} = json("run");
const { drained, final, counts: mail } = json("final");
const round = (x) => Number(x.toFixed(3));
const total = (a) => a.reduce((u, v) => u + v, 0);
function dist(xs) {
    if (!xs.length) return { n: 0 };
    xs.sort((a, b) => a - b);
    const at = (q) => round(xs[Math.ceil(q * xs.length) - 1]);
    return { n: xs.length, mean: round(total(xs) / xs.length), p50: at(0.5), p95: at(0.95), p99: at(0.99), max: at(1) };
}
function counts(a) {
    const result = {};
    for (const k of a) result[k] = (result[k] ?? 0) + 1;
    return result;
}
const events = {};
for (const name of readdirSync(dir).filter((s) => s.endsWith(".ndjson"))) {
    const trace = await open(join(dir, name));
    try {
        for await (const line of trace.readLines()) {
            const e = JSON.parse(line);
            (events[e.type] ??= []).push(e);
        }
    } finally {
        await trace.close();
    }
}
const {
    guest = [],
    model = [],
    publish = [],
    project = [],
    commit = [],
    post = [],
    claim = [],
    renew = [],
    sample = [],
    db = [],
    sse = [],
    thermal = [],
    cancel = [],
} = events;
const inWindow = (t) => t >= start && t < end;
const timed = (e) => inWindow(e.t);
const after = (e) => e.t >= opening && e.t < end;
const cost = (e) => e.t - e.from;
const metric = (a, f = cost) => dist(a.filter(timed).map(f));
const rates = (a, key) => round(total(a.map((r) => (key ? r[key] : 1))) / seconds);
const sessions = new Map(roots.map((x) => [x.id, x.profile]));
const assignments = new Map();
for (const r of model) for (const call of r.calls) assignments.set(call.key, { ...call, sid: r.sid, done: r.done });
for (const g of guest) {
    const call = assignments.get(g.key);
    assert.ok(call, "Guest call without model origin");
    assert.equal(g.name, call.name);
    g.sid = call.sid;
    g.dispatched = g.from - call.done;
}
assert.equal(new Set(guest.map((x) => x.key)).size, guest.length, "Duplicate Guest execution");
const pg = new Map();
for (const r of project) for (let o = r.lo; o <= r.hi; o++) pg.set(r.p + "/" + o, r.t);
for (const e of publish) {
    const t = pg.get(e.p + "/" + e.o);
    assert.ok(t, "Missing projection");
    e.visibility = t - e.from;
}
const first = (list, key = "t") => {
    const result = new Map();
    for (const e of list) if (!result.has(e.sid) || result.get(e.sid) > e[key]) result.set(e.sid, e[key]);
    return result;
};
// A reactivated Turn may move to another Worker. Merge its claim timeline before matching handoffs.
claim.sort((a, b) => a.t - b.t);
const resumes = new Map();
for (const e of publish) {
    if (e.kind !== "work_parked") continue;
    const prior = claim.findLast((c) => c.sid === e.sid && c.t <= e.from);
    const next = claim.find((c) => c.sid === e.sid && c.t > e.from);
    if (next && prior && next.turn === prior.turn) resumes.set(e, next.t);
}
const claimed = first(claim),
    body = first([...model, ...cancel], "from");
const starts = post.filter((x) => x.kind === "start");
const offered = starts.filter((e) => e.due >= start);
const originLag = starts.filter((x) => claimed.has(x.sid)).map((x) => claimed.get(x.sid) - x.from);
const toModel = starts.filter((x) => body.has(x.sid)).map((x) => body.get(x.sid) - x.from);
function occupied(rows) {
    let sum = 0;
    const through = new Map();
    for (const { sid, from, t } of rows.slice().sort((a, b) => a.from - b.from)) {
        const lo = Math.max(through.get(sid) ?? start, from),
            hi = Math.min(end, t);
        if (hi <= lo) continue;
        sum += hi - lo;
        through.set(sid, hi);
    }
    return round(sum / 1000);
}
function profileStats(name) {
    const match = (e) => !name || (sessions.get(e.sid) ?? "child") === name;
    const p = publish.filter((e) => timed(e) && match(e));
    const m = model.filter((e) => timed(e) && match(e));
    const g = guest.filter((e) => inWindow(e.from) && match(e));
    const calls = m.flatMap((e) => e.calls);
    const toolResults = p.flatMap((e) => e.entries).filter((k) => k === "pi.tool-result");
    const commits = commit.filter((e) => timed(e) && match(e));
    const mAll = [...model, ...cancel].filter(match);
    const guestTime = occupied(guest.filter(match)),
        waitTime = occupied(mAll.map((e) => ({ ...e, t: e.firstAt ?? e.t })));
    const issues = publish
        .filter(match)
        .filter((e) => e.kind === "work_parked")
        .map((e) => ({ sid: e.sid, from: e.t, t: resumes.get(e) ?? end }));
    return {
        roots: roots.filter((r) => !name || r.profile === name).length,
        publishing: new Set(p.map((e) => e.sid)).size,
        commits: commits.length,
        commitMs: dist(commits.map(cost)),
        records: p.length,
        bytes: total(p.map((e) => e.bytes)),
        publishMs: dist(p.map(cost)),
        visibleMs: dist(p.map((e) => e.visibility)),
        drafts: p.filter((e) => e.draft).length,
        compact: p.flatMap((e) => e.entries).filter((t) => t === "pi.compaction").length,
        publishedPerSec: rates(p),
        MBPerSec: round(rates(p, "bytes") / 1e6),
        modelStarted: model.filter((e) => inWindow(e.from) && match(e)).length,
        modelCompleted: m.length,
        requestBytes: dist(m.map((e) => e.size)),
        modelMBPerSec: round(rates(m, "size") / 1e6),
        tokens: total(m.map((e) => e.tokens)),
        parallel: m.filter((e) => e.calls.length > 1).length,
        modelWaitSec: waitTime,
        parkedSec: occupied(issues),
        streamSec: occupied(mAll.filter((e) => e.firstAt).map((e) => ({ ...e, from: e.firstAt }))),
        guestSec: guestTime,
        commitSec: occupied(commit.filter(match)),
        calls: counts(calls.map((e) => e.name)),
        guests: g.length,
        guestPerSec: rates(g),
        images: g.filter((e) => e.image).length,
        toolStart: dist(g.map((e) => e.dispatched)),
        toolDuration: dist(g.filter(timed).map(cost)),
        unfinished: g.filter((e) => !timed(e)).length,
        results: toolResults.length,
        errors: total(p.map((e) => e.failed)),
        sleeping: p.filter((e) => e.state.includes("pi.tool/sleeping")).length,
        parks: p.filter((e) => e.kind === "work_parked").length,
    };
}
const roles = {};
for (const role of new Set(sample.map((e) => e.role))) {
    const rows = sample.filter((e) => timed(e) && e.role === role);
    if (rows.length < 2) continue;
    const a = rows[0],
        b = rows.at(-1);
    roles[role] = {
        cpu: round((1000 * (b.cpu - a.cpu)) / (b.t - a.t)),
        rssMiB: dist(rows.map((r) => r.rss / 1048576)),
        gcMsPerSec: round((1000 * (b.gc - a.gc)) / (b.t - a.t)),
        elu: dist(rows.map((r) => r.elu)),
        eventLoopP99ms: dist(rows.map((r) => r.lag)),
        poolWaiting: dist(rows.map((r) => r.poolWait ?? 0)),
    };
    if (role.startsWith("worker")) {
        const last = sample.filter((x) => x.role === role).at(-1);
        Object.assign(roles[role], {
            active: dist(rows.map((x) => x.active)),
            target: dist(rows.map((x) => x.target ?? slots)),
            maxOccupied: Math.max(...rows.map((x) => x.active + (x.reserved ?? 0))),
            memoryBlocked: rows.filter((x) => x.blocked).length,
            opens: last.harnessOpens,
            warmHits: last.warmHarnessHits,
            refresh: last.storageRefreshes,
            parks: last.parks,
            refreshFailures: last.refreshFailures,
        });
    }
}
const database = db.filter(timed);
const elapsed = (database.at(-1).t - database[0].t) / 1000;
const walPerSec = (database.at(-1).wal - database[0].wal) / elapsed;
const opens = guest.filter((e) => inWindow(e.from));
const glimpses = [];
for (let begin = start; begin < end; begin += 30000) {
    const middle = (rows) => rows.filter((e) => e.t >= begin && e.t < Math.min(begin + 30000, end));
    const a = middle(publish),
        g = middle(guest),
        b = middle(db),
        w = middle(sample).filter((e) => e.role.startsWith("worker"));
    const dt = Math.min(begin + 30000, end) - begin;
    const peakByTick = dist(b.map((r) => r.operations));
    glimpses.push({
        s: Math.round((begin - start) / 1000),
        records: round((a.length * 1000) / dt),
        guest: round((g.length * 1000) / dt),
        inflight: peakByTick.mean,
        modelBytes: dist(middle(model).map((x) => x.size)).mean,
        running: dist(b.map((x) => x.running)).mean,
        queued: dist(b.map((x) => x.queued)).mean,
        commit: dist(middle(commit).map(cost)).p95,
        start: dist(g.map((e) => e.dispatched)).p95,
        visible: dist(a.map((e) => e.visibility)).p95,
        rss: dist(w.map((x) => x.rss / 1048576)).mean,
        lag: dist(b.map((x) => x.lag)).mean,
        wal: b.length < 2 ? null : round(((b.at(-1).wal - b[0].wal) * 1000) / (b.at(-1).t - b[0].t) / 1048576),
    });
}
const diagnostic = [];
const stops = post.filter((e) => e.kind === "stop" && e.status === "requested");
for (const e of publish.filter((p) => p.failed)) {
    const tools = guest.filter((g) => g.sid === e.sid && g.from <= e.t);
    const timeout = tools.find((g) => g.ms * pace > 180000 && Math.abs(e.t - g.from - 180000) < 2500);
    const stopped = stops.find((g) => g.sid === e.sid && g.from <= e.t + 5 && e.t - g.from < 5000);
    diagnostic.push({
        n: e.failed,
        age: e.t - start,
        timeoutMs: timeout && round(e.t - timeout.from),
        guestPlanned: timeout?.ms,
        stopMs: stopped && round(e.t - stopped.from),
    });
}
const arrivalBuckets = [];
for (let t = start; t < end && rate; t += 10000) {
    const a = offered.filter((x) => x.due >= t && x.due < t + 10000);
    const complete = a.filter((x) => claimed.get(x.sid) < end);
    arrivalBuckets.push({
        s: round((t - start) / 1000),
        n: a.length,
        pending: a.length - complete.length,
        by100ms: complete.filter((x) => claimed.get(x.sid) - x.due <= 100).length,
        observed: dist(complete.map((x) => claimed.get(x.sid) - x.due)),
    });
}
const mature = offered.filter((x) => x.due < end - 30000);
const firstSnapshots = new Map();
for (const frame of sse) {
    if (frame.name !== "session.snapshot") continue;
    // The same connection can receive more snapshots when leases change.
    const key = frame.sid + "/" + frame.from;
    if (!firstSnapshots.has(key)) firstSnapshots.set(key, cost(frame));
}
const wakeBatch = model.filter((r) => r.burst);
const burstKeys = new Set(wakeBatch.flatMap((r) => r.calls.map((c) => c.key)));
const withinBurst = (e) => e.from >= burstAt && e.from < burstAt + 2000;
const reclaimed = [...resumes].filter(([e, t]) => timed(e) && t < end);
const summary = {
    initial,
    holdMs,
    memoryMiB,
    fastReclaims: reclaimed.filter(([e, t]) => t - e.t < 500).length,
    burst: burstAt && {
        responses: wakeBatch.length,
        spreadMs: dist(wakeBatch.map((r) => r.done - burstAt)),
        toolStart: dist(guest.filter((r) => burstKeys.has(r.key)).map((r) => r.dispatched)),
        commit: dist(commit.filter(withinBurst).map(cost)),
        after: dist(commit.filter((e) => e.from >= burstAt + 5000 && e.t < end).map(cost)),
    },

    glimpses,
    arrivalBuckets,
    diagnostic,
    order,
    estimatedCost: {
        workerCpu: round(
            total(
                Object.entries(roles)
                    .filter(([k]) => k.startsWith("worker"))
                    .map(([, r]) => r.cpu),
            ),
        ),
        workerMeanMiB: round(
            total(
                Object.entries(roles)
                    .filter(([k]) => k.startsWith("worker"))
                    .map(([, r]) => r.rssMiB.mean),
            ),
        ),
        walKiBPerRunningSecond: round(((walPerSec / 1024) * database.length) / total(database.map((r) => r.running))),
    },
    n,
    rate,
    slots,
    lateReplies,
    seconds,
    seed,
    mail,
    pace,
    workers,
    projectors,
    peakTemp: Math.max(...thermal.map((r) => r.temp)),
    drainSec: round((drained - end) / 1000),
    all: profileStats(),
    profiles: Object.fromEntries([...new Set(model.map((e) => e.profile))].map((name) => [name, profileStats(name)])),
    roles,
    timings: {
        postMs: dist(starts.map(cost)),
        postToClaim: dist(originLag),
        scheduledToClaim: dist(offered.filter((e) => claimed.has(e.sid)).map((e) => claimed.get(e.sid) - e.due)),
        scheduledToPost: dist(offered.map((e) => e.t - e.due)),
        matureToClaim: dist(mature.filter((x) => claimed.get(x.sid) < end).map((x) => claimed.get(x.sid) - x.due)),
        maturePending: mature.filter((x) => !(claimed.get(x.sid) < end)).length,
        freshReceiptToClaim: dist(mature.filter((x) => claimed.get(x.sid) < end).map((x) => claimed.get(x.sid) - x.t)),
        warmPost: dist(post.filter((x) => x.kind === "resume" && timed(x)).map(cost)),
        ackToProjected: metric(publish, (e) => e.visibility - cost(e)),
        unclaimedAtEnd: offered.filter((e) => !claimed.has(e.sid) || claimed.get(e.sid) >= end).length,
        postToModel: dist(toModel),
        driverDelay: dist(post.filter((e) => e.kind !== "resume").map((r) => r.from - r.due)),
        renew: metric(renew),
        project: metric(project),
        batch: metric(project, (r) => r.n),
        modelTimerDelay: metric(model, (e) => e.late),
        modelFirst: metric(model, (e) => e.firstAt - e.from),
        guestTimerDelay: metric(guest, (e) => cost(e) - e.ms * pace),
        stop: dist(post.filter((e) => e.kind === "stop").map(cost)),
        firstLiveSnapshot: dist([...firstSnapshots.values()]),
    },
    guestDurationMix: counts(
        opens.map((g) =>
            g.ms <= 100
                ? "fast"
                : g.ms < 400
                  ? "short"
                  : g.ms <= 600
                    ? "boundary"
                    : g.ms < 5000
                      ? "seconds"
                      : g.ms < 60000
                        ? "slow"
                        : "long",
        ),
    ),
    guestBytesMix: counts(
        opens.map((g) =>
            g.image
                ? "image"
                : g.bytes <= 1100
                  ? "small"
                  : g.bytes <= 8300
                    ? "medium"
                    : g.bytes <= 32000
                      ? "large"
                      : "tail",
        ),
    ),
    db: {
        walMiBPerSec: round(walPerSec / 1048576),
        checkpoints: database.at(-1).checkpoints - database[0].checkpoints,
        ...Object.fromEntries(
            [
                "running",
                "queued",
                "sleeping",
                "completed",
                "operations",
                "lag",
                "maxLag",
                "expired",
                "connections",
                "locks",
                "reminders",
            ].map((k) => [k, dist(database.map((e) => e[k]).filter(Number.isFinite))]),
        ),
        lateLag: database.slice(-5).map((r) => r.lag),
        drainedLag: db.at(-1).lag,
    },
    totals: {
        firstClaimed: starts.filter((e) => claimed.has(e.sid)).length,
        firstToModel: starts.filter((e) => body.has(e.sid)).length,
        coverage: new Set(publish.filter(after).map((e) => e.sid)).size,
        acceptedStops: post.filter((e) => e.kind === "stop" && e.status === "requested").length,
        sessions: final.length,
        turns: total(final.map((r) => r.turns)),
        modelSessions: body.size,
        posts: counts(post.map((r) => r.kind)),
        missed: counts((events.missed ?? []).map((r) => r.kind)),
        unsent: total((events.unsent ?? []).map((r) => r.count)),
        sse: counts(sse.filter(after).map((r) => r.name)),
        viewers: new Set(sse.map((r) => r.sid)).size,
        guest: guest.length,
        tools: counts(model.flatMap((r) => r.calls.map((c) => c.name))),
        toolErrors: total(publish.map((e) => e.failed)),
        duplicateGuest: 0,
        refused: commit.filter((e) => !e.ok).length,
        assignments: assignments.size,
        results: publish.flatMap((e) => e.entries).filter((k) => k === "pi.tool-result").length,
        publish: publish.length,
        project: total(project.map((r) => r.n)),
        projectionLockRetries: (events.lockRetry ?? []).length,
        runtimeErrors: (events.error ?? []).length,
    },
};
try {
    for (const stats of Object.values(roles)) {
        if (stats.maxOccupied !== undefined) assert(stats.maxOccupied <= slots, "Worker exceeded its hard limit");
    }
    if (toolTrace === 1) {
        const audit = auditTools({ model, guest, publish, post, claim, dispatchStopped: events.dispatchStopped });
        summary.toolAudit = audit;
        assert.equal(audit.proposed, audit.accepted + audit.beforeTask);
        assert.equal(audit.accepted, audit.platform + audit.guest + audit.beforeGuest);
        assert.equal(audit.results, summary.totals.results);
    } else {
        // Archived traces have no identities. Keep their original count checks strict.
        assert.equal(toolTrace, undefined, "Unsupported tool trace version");
        assert.equal(summary.totals.assignments, summary.totals.results, "Tool result count differs from model calls");
        assert.equal(
            summary.totals.guest,
            summary.totals.assignments - (summary.totals.tools.subagent ?? 0) - (summary.totals.tools.send_message ?? 0),
            "Expected one Guest start per workspace call",
        );
    }
    assert.equal(summary.totals.unsent, 0);
    assert.equal(summary.totals.refused, 0);
    assert.equal(summary.totals.publish, summary.totals.project);
    assert.equal(summary.totals.firstClaimed, roots.length);
    assert.equal(summary.db.drainedLag, 0);
    assert.equal(summary.totals.runtimeErrors, 0, "Runtime errors during workload");
} catch (error) {
    const failures = (events.error ?? []).map(({ role, t }) => ({ role, seconds: round((t - start) / 1000) }));
    const toolTaskUpdates = { pending: 0, terminal: 0 };
    for (const record of publish) {
        for (const state of record.state) {
            if (state === "pi.tool/pending") toolTaskUpdates.pending++;
            if (state === "pi.tool/terminal") toolTaskUpdates.terminal++;
        }
    }
    const diagnostic = { ...summary, check: error.message, failures, toolTaskUpdates };
    writeFileSync(join(dir, "report.failed.json"), JSON.stringify(diagnostic, null, 2) + "\n");
    throw error;
}
writeFileSync(join(dir, "report.json"), JSON.stringify(summary, null, 2) + "\n");
console.log(
    JSON.stringify(
        {
            rates: [summary.all.publishedPerSec, summary.all.MBPerSec],
            commitP95: summary.all.commitMs.p95,
            toolP95: summary.all.toolStart.p95,
            visibleP95: summary.all.visibleMs.p95,
            totals: summary.totals,
            toolAudit: summary.toolAudit,
        },
        null,
        2,
    ),
);
