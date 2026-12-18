import { createWriteStream, readFileSync } from "node:fs";
import { monitorEventLoopDelay, performance, PerformanceObserver } from "node:perf_hooks";
import { once } from "node:events";
import { join } from "node:path";

export const now = () => Number(process.hrtime.bigint()) / 1e6;
export function meter(dir, role, state = () => ({})) {
    const stream = createWriteStream(join(dir, role + ".ndjson"), { flags: "wx", mode: 0o600 });
    const write = (type, data) => stream.write(JSON.stringify({ type, t: now(), ...data }) + "\n");
    const lag = monitorEventLoopDelay({ resolution: 10 });
    let gc = 0;
    const observer = new PerformanceObserver((batch) => {
        for (const entry of batch.getEntries()) gc += entry.duration;
    });
    observer.observe({ entryTypes: ["gc"] });
    let prev = performance.eventLoopUtilization();
    function tick() {
        const { user, system } = process.cpuUsage(),
            { rss, heapUsed } = process.memoryUsage();
        const elu = performance.eventLoopUtilization(prev).utilization;
        prev = performance.eventLoopUtilization();
        write("sample", {
            role,
            cpu: (user + system) / 1e6,
            rss,
            heapUsed,
            gc,
            elu,
            lag: lag.percentile(99) / 1e6,
            ...state(),
        });
        lag.reset();
    }
    lag.enable();
    const timer = setInterval(tick, 1000);
    tick();
    return {
        write,
        async close() {
            clearInterval(timer);
            tick();
            observer.disconnect();
            lag.disable();
            stream.end();
            await once(stream, "close");
        },
    };
}
export function config() {
    return JSON.parse(readFileSync(process.env.PMA_MIX_CONFIG, "utf8"));
}
