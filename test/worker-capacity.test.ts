import { describe, expect, it } from "vitest";
import { WorkerCapacity, waitResidency, type Load } from "../src/worker-capacity.ts";

const cool: Load = { utilization: 0.3, lagMs: 12, memory: 0.4 };

describe("Worker admission", () => {
    it("rejects impossible initial and hard capacities", () => {
        for (const [hard, initial] of [
            [0, 0],
            [10, -1],
            [10, 11],
            [10, 1.5],
            [Infinity, 1],
        ]) {
            expect(() => new WorkerCapacity(hard, initial)).toThrow("capacity");
        }
    });

    it("leaves fixed capacity unchanged under CPU load", () => {
        const fixed = new WorkerCapacity(128);
        for (let i = 0; i < 10; i++) fixed.sample(128, 8, { ...cool, utilization: 1 });
        expect(fixed.target).toBe(128);
        expect(fixed.canReclaim(128)).toBe(true);
        expect(fixed.available(126, 8)).toBe(2);
    });

    it("grows only near saturation, gives growth priority and caps a partial step", () => {
        const capacity = new WorkerCapacity(145, 128);
        for (let i = 0; i < 8; i++) capacity.sample(100, 8, cool);
        expect(capacity.target).toBe(128);
        for (let i = 0; i < 2; i++) capacity.sample(128, 8, cool);
        expect(capacity.canReclaim(128)).toBe(false);
        capacity.sample(128, 8, { ...cool, memory: 0.72 });
        expect(capacity.canReclaim(128)).toBe(true);
        capacity.sample(128, 8, cool);
        expect(capacity.target).toBe(128);
        for (let i = 0; i < 2; i++) capacity.sample(128, 8, cool);
        expect(capacity.target).toBe(144);
        expect(capacity.available(128, 8)).toBe(8);
        for (let i = 0; i < 8; i++) capacity.sample(144, 8, cool);
        expect(capacity.target).toBe(145);
        expect(capacity.canReclaim(145)).toBe(true);
        expect(capacity.available(145, 8)).toBe(0);
    });

    it.each([{ utilization: 0.85 }, { lagMs: 35 }])(
        "shrinks on sustained pressure %j without evicting surplus work",
        (pressure) => {
            const capacity = new WorkerCapacity(512, 128);
            for (let i = 0; i < 6; i++) capacity.sample(capacity.target, 8, cool);
            expect(capacity.target).toBe(160);
            const hot = { ...cool, ...pressure };
            for (let i = 0; i < 2; i++) capacity.sample(158, 8, hot);
            expect(capacity.available(158, 8)).toBe(2);
            capacity.sample(158, 8, hot);
            expect(capacity.target).toBe(144);
            expect(capacity.available(158, 8)).toBe(0);
            expect(capacity.canReclaim(158)).toBe(false);
            for (let i = 0; i < 9; i++) capacity.sample(158, 8, hot);
            expect(capacity.target).toBe(128);
        },
    );

    it("immediately blocks memory pressure and resumes below the lower threshold", () => {
        const capacity = new WorkerCapacity(512, 128);
        for (const memory of [0.85, 0.84, 0.8]) {
            capacity.sample(32, 8, { ...cool, memory });
            expect(capacity.available(32, 8)).toBe(0);
            expect(capacity.canReclaim(128)).toBe(false);
        }
        capacity.sample(32, 8, { ...cool, memory: 0.79 });
        expect(capacity.available(32, 8)).toBe(8);
    });

    it("does not mistake a tool deadline for a distant fixed wake", () => {
        const wait = { signal: true, at: 120000, since: 1000 };
        expect(waitResidency(wait, 1500, 1100)).toBe(1400);
        expect(waitResidency(wait, 1500, 2700)).toBe(0);
        expect(waitResidency({ ...wait, signal: false }, 1500, 1100)).toBe(0);
        expect(waitResidency({ ...wait, signal: false, at: 6000 }, 1500, 1100)).toBe(1400);
    });
});
