import { BlockList } from "node:net";
import { expect, it } from "vitest";
import { publicEgress } from "../src/public-egress.ts";

it("matches the two public IPv4 policies and excludes private, local, metadata and operator ranges", () => {
    const { allow, deny } = publicEgress(["8.8.8.7/29", "9.9.9.9/32"]);
    const lists = [allow, deny].map((rules) => {
        const b = new BlockList();
        for (const rule of rules) {
            const [host, prefix] = rule.split("/");
            b.addSubnet(host, Number(prefix));
        }
        return b;
    });
    for (const ip of [
        "0.0.0.0",
        "10.1.2.3",
        "127.0.0.1",
        "100.64.0.1",
        "169.254.169.254",
        "192.168.127.254",
        "172.16.1.2",
        "168.63.129.16",
        "203.0.113.1",
        "198.18.0.1",
        "224.0.0.1",
        "255.255.255.255",
        "8.8.8.0",
        "8.8.8.7",
        "9.9.9.9",
    ])
        expect(
            lists.map((l) => l.check(ip)),
            ip,
        ).toEqual([false, true]);
    for (const ip of ["8.8.8.8", "9.9.9.8", "9.9.9.10", "1.1.1.1", "140.82.113.4"])
        expect(
            lists.map((l) => l.check(ip)),
            ip,
        ).toEqual([true, false]);
    for (const bad of ["0.0.0.0/0", "*", "10.0.0.0/33", "::/0", "10.0.0.1/32/0"])
        expect(() => publicEgress([bad])).toThrow();
});
