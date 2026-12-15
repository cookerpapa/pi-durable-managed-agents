import { isIPv4 } from "node:net";
import { networkInterfaces } from "node:os";

// Exclude non-public destinations, cloud service addresses and the network of each host interface.
const internal = [
    "0.0.0.0/8",
    "10.0.0.0/8",
    "100.64.0.0/10",
    "127.0.0.0/8",
    "169.254.0.0/16",
    "172.16.0.0/12",
    "192.0.0.0/24",
    "192.0.2.0/24",
    "192.88.99.0/24",
    "192.168.0.0/16",
    "198.18.0.0/15",
    "198.51.100.0/24",
    "203.0.113.0/24",
    "224.0.0.0/4",
    "240.0.0.0/4",
    "168.63.129.16/32",
];

function prefix(value: number, bits: number) {
    return [24, 16, 8, 0].map((shift) => (value >>> shift) & 255).join(".") + "/" + bits;
}

export function publicEgress(extra: readonly string[] = []) {
    const local = Object.values(networkInterfaces()).flatMap((list) =>
        (list ?? []).filter((x) => x.family === "IPv4").map((x) => x.cidr ?? x.address + "/32"),
    );
    const blocked = [...internal, ...local, ...extra].map((entry) => {
        const [ip, mask, ...rest] = entry.split("/");
        if (!isIPv4(ip) || !/^(?:[0-9]|[12][0-9]|3[0-2])$/.test(mask) || rest.length)
            throw Error("Expected an IPv4 CIDR in PMA_SANDBOX_DENY_CIDRS");
        const size = 2 ** (32 - Number(mask));
        const value = ip.split(".").reduce((n, octet) => n * 256 + Number(octet), 0);
        const start = Math.floor(value / size) * size;
        return { start, end: start + size };
    });
    const allow: string[] = [],
        deny: string[] = [];
    function split(start: number, bits: number) {
        const mid = 2 ** (31 - bits),
            end = start + 2 * mid;
        if (blocked.some((range) => range.start <= start && range.end >= end)) deny.push(prefix(start, bits));
        else if (!blocked.some((range) => range.start < end && start < range.end))
            allow.push(prefix(start, bits));
        else {
            split(start, bits + 1);
            split(start + mid, bits + 1);
        }
    }
    split(0, 0);
    if (!allow.length) throw Error("Empty public egress set would disable filtering");
    return { allow, deny };
}
