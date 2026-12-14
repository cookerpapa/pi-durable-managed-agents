"""Verify termination of this BoxLite box's Linux PID namespace before removal."""
import os
import select
import signal
import sys
from pathlib import Path

box = Path(sys.argv[1]).resolve(strict=True)
log = box / "shim.stderr"
log.stat()
sockets = os.fsencode(box / "sockets")
guards = []
for proc in Path("/proc").glob("[0-9]*"):
    try:
        if proc.stat().st_uid != os.getuid():
            continue
        if (proc / "comm").read_text().strip() != "bwrap":
            continue
        cmd = (proc / "cmdline").read_bytes().split(b"\0")
        if b"--unshare-pid" not in cmd or sockets not in cmd:
            continue
        fd = os.pidfd_open(int(proc.name))
        # The SDK can reap the outer bwrap supervisor while its detached namespace is still alive.
        if not (proc / "fd/2").samefile(log):
            raise RuntimeError("unverified BoxLite supervisor")
        if (proc / "comm").read_text().strip() != "bwrap":
            raise RuntimeError("unrecognized BoxLite supervisor")
        ns = next(x.split()[1:] for x in (proc / "status").read_text().splitlines() if x.startswith("NSpid:"))
        if len(ns) > 1 and ns[-1] == "1":
            guards.append(fd)
    except (FileNotFoundError, ProcessLookupError):
        continue
for fd in guards:
    try:
        signal.pidfd_send_signal(fd, signal.SIGKILL)
    except ProcessLookupError:
        pass
for fd in guards:
    waiter = select.poll()
    waiter.register(fd, select.POLLIN)
    if not waiter.poll(5000):
        raise RuntimeError("BoxLite namespace did not terminate")
