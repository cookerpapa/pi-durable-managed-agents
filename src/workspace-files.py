"""Fixed Linux helper for browsing a single volume and publishing a completed upload."""
import errno
import heapq
import json
import os
import stat
import sys

reply = os.fdopen(3, "w")
directory = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


def respond(status, **fields):
    json.dump(dict(status=status, **fields), reply)
    reply.close()


def valid(name):
    return (name not in ("", ".", "..") and "/" not in name and "\\" not in name
            and not any(ord(c) < 32 or ord(c) == 127 for c in name)
            and not any(0xd800 <= ord(c) <= 0xdfff for c in name))


def listing(folder, cursor):
    with os.scandir(folder) as entries:
        names = heapq.nsmallest(201, (item.name for item in entries if item.name > cursor and valid(item.name)))
    items = []
    for name in names[:200]:
        try:
            info = os.stat(name, dir_fd=folder, follow_symlinks=False)
        except FileNotFoundError:
            continue
        kind = "directory" if stat.S_ISDIR(info.st_mode) else "file" if stat.S_ISREG(info.st_mode) else "other"
        items.append(dict(name=name, kind=kind, size=info.st_size if kind == "file" else None))
    respond(200, items=items, after=names[199] if len(names) > 200 else None)


def run():
    root, operation, path, cursor = sys.argv[1:]
    parts = path.split("/") if path else []
    if not all(map(valid, parts)) or (not parts and operation != "list"):
        return respond(400)
    folder = os.open(root, directory)
    leaf = parts.pop() if operation != "list" else None
    for name in parts:
        child = os.open(name, directory, dir_fd=folder)
        os.close(folder)
        folder = child
    if operation == "list":
        return listing(folder, cursor)
    if operation == "publish":
        # FD 4 is an anonymous, synced file. FD 5 keeps the writer lock through publication.
        os.link("/proc/self/fd/4", leaf, dst_dir_fd=folder, follow_symlinks=True)
        os.fsync(folder)
        return respond(201)
    if operation != "download":
        return respond(400)
    pinned = os.open(leaf, os.O_PATH | os.O_NOFOLLOW, dir_fd=folder)
    info = os.fstat(pinned)
    if not stat.S_ISREG(info.st_mode):
        return respond(400)
    with open(f"/proc/self/fd/{pinned}", "rb") as source:
        left = info.st_size
        respond(200, size=left)
        while left:
            block = source.read(min(left, 262144))
            if not block:
                raise EOFError()
            sys.stdout.buffer.write(block)
            left -= len(block)


try:
    run()
except OSError as error:
    if reply.closed:
        sys.exit(1)
    respond({errno.EEXIST: 409, errno.ENOENT: 404, errno.ENOTDIR: 400, errno.ELOOP: 400,
             errno.ENAMETOOLONG: 400, errno.EACCES: 403, errno.ENOSPC: 507, errno.EDQUOT: 507}.get(error.errno, 503))
