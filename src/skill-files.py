"""Bounded Skill discovery and publication. Never import or execute package code."""
import base64
import ctypes
import errno
import json
import os
import resource
import shutil
import stat
import sys
import tempfile
import uuid
from contextlib import ExitStack
from pathlib import Path

import yaml

resource.setrlimit(resource.RLIMIT_AS, (192 << 20, 192 << 20))
resource.setrlimit(resource.RLIMIT_CPU, (5, 6))
directory = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
stack = ExitStack()


def opened(parent, name, flags=directory):
    fd = os.open(name, flags, dir_fd=parent)
    stack.callback(os.close, fd)
    return fd


def require(condition):
    if not condition:
        raise ValueError()


def component(name):
    return (name not in ("", ".", "..", ".git") and name.isprintable()
            and "/" not in name and "\\" not in name and len(name.encode()) <= 255)


def skill_name(name):
    return (isinstance(name, str) and 0 < len(name) <= 64 and name == name.lower()
            and all(part.isalnum() for part in name.split("-")))


def subdir(parent, path, create=False):
    for part in path.split("/"):
        require(component(part))
        if create:
            try:
                os.mkdir(part, 0o755, dir_fd=parent)
            except FileExistsError:
                pass
        parent = opened(parent, part)
    return parent


def regular(folder, name, limit):
    # Pin the inode before opening it for reading, including when a Guest races a rename.
    fd = os.open(name, os.O_PATH | os.O_NOFOLLOW, dir_fd=folder)
    try:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_size <= limit)
        with open(f"/proc/self/fd/{fd}", "rb") as file:
            data = file.read(limit + 1)
        require(len(data) == info.st_size)
        return data, bool(info.st_mode & 0o111)
    finally:
        os.close(fd)


def metadata(folder, expected=None):
    body, _ = regular(folder, "SKILL.md", 1 << 17)
    text = body.decode("utf-8-sig").replace("\r\n", "\n")
    require(text.startswith("---\n"))
    header, sep, _ = (text[4:] + "\n").partition("\n---\n")
    require(sep and len(header) <= 16384)
    values = yaml.load(header, Loader=yaml.BaseLoader)
    require(isinstance(values, dict))
    name, description = values.get("name"), values.get("description")
    require(skill_name(name) and (expected is None or name == expected))
    require(isinstance(description, str) and 0 < len(description.strip()) <= 1024)
    return dict(name=name, description=" ".join(description.split()))


def scan(folder, scope):
    result = []
    with os.scandir(folder) as entries:
        for i, entry in enumerate(entries):
            if i >= 256:
                raise ValueError()
            if not skill_name(entry.name):
                continue
            try:
                fd = os.open(entry.name, directory, dir_fd=folder)
                try:
                    result.append(dict(**metadata(fd, entry.name), scope=scope))
                finally:
                    os.close(fd)
            except (OSError, ValueError, yaml.YAMLError, RecursionError):
                continue
    return sorted(result, key=lambda item: item["name"])


def workspace_files(fd, prefix="", depth=0):
    require(depth <= 10)
    with os.scandir(fd) as entries:
        for i, item in enumerate(entries):
            require(i < 256)
            require(component(item.name))
            path = prefix + item.name
            if item.is_dir(follow_symlinks=False):
                yield from workspace_files(opened(fd, item.name), path + "/", depth + 1)
            else:
                yield path, *regular(fd, item.name, 2 << 20)


def copy_package(dest, source):
    total = 0
    for i, (path, data, executable) in enumerate(source):
        total += len(data)
        parts = path.split("/")
        require(i < 128 and total <= 8 << 20 and len(data) <= 2 << 20
                and len(parts) <= 12 and all(map(component, parts)))
        file = dest / path
        file.parent.mkdir(parents=True, exist_ok=True)
        with file.open("xb") as stream:
            stream.write(data)
            stream.flush()
            os.fchmod(stream.fileno(), 0o755 if executable else 0o644)
            os.fsync(stream.fileno())
    for folder, _, _ in os.walk(dest, topdown=False):
        os.fsync(opened(None, folder))


def publish(stage, folder, name):
    # A concurrent empty directory, symlink or file also counts as a collision.
    rename = ctypes.CDLL(None, use_errno=True).renameat2
    if rename(-100, os.fsencode(stage), folder, name.encode(), 1):
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))
    os.fsync(folder)


def run(request):
    workspace, personal = request.get("workspace"), request.get("user")
    if request["action"] == "list":
        items = []
        for scope, path in (("workspace", workspace), ("user", personal)):
            if not path:
                continue
            try:
                root = opened(None, path)
                folder = subdir(root, ".agents/skills") if scope == "workspace" else root
                items.extend(scan(folder, scope))
            except (FileNotFoundError, NotADirectoryError):
                pass
        return dict(items=items)
    project = request["scope"] == "workspace"
    base = workspace if project else personal
    target = opened(None, base)
    if project:
        target = subdir(target, ".agents/skills", request["action"] == "install")
    if request["action"] == "remove":
        name = request["name"]
        require(skill_name(name))
        checked = opened(target, name)
        metadata(checked, name)
        retired = Path(base).parent / (".retired-" + str(uuid.uuid4()))
        # Move to private storage first. Never delete a non-Skill directory.
        os.rename(name, retired, src_dir_fd=target)
        try:
            require(os.path.samestat(os.fstat(checked), retired.lstat()))
        except Exception:
            publish(retired, target, name)
            raise
        os.fsync(target)
        shutil.rmtree(retired)
        return dict(name=name)
    require(request["action"] == "install")
    if "files" in request:
        source = ((f["path"], base64.b64decode(f["data"], validate=True), f["executable"]) for f in request["files"])
    else:
        source = workspace_files(subdir(opened(None, workspace), request["source"]))
    with tempfile.TemporaryDirectory(prefix=".skill-", dir=Path(base).parent) as temp:
        stage = Path(temp) / "package"
        stage.mkdir(mode=0o755)
        copy_package(stage, source)
        item = metadata(opened(None, stage))
        publish(stage, target, item["name"])
        return item


try:
    with stack:
        result = run(json.load(sys.stdin))
    print(json.dumps(dict(status=200, **result)))
except OSError as error:
    print(json.dumps(dict(status={errno.EEXIST:409, errno.ENOENT:404, errno.ELOOP:400,
                                 errno.ENOTDIR:400, errno.ENAMETOOLONG:400}.get(error.errno,503))))
except (ValueError, KeyError, TypeError, RecursionError, yaml.YAMLError):
    print('{"status":400}')
