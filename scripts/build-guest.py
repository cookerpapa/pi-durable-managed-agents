"""Create a minimal Linux OCI guest from trusted host executables, without host config."""
import gzip
import hashlib
import json
import re
import shutil
import subprocess
import sys
import sysconfig
import tarfile
import tempfile
from pathlib import Path

out = Path(sys.argv[1]).resolve()
out.mkdir(mode=0o755, parents=True, exist_ok=False)
blobs = out / "blobs/sha256"
blobs.mkdir(parents=True)
arch = {"x86_64":"amd64", "aarch64":"arm64"}[subprocess.check_output(["uname","-m"], text=True).strip()]
assert subprocess.check_output(["node","-p","process.versions.node.split('.')[0]"],text=True).strip() == "24"

def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()

def add(data, kind):
    if not isinstance(data, bytes):
        data = json.dumps(data).encode()
    h = digest(data)
    (blobs / h[7:]).write_bytes(data)
    return dict(mediaType="application/vnd.oci.image."+kind, digest=h, size=len(data))

def owner(entry):
    entry.uid = entry.gid = 1000 if entry.name.startswith("./home/user") else 0
    entry.uname = entry.gname = ""
    if entry.isdir():
        entry.mode = 0o1777 if entry.name == "./tmp" else 0o755
    elif entry.isfile():
        entry.mode = 0o755 if entry.mode & 0o111 else 0o644
    return entry

def binary(root, src, dest):
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(src, dest)
    for line in subprocess.check_output(["ldd", src], text=True).splitlines():
        if "=> not found" in line:
            raise RuntimeError(f"Missing library for {src}: {line.strip()}")
        match = re.search(r"(/\S+)\s+\(", line)
        if match:
            lib = Path(match[1])
            target = root / lib.relative_to("/")
            if not target.exists():
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(lib, target)

def python_runtime(root):
    version = f"python{sys.version_info.major}.{sys.version_info.minor}"
    binary(root, sys.executable, root / "usr/bin" / version)
    (root / "usr/bin/python3").symlink_to(version)
    library = root / "usr" / sys.platlibdir / version
    library.mkdir(parents=True)
    stdlib = Path(sysconfig.get_path("stdlib")).resolve()
    for src in stdlib.iterdir():
        if src.stem not in sys.stdlib_module_names and not src.match("_sysconfigdata_*.py") and src.name != "LICENSE.txt":
            continue
        if not src.resolve().is_relative_to(stdlib):
            continue
        if src.is_dir():
            shutil.copytree(src, library / src.name, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"), symlinks=True)
        elif src.suffix in (".py", ".txt"):
            shutil.copy(src, library / src.name)
    for src in Path(sysconfig.get_config_var("DESTSHARED")).glob("*.so"):
        if src.name.split(".")[0] in sys.stdlib_module_names:
            binary(root, src, library / "lib-dynload" / src.name)

with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp) / "root"
    for directory in "dev proc sys etc workspace tmp run home/user bin usr/bin".split():
        (root / directory).mkdir(parents=True, exist_ok=True)
    (root/"etc/passwd").write_text("root:x:0:0:root:/root:/bin/bash\nuser:x:1000:1000:user:/home/user:/bin/bash\n")
    (root/"etc/group").write_text("root:x:0:\nuser:x:1000:\n")
    for cmd in "node bash sleep cat id pwd ls env cp mv rm mkdir touch head tail wc grep sed tr find date uname printf git".split():
        binary(root, shutil.which(cmd), root / ("usr/bin" if cmd == "node" else "bin") / cmd)
    python_runtime(root)
    (root/"bin/sh").symlink_to("bash")
    archive = Path(tmp)/"image.tar"
    with tarfile.open(archive,"w") as tar:
        tar.add(root,arcname=".",filter=owner)
    data=archive.read_bytes()
    layer=add(gzip.compress(data, compresslevel=2, mtime=0),"layer.v1.tar+gzip")
    config=add(dict(architecture=arch,os="linux",config=dict(Env=["PATH=/usr/bin:/bin","HOME=/home/user"],
        User="1000:1000",WorkingDir="/",Cmd=["/bin/sleep","infinity"]),rootfs=dict(type="layers",diff_ids=[digest(data)])),"config.v1+json")
    manifest=add(dict(schemaVersion=2,config=config,layers=[layer],mediaType="application/vnd.oci.image.manifest.v1+json"),"manifest.v1+json")
    manifest.update(annotations={"org.opencontainers.image.ref.name":"managed-guest:v1"},platform=dict(architecture=arch,os="linux"))
    (out/"index.json").write_text(json.dumps(dict(schemaVersion=2,manifests=[manifest])))
    (out/"oci-layout").write_text(json.dumps(dict(imageLayoutVersion="1.0.0")))
