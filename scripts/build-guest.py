"""Create a minimal Linux OCI guest from trusted host executables, without host config."""
import gzip
import hashlib
import json
import os
import zipfile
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

def development_tools(root):
    git = Path(subprocess.check_output(["git", "--exec-path"], text=True).strip())
    binary(root, git/"git-remote-http", root/"usr/lib/git-core/git-remote-http")
    (root/"usr/lib/git-core/git-remote-https").symlink_to("git-remote-http")
    shutil.copytree("/usr/share/git-core/templates", root/"usr/share/git-core/templates")
    ca = root/"etc/ssl/certs/ca-certificates.crt"
    ca.parent.mkdir(parents=True)
    certs = sorted(Path("/usr/share/ca-certificates/mozilla").glob("*.crt"))
    if not certs:
        raise RuntimeError("Install the distribution CA certificates")
    ca.write_bytes(b"\n".join(f.read_bytes() for f in certs))
    (root/"usr/lib/ssl").mkdir(exist_ok=True)
    (root/"usr/lib/ssl/cert.pem").symlink_to("/etc/ssl/certs/ca-certificates.crt")
    (root/"usr/lib/ssl/certs").symlink_to("/etc/ssl/certs")
    (root/"usr/bin/env").symlink_to("/bin/env")
    (root/"etc/nsswitch.conf").write_text("hosts: files dns\n")
    npm = Path(shutil.which("npm")).resolve().parents[1]
    if json.loads((npm/"package.json").read_text())["name"] != "npm":
        raise RuntimeError("Use the npm bundled with Node")
    shutil.copytree(npm, root/"usr/lib/node_modules/npm", symlinks=True)
    for cmd in ("npm", "npx"):
        (root/"usr/bin"/cmd).symlink_to(f"../lib/node_modules/npm/bin/{cmd}-cli.js")
    wheel = Path(os.environ.get("PMA_PIP_WHEEL", "/usr/share/python-wheels/pip-25.1.1-py3-none-any.whl"))
    if digest(wheel.read_bytes()) != "sha256:20568e5d750393b2a331d6b261886cbe5d62aca3f54d49a39815b7474d34cd9c":
        raise RuntimeError("Expected the pinned Debian 13 python3-pip-whl")
    with zipfile.ZipFile(wheel) as archive:
        archive.extractall(root/"usr/lib/python3/dist-packages")
    for name in ("pip", "pip3"):
        script = root/"usr/bin"/name
        script.write_text('#!/bin/sh\nexec /usr/bin/python3 -m pip "$@"\n')
        script.chmod(0o755)

def image_runtime(root):
    packages = Path(__file__).resolve().parents[1] / "node_modules/@earendil-works"
    target = root / "opt/pma/node_modules/@earendil-works"
    durable = target / "pi-durable"
    (durable / "dist/tools").mkdir(parents=True)
    shutil.copytree(packages/"pi-images", target/"pi-images")
    shutil.copytree(packages/"pi-durable/dist/images", durable/"dist/images")
    for file in ("package.json", "dist/tools/image.js", "dist/tools/image-processor.js"):
        shutil.copy(packages/"pi-durable"/file, durable/file)
    shutil.copy(Path(__file__).resolve().parents[1]/"LICENSE-PI-DURABLE", durable/"LICENSE")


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
    for cmd in "node bash sleep cat id pwd ls env cp mv rm mkdir touch head tail wc grep sed tr find date uname printf git curl tar gzip ln chmod".split():
        binary(root, shutil.which(cmd), root / ("usr/bin" if cmd == "node" else "bin") / cmd)
    python_runtime(root)
    development_tools(root)
    image_runtime(root)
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
