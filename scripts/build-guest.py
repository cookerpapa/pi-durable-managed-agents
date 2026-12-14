"""Create a minimal Linux OCI guest from trusted host executables, without host config."""
import gzip
import hashlib
import json
import re
import shutil
import subprocess
import sys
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
    if entry.name == "./tmp":
        entry.mode = 0o1777
    return entry

with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp) / "root"
    for directory in "dev proc sys etc workspace tmp run home/user bin usr/bin".split():
        (root / directory).mkdir(parents=True, exist_ok=True)
    (root/"etc/passwd").write_text("root:x:0:0:root:/root:/bin/bash\nuser:x:1000:1000:user:/home/user:/bin/bash\n")
    (root/"etc/group").write_text("root:x:0:\nuser:x:1000:\n")
    for cmd in "node bash sleep cat id pwd ls env cp mv rm mkdir touch head tail wc grep sed tr find date uname printf git".split():
        src = shutil.which(cmd)
        dest = root/("usr/bin" if cmd=="node" else "bin")/cmd
        shutil.copy(src,dest)
        for line in subprocess.check_output(["ldd",src],text=True).splitlines():
            match = re.search(r"(/\S+)\s+\(",line)
            if match:
                lib = Path(match[1])
                target = root / str(lib)[1:]
                if not target.exists():
                    target.parent.mkdir(parents=True,exist_ok=True)
                    shutil.copy(lib,target)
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
