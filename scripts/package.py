"""Create a portable tarball and, for Linux, a single-platform OCI/Docker archive."""
import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import tarfile
import tomllib

from notices import notices

TARGETS = {
    "aarch64-apple-darwin": ("macos", "arm64"),
    "x86_64-unknown-linux-musl": ("linux", "amd64"),
    "aarch64-unknown-linux-musl": ("linux", "arm64"),
}
CA_SHA256 = "e356a5219f234da64b8589947e3a6f1ed9fc0906358c8d354d804bf3c0ff2f12"
UID = 65532


def sha(data):
    return hashlib.sha256(data).hexdigest()


def archive(files):
    result = io.BytesIO()
    with tarfile.open(fileobj=result, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for name, data in sorted(files.items()):
            info = tarfile.TarInfo(name)
            if data is None:
                info.type = tarfile.DIRTYPE
                info.mode = 0o700 if name == "var/lib/muxwing" else 0o1777
                info.uid = info.gid = UID
                tar.addfile(info)
            else:
                info.size = len(data)
                info.mode = 0o755 if Path(name).name == "muxwing" else 0o644
                tar.addfile(info, io.BytesIO(data))
    return result.getvalue()


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def image(platform, binary, terms, ca, version):
    layer = archive({
        "etc/ssl/certs/ca-certificates.crt": ca,
        "usr/local/bin/muxwing": binary,
        "usr/share/doc/muxwing/LICENSE": Path("LICENSE").read_bytes(),
        "usr/share/doc/muxwing/THIRD-PARTY.txt": terms,
        "usr/share/doc/muxwing/DISTRIBUTION.md": Path("docs/DISTRIBUTION.md").read_bytes(),
        "var/lib/muxwing": None,
        "tmp": None,
    })
    tag = f"muxwing:{version}"
    config = encode({
        **platform,
        "config": {
            "User": f"{UID}:{UID}",
            "Entrypoint": ["/usr/local/bin/muxwing"],
            "Cmd": ["--config", "/etc/muxwing/muxwing.yaml", "--listen", "0.0.0.0:8080",
                    "--state-dir", "/var/lib/muxwing"],
            "ExposedPorts": {"8080/tcp": {}},
            "Env": ["SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt"],
        },
        "rootfs": {"type": "layers", "diff_ids": ["sha256:" + sha(layer)]},
        "history": [{"created_by": "muxwing package"}],
    })
    files = {}

    def blob(data, kind):
        digest = sha(data)
        files["blobs/sha256/" + digest] = data
        return {"mediaType": "application/vnd.oci." + kind,
                "size": len(data), "digest": "sha256:" + digest}

    manifest = encode({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": blob(config, "image.config.v1+json"),
        "layers": [blob(layer, "image.layer.v1.tar")],
    })
    descriptor = blob(manifest, "image.manifest.v1+json")
    descriptor["platform"] = platform
    descriptor["annotations"] = {"org.opencontainers.image.ref.name": tag,
                                 "io.containerd.image.name": "docker.io/library/" + tag}
    files["oci-layout"] = encode({"imageLayoutVersion": "1.0.0"})
    files["index.json"] = encode({"schemaVersion": 2, "manifests": [descriptor]})
    files["manifest.json"] = encode([{
        "Config": "blobs/sha256/" + sha(config), "RepoTags": [tag],
        "Layers": ["blobs/sha256/" + sha(layer)],
    }])
    return archive(files)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True, choices=TARGETS)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--ca", type=Path, help="Pinned public CA bundle, required for Linux")
    options = parser.parse_args()
    system, arch = TARGETS[options.target]
    base = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]["package"]["version"]
    if not re.fullmatch(re.escape(base) + r"(-rc\.[1-9][0-9]*)?", options.version):
        parser.error("version must match the Cargo version, optionally followed by -rc.N")
    binary = options.binary.read_bytes()
    if system == "linux":
        if binary[:6] != b"\x7fELF\x02\x01" or binary[18:20] != {"arm64": b"\xb7\0", "amd64": b">\0"}[arch]:
            parser.error("expected target Linux ELF executable")
        if not options.ca or sha(options.ca.read_bytes()) != CA_SHA256:
            parser.error("missing or unexpected CA bundle")
    elif binary[:8] != bytes.fromhex("cffaedfe0c000001"):
        parser.error("expected arm64 Mach-O executable")
    if any(s in binary for s in (b"/Users/", b"/home/", b"/private/var/folders/")):
        parser.error("local build path embedded in binary, remap build paths")
    terms = notices(options.target)
    name = f"muxwing-{options.version}-{system}-{arch}"
    files = {"muxwing": binary, "THIRD-PARTY.txt": terms}
    for path in ["LICENSE", "README.md", "README.zh-CN.md", "examples/demo.py", "examples/demo.yaml",
                 "examples/upstream.yaml", "config/local.yaml", "config/routing.example.yaml",
                 "docs/compatibility-v0.1.md", "docs/DISTRIBUTION.md"]:
        files[path] = Path(path).read_bytes()
    options.out.mkdir(exist_ok=True, parents=True)
    tar = archive({name + "/" + key: data for key, data in files.items()})
    (options.out / (name + ".tar.gz")).write_bytes(gzip.compress(tar, compresslevel=6, mtime=0))
    if system == "linux":
        data = image({"os": system, "architecture": arch}, binary, terms,
                     options.ca.read_bytes(), options.version)
        (options.out / (name + ".image.tar")).write_bytes(data)


if __name__ == "__main__":
    main()
