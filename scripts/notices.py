"""Collect the third-party terms for the selected binary from Cargo's locked sources."""
import json
from pathlib import Path
import subprocess


def cargo(*args):
    return subprocess.check_output(["cargo", *args, "--locked", "--offline"], text=True)


def notices(target):
    metadata = json.loads(cargo("metadata", "--format-version=1", "--filter-platform", target))
    packages = {(p["name"], p["version"]): p for p in metadata["packages"]}
    lines = cargo("tree", "-p", "muxwing", "--target", target, "-e", "normal",
                  "--prefix", "none", "--format", "{p}").splitlines()
    used = {(line.split()[0], line.split()[1].removeprefix("v")) for line in lines}
    entries = ["Third-party runtime dependencies for " + target,
               "Generated from Cargo.lock. Includes proc macros in the normal dependency tree."]
    for name, version in sorted(used):
        package = packages[name, version]
        if not package["source"]:
            continue
        if not package["license"] or not package["source"].startswith("registry+"):
            raise ValueError(f"review required for {name}")
        entries.extend(["", "=" * 70, f"{name} {version}    {package['license']}",
                        f"https://crates.io/crates/{name}/{version}"])
        source = package
        # Two subcrates omit the license files included in the same repository's root crate.
        root = {"alloc-stdlib": "alloc-no-stdlib", "asn1-rs-impl": "asn1-rs"}.get(name)
        if root:
            source, = [packages[k] for k in used if k[0] == root]
            if not package["repository"] or package["repository"] != source["repository"]:
                raise ValueError(f"verify repository terms for {name}")
            entries.append(f"Repository terms from {root} {source['version']}")
        folder = Path(source["manifest_path"]).parent
        files = [p for p in sorted(folder.iterdir())
                 if p.name.upper().startswith(("LICENSE", "LICENCE", "COPYING", "NOTICE"))]
        if not files:
            raise ValueError(f"missing license for {name}")
        for path in files:
            for file in ([path] if path.is_file() else sorted(path.rglob("*"))):
                if file.is_file():
                    entries.extend(["", str(file.relative_to(folder)), file.read_text().strip()])
    return ("\n".join(entries) + "\n").encode()
