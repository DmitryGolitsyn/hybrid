"""Audit the Rust-only workspace and individual packaged dependency graphs."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import tomllib

HERE = Path(__file__).resolve().parent
APACHE_SHA256 = "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30"
CRATES = {"hybrid", "hybrid-core", "hybrid-runtime", "hybrid-host", "hybrid-recording", "hybrid-postgres"}


def verify_license(folder, package):
    if package.get("license") != "Apache-2.0" or package.get("license_file") or package.get("license-file"):
        raise ValueError(f"{folder} must use Apache-2.0 only")
    if hashlib.sha256((folder / "LICENSE").read_bytes()).hexdigest() != APACHE_SHA256:
        raise ValueError(f"{folder} has an unexpected LICENSE")
    if (folder / "NOTICE").read_bytes() != (HERE.parents[1] / "sdk/rust/NOTICE").read_bytes():
        raise ValueError(f"{folder} has a different attribution notice")


def audit_graph(folder, graph="workspace", *, public=False):
    lock = tomllib.loads((folder / "Cargo.lock").read_text())
    checksums = {(p["name"], p["version"], p["source"]): p["checksum"]
                 for p in lock["package"] if "source" in p}
    raw = subprocess.check_output(["cargo", "metadata", "--locked", "--format-version", "1",
                                   "--all-features"], cwd=folder)
    packages = json.loads(raw)["packages"]
    local = set()
    rows = []
    for p in packages:
        if p["source"] is None:
            if p["name"] not in CRATES or p["publish"] != (["crates-io"] if public else []):
                raise ValueError(f"Unexpected crate or registry policy in {graph}")
            verify_license(Path(p["manifest_path"]).parent, p)
            local.add(p["name"])
            continue
        if p["source"] != "registry+https://github.com/rust-lang/crates.io-index" or not p["license"]:
            raise ValueError(f"Unreviewed source or missing license for {p['name']}")
        key = (p["name"], p["version"], p["source"])
        rows.append((p["name"], p["version"], p["license"], checksums[key], graph))
    if (graph == "workspace" and local != CRATES) or (graph != "workspace" and graph not in local):
        raise ValueError(f"Unexpected package set for {graph}")
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "metadata.json"
        path.write_bytes(raw)
        subprocess.run(["cargo", "deny", "--config", HERE / "deny.toml", "--metadata-path", path,
                        "--workspace", "--all-features", "--frozen", "check", "licenses"],
                       check=True, cwd=folder)
    return rows


def report(rows, path):
    groups = {}
    for *identity, graph in rows:
        groups.setdefault(tuple(identity), set()).add(graph)
    with path.open("w", newline="") as out:
        writer = csv.writer(out, delimiter="\t", lineterminator="\n")
        writer.writerow(["crate", "version", "license", "checksum", "graphs"])
        for identity, graphs in sorted(groups.items()):
            writer.writerow([*identity, ",".join(sorted(graphs))])
    print(f"{len(groups)} external versions across {len({r[0] for r in groups})} crates")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    opt = parser.parse_args()
    root = HERE.parents[1]
    verify_license(root, tomllib.loads((root / "Cargo.toml").read_text())["workspace"]["package"])
    # После отдельного разрешения все шесть пакетов смогут указывать только crates.io.
    policy = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]["package"]["publish"]
    inventory = audit_graph(root, public=(policy == ["crates-io"]))
    if opt.report:
        report(inventory, opt.report)
