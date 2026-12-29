"""Проверки перед выпуском без сетевого доступа и регистрации пакетов."""
import json
import os
import subprocess

CRATES = {"hybrid", "hybrid-core", "hybrid-runtime", "hybrid-host",
          "hybrid-postgres", "hybrid-recording"}


def validate(packages, version, mode):
    if mode not in {"check", "publish"} or not version:
        raise SystemExit("Expected a mode and an exact version")
    if mode == "publish" and version == "0.1.0-alpha.1":
        raise SystemExit("The initial alpha is already published")
    if len(packages) != len(CRATES) or {p["name"] for p in packages} != CRATES:
        raise SystemExit("The approved workspace contains exactly six Hybrid crates")
    for package in packages:
        if (package["version"] != version
                or package["publish"] != ["crates-io"]
                or package["license"] != "Apache-2.0"
                or package["repository"] != "https://github.com/DmitryGolitsyn/hybrid"):
            raise SystemExit("Check release metadata for " + package["name"])
        for dep in package["dependencies"]:
            if dep.get("path") or dep["name"] in CRATES:
                if dep["name"] not in CRATES or dep["req"] != "=" + version:
                    raise SystemExit("Check internal dependency " + dep["name"])


if __name__ == "__main__":
    data = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--format-version=1", "--no-deps"]))
    validate(data["packages"], os.environ["VERSION"], os.environ["MODE"])
    for package in sorted(data["packages"], key=lambda p: p["name"]):
        print(package["name"], package["version"])
