"""Проверка каждой возможности отдельно, без объединения зависимостей всего workspace."""
import json
from pathlib import Path
import subprocess


def check():
    root = Path(__file__).resolve().parents[2]
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--format-version=1", "--no-deps"], cwd=root))
    count = 0
    for pkg in sorted(metadata["packages"], key=lambda p: p["name"]):
        for feature in [None, *sorted(pkg["features"])]:
            flags = ["--features", feature] if feature else []
            print(pkg["name"], feature or "no-default-features", flush=True)
            # У библиотеки и её тестов могут отличаться включённые возможности зависимостей.
            for target in ["--lib", "--all-targets"]:
                subprocess.run(["cargo", "clippy", "--locked", "-p", pkg["name"], target,
                                "--no-default-features", *flags, "--", "-D", "warnings"],
                               cwd=root, check=True)
            count += 1
    print(f"Checked {count} feature profiles", flush=True)


if __name__ == "__main__":
    check()
