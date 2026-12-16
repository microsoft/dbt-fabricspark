import os
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FORBIDDEN_WORDS = ("open" + "i" + "vm", "i" + "vm")
PATTERN = r"(^|[^a-zA-Z0-9])(" + "|".join(FORBIDDEN_WORDS) + r")([^a-zA-Z0-9]|$)"


def test_repository_does_not_reference_specific_engines():
    paths = subprocess.check_output(["git", "ls-files", "--cached", "-z"], cwd=ROOT)
    path_pattern = re.compile(PATTERN.encode(), re.IGNORECASE | re.ASCII)
    path_hits = {os.fsdecode(path) for path in paths.split(b"\0") if path_pattern.search(path)}

    contents = subprocess.run(
        ["git", "grep", "--cached", "--no-textconv", "-a", "-Eilz", "-e", PATTERN, "--"],
        cwd=ROOT,
        env={**os.environ, "LC_ALL": "C"},
        capture_output=True,
        check=False,
    )
    if contents.returncode != 1:
        contents.check_returncode()
    content_hits = {os.fsdecode(path) for path in contents.stdout.split(b"\0") if path}

    assert not (path_hits or content_hits), (
        f"Forbidden terms in tracked paths: {sorted(path_hits)}; "
        f"tracked file contents: {sorted(content_hits)}"
    )
