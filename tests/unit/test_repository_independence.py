import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FORBIDDEN_WORDS = ("open" + "i" + "vm", "i" + "vm")
FORBIDDEN_BYTES = tuple(word.encode("ascii") for word in FORBIDDEN_WORDS)


def test_repository_does_not_reference_specific_engines():
    paths = subprocess.check_output(["git", "ls-files", "--cached", "-z"], cwd=ROOT)
    path_hits = {
        os.fsdecode(path)
        for path in paths.split(b"\0")
        if any(word in path.lower() for word in FORBIDDEN_BYTES)
    }

    contents = subprocess.run(
        [
            "git",
            "grep",
            "--cached",
            "--no-textconv",
            "-a",
            "-Filz",
            *(arg for word in FORBIDDEN_WORDS for arg in ("-e", word)),
            "--",
        ],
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
