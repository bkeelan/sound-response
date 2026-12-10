"""Tracked files must never carry credentials. The repo is public, so a leaked key is live the
moment it is pushed; this runs in CI and locally on every `pytest`, independent of whether the
committer installed the gitleaks pre-commit hook. It checks git-tracked files only: ignored files
(credentials.env, *.tfvars, tmp/) are the sanctioned place for secrets.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

# Provider key shapes plus generic "name = long literal" assignments. Confluent Cloud API keys are
# 16 alphanumerics and secrets 64 base64-ish characters, so any quoted literal of either length next
# to a key/secret word is suspicious.
PATTERNS = {
    "aws access key": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "github token": re.compile(r"\bgh[pousr]_[A-Za-z0-9]{36,}\b"),
    "anthropic key": re.compile(r"\bsk-ant-[A-Za-z0-9_-]{20,}\b"),
    "private key block": re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    "credential literal": re.compile(
        r"(?i)\b(api[_-]?key|api[_-]?secret|secret|password|token)\b\s*[:=]\s*[\"'][A-Za-z0-9+/=_-]{16,}[\"']"
    ),
}

# Files whose job is to describe these shapes.
ALLOW = {Path("tests/test_no_secrets.py")}

TRACKED_FILES_THAT_MUST_NOT_EXIST = {
    "credentials.env",
    "terraform/core/terraform.tfstate",
    "terraform/sound-response/terraform.tfstate",
}


def tracked_files() -> list[Path]:
    out = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "-z"],
        capture_output=True,
        check=True,
        encoding="utf-8",
        errors="replace",
    ).stdout
    return [Path(p) for p in out.split("\0") if p]


@pytest.fixture(scope="module")
def files() -> list[Path]:
    return tracked_files()


def test_no_secret_shaped_literals(files: list[Path]) -> None:
    hits: list[str] = []
    for rel in files:
        if rel in ALLOW or rel.suffix in {".png", ".jpg", ".gif", ".ico", ".webp", ".woff", ".woff2", ".lock"}:
            continue
        text = (ROOT / rel).read_text(encoding="utf-8", errors="replace")
        for name, pattern in PATTERNS.items():
            for m in pattern.finditer(text):
                # A literal with no digits is a name (an env var, a Terraform output), not a key.
                literal = m.group(0).rsplit("=", 1)[-1].rsplit(":", 1)[-1]
                if name == "credential literal" and not re.search(r"\d", literal):
                    continue
                line = text.count("\n", 0, m.start()) + 1
                hits.append(f"{rel}:{line}: {name}")
    assert not hits, "secret-shaped literal in tracked file:\n" + "\n".join(hits)


def test_secret_files_are_not_tracked(files: list[Path]) -> None:
    tracked = {str(p) for p in files}
    leaked = sorted(tracked & TRACKED_FILES_THAT_MUST_NOT_EXIST)
    leaked += sorted(p for p in tracked if p.endswith((".tfvars", ".tfstate", ".pem")) or "/tmp/" in p)
    assert not leaked, f"files that must stay untracked are tracked: {leaked}"


def test_gitignore_covers_secret_paths() -> None:
    ignore = (ROOT / ".gitignore").read_text(encoding="utf-8")
    for needed in ("credentials.env", "*.tfvars", "*.tfstate", "tmp/", ".terraform/", ".env"):
        assert needed in ignore, f".gitignore lost the rule for {needed}"
