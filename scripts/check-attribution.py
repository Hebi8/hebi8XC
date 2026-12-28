#!/usr/bin/env python3
"""Verify git authorship and commit trailers contain no AI assistant attribution."""

import os
import re
import subprocess
import sys

AI_IDENTITY_RE = re.compile(
    r"\b(?:"
    r"claude|anthropic|codex|openai|chatgpt|gemini|antigravity|"
    r"copilot|cursor|windsurf|aider|devin|cody|tabnine|amazon-q"
    r")\b",
    re.IGNORECASE,
)

AI_EMAIL_DOMAIN_RE = re.compile(
    r"@(?:[a-z0-9-]+\.)*(?:"
    + "anthropic"
    + r"|"
    + "openai"
    + r"|"
    + "cursor"
    + r"|"
    + "codeium"
    + r")\.(?:com|ai|sh)\b",
    re.IGNORECASE,
)

TRAILER_LINE_RE = re.compile(
    r"^\s*(?:co-authored-by|signed-off-by|assisted-by|authored-by)\s*:\s*(.+)$",
    re.IGNORECASE | re.MULTILINE,
)

GENERATED_LINE_RE = re.compile(
    r"^\s*(?:🤖\s*)?(?:generated|written|created)\s+(?:with|by)\b.*$",
    re.IGNORECASE | re.MULTILINE,
)


def repo_root():
    out = subprocess.check_output(
        ["git", "rev-parse", "--show-toplevel"],
        text=True,
    ).strip()
    return out or os.getcwd()


IDENT_RE = re.compile(r"^(.*?)\s*<([^>]*)>\s+\d+\s+[+-]\d{4}$")


def check_identity(label, name, email, violations):
    if AI_IDENTITY_RE.search(name) or AI_IDENTITY_RE.search(email) or AI_EMAIL_DOMAIN_RE.search(email):
        violations.append(f"{label}: disallowed AI assistant identity")


def check_local_config(root, violations):
    def git_cfg(key):
        try:
            return subprocess.check_output(
                ["git", "-C", root, "config", "--get", key],
                stderr=subprocess.DEVNULL,
                text=True,
            ).strip()
        except subprocess.CalledProcessError:
            return ""

    def git_var_ident(var_name):
        try:
            raw = subprocess.check_output(
                ["git", "-C", root, "var", var_name],
                stderr=subprocess.DEVNULL,
                text=True,
            ).strip()
        except subprocess.CalledProcessError:
            return "", ""
        m = IDENT_RE.match(raw)
        if not m:
            return raw, ""
        return m.group(1).strip(), m.group(2).strip()

    eff_an, eff_ae = git_var_ident("GIT_AUTHOR_IDENT")
    eff_cn, eff_ce = git_var_ident("GIT_COMMITTER_IDENT")
    if eff_an or eff_ae:
        check_identity("effective git author identity", eff_an, eff_ae, violations)
    if eff_cn or eff_ce:
        check_identity("effective git committer identity", eff_cn, eff_ce, violations)

    explicit_checks = (
        ("git config author.*", git_cfg("author.name"), git_cfg("author.email")),
        ("git config committer.*", git_cfg("committer.name"), git_cfg("committer.email")),
        ("git config user.*", git_cfg("user.name"), git_cfg("user.email")),
        (
            "env GIT_AUTHOR_*",
            os.environ.get("GIT_AUTHOR_NAME", ""),
            os.environ.get("GIT_AUTHOR_EMAIL", ""),
        ),
        (
            "env GIT_COMMITTER_*",
            os.environ.get("GIT_COMMITTER_NAME", ""),
            os.environ.get("GIT_COMMITTER_EMAIL", ""),
        ),
        ("env EMAIL", "", os.environ.get("EMAIL", "")),
    )
    for label, name, email in explicit_checks:
        if name or email:
            check_identity(label, name, email, violations)


def main():
    root = repo_root()
    rev_range = sys.argv[1] if len(sys.argv) > 1 else "HEAD"
    violations = []

    check_local_config(root, violations)

    fmt = "%H%x1f%an%x1f%ae%x1f%cn%x1f%ce%x1f%B%x1e"
    try:
        raw = subprocess.check_output(
            ["git", "-C", root, "log", f"--format={fmt}", rev_range],
            text=True,
        )
    except subprocess.CalledProcessError as exc:
        print(f"check-attribution: git log failed for {rev_range}: {exc}", file=sys.stderr)
        sys.exit(2)

    commits = 0
    for rec in raw.split("\x1e"):
        rec = rec.strip("\n")
        if not rec:
            continue
        parts = rec.split("\x1f", 5)
        if len(parts) != 6:
            continue
        sha, an, ae, cn, ce, body = parts
        short = sha[:8]
        commits += 1

        check_identity(f"commit {short} author", an, ae, violations)
        check_identity(f"commit {short} committer", cn, ce, violations)

        for m in TRAILER_LINE_RE.finditer(body):
            val = m.group(1).strip()
            if AI_IDENTITY_RE.search(val) or AI_EMAIL_DOMAIN_RE.search(val):
                violations.append(f"commit {short}: disallowed AI attribution trailer")

        for m in GENERATED_LINE_RE.finditer(body):
            line = m.group(0).strip()
            if AI_IDENTITY_RE.search(line):
                violations.append(f"commit {short}: disallowed AI generation footer")

    if violations:
        print("check-attribution failed:", file=sys.stderr)
        for v in violations:
            print(f"  - {v}", file=sys.stderr)
        sys.exit(1)

    print(f"check-attribution: ok ({commits} commits scanned)")


if __name__ == "__main__":
    main()
