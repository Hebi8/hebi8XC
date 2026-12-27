#!/bin/sh
set -eu
exec python3 - "$@" <<'PY'
import hashlib
import os
import re
import subprocess
import sys

ALLOWED_HOME_USERS = frozenset((
    "alice",
    "bob",
    "user",
    "you",
    "dev",
    "runner",
    "ubuntu",
    "example",
))

ALLOWED_EMAIL_DOMAINS = frozenset((
    "example.com",
    "example.org",
    "example.net",
    "localhost",
    "users.noreply.github.com",
))

HASH_PREFIX = "hebi8-spine-privacy-v1:"
DENIED_TOKEN_HASHES = frozenset((
    "c15c3db3573aca169b30d81c",
    "45373079354e806bbff3a70a",
    "268077acde2556894d6e0dc9",
    "741fc71df1480225d28b1685",
    "2fed4ec83acfdc6302056c85",
    "87523b302561d32895b620eb",
    "1817760b9a5fb742063fa354",
    "c3e562960aeee7478f350186",
    "d052528d3f3b16ebd02c28a6",
    "e3835cf5b992aca2be351389",
))

# Construct patterns so this script scans itself cleanly without whole-line exclusions.
HOME_PATH_RE = re.compile(r"/" + r"(?:Users|home)" + r"/(<[^>]+>|[A-Za-z0-9._-]+)")
PRIVATE_DATA_RE = re.compile(r"/" + "data/" + r"(?:services|self|codex|workFind)\b", re.ASCII)
CGNAT_IP_RE = re.compile(r"\b100\.(?:6[4-9]|[7-9]\d|1[0-1]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b", re.ASCII)
TS_NET_RE = re.compile(r"\b([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\." + "ts" + r"\." + r"net)\b", re.IGNORECASE | re.ASCII)
EMAIL_RE = re.compile(r"\b[a-zA-Z0-9._%+-]+@([a-zA-Z0-9.-]+\.[a-zA-Z]{2,})\b", re.ASCII)

CREDENTIAL_PATTERNS = (
    ("credential (sk-...)", re.compile(r"\b" + "sk" + r"-(?:proj-|live-|test-)?[A-Za-z0-9_-]{20,}\b", re.ASCII)),
    ("credential (ghp_...)", re.compile(r"\b" + "ghp" + r"_[A-Za-z0-9]{20,}\b", re.ASCII)),
    ("credential (github_pat_...)", re.compile(r"\b" + "github_" + "pat_[A-Za-z0-9_]{20,}\b", re.ASCII)),
    ("credential (AKIA...)", re.compile(r"\b" + "AKIA" + r"[0-9A-Z]{16}\b", re.ASCII)),
    (
        "private key header",
        re.compile("BEGIN " + r"(?:RSA |OPENSSH |EC |ED25519 )?" + "PRIVATE KEY"),
    ),
)

TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{2,}")
SUBTOKEN_SPLIT_RE = re.compile(r"[-_]+")


def repo_root():
    out = subprocess.check_output(
        ["git", "rev-parse", "--show-toplevel"],
        text=True,
    ).strip()
    return out or os.getcwd()


def load_local_denylist(root):
    path = os.path.join(root, ".local", "privacy-denylist.txt")
    terms = set()
    if not os.path.isfile(path):
        return terms
    with open(path, "r", encoding="utf-8", errors="replace") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            terms.add(line.lower())
    return terms


def token_digest(tok):
    return hashlib.sha256((HASH_PREFIX + tok).encode("utf-8")).hexdigest()[:24]


def is_valid_ipv4(ip):
    parts = ip.split(".")
    if len(parts) != 4:
        return False
    for p in parts:
        val = int(p)
        if val < 0 or val > 255:
            return False
    return True


def is_allowed_cgnat_ip(ip):
    parts = ip.split(".")
    return parts[0] == "100" and parts[1] == "64" and parts[2] == "0" and 0 <= int(parts[3]) <= 255


def scan_bytes(label, data, local_denylist, violations):
    if b"\x00" in data:
        return
    text = data.decode("utf-8", errors="replace")
    for lineno, line in enumerate(text.splitlines(), 1):
        for m in HOME_PATH_RE.finditer(line):
            user = m.group(1)
            if not (user.startswith("<") and user.endswith(">")) and user.lower() not in ALLOWED_HOME_USERS:
                violations.append(f"{label}:{lineno}: disallowed home path")

        if PRIVATE_DATA_RE.search(line):
            violations.append(f"{label}:{lineno}: disallowed private /data path")

        for m in CGNAT_IP_RE.finditer(line):
            ip = m.group(0)
            if is_valid_ipv4(ip) and not is_allowed_cgnat_ip(ip):
                violations.append(f"{label}:{lineno}: disallowed Tailscale CGNAT IP")

        for m in TS_NET_RE.finditer(line):
            host = m.group(1).lower()
            allowed_base = "example." + "ts.net"
            if host != allowed_base and not host.endswith("." + allowed_base):
                violations.append(f"{label}:{lineno}: disallowed Tailscale domain")

        for m in EMAIL_RE.finditer(line):
            full = m.group(0).lower()
            domain = m.group(1).lower()
            if full != ("git@" + "github.com") and domain not in ALLOWED_EMAIL_DOMAINS:
                violations.append(f"{label}:{lineno}: disallowed email address")

        for rule_name, rx in CREDENTIAL_PATTERNS:
            if rx.search(line):
                violations.append(f"{label}:{lineno}: disallowed {rule_name}")

        seen_tokens = set()
        for m in TOKEN_RE.finditer(line):
            tok = m.group(0).lower()
            candidates = [tok]
            if "-" in tok or "_" in tok:
                for sub in SUBTOKEN_SPLIT_RE.split(tok):
                    if len(sub) >= 3:
                        candidates.append(sub)
            for cand in candidates:
                if cand in seen_tokens:
                    continue
                seen_tokens.add(cand)
                if cand in local_denylist or token_digest(cand) in DENIED_TOKEN_HASHES:
                    violations.append(f"{label}:{lineno}: disallowed private fleet identifier")


def read_worktree_bytes(abs_path):
    if os.path.islink(abs_path):
        return os.readlink(abs_path).encode("utf-8", "surrogateescape")
    if os.path.isfile(abs_path):
        with open(abs_path, "rb") as fh:
            return fh.read()
    return None


def main():
    root = repo_root()
    local_denylist = load_local_denylist(root)
    violations = []
    scanned = 0

    stage_out = subprocess.check_output(["git", "-C", root, "ls-files", "--stage", "-z"])
    index_entries = []
    for entry in stage_out.split(b"\x00"):
        if not entry:
            continue
        meta, path_bytes = entry.split(b"\t", 1)
        parts = meta.decode("ascii").split()
        mode, sha = parts[0], parts[1]
        if mode == "160000":
            continue
        rel = path_bytes.decode("utf-8", "surrogateescape")
        index_entries.append((sha, rel))

    for sha, rel in index_entries:
        blob = subprocess.check_output(["git", "-C", root, "cat-file", "blob", sha])
        scan_bytes(f"{rel} (index)", blob, local_denylist, violations)
        scanned += 1

        abs_path = os.path.join(root, rel)
        wt = read_worktree_bytes(abs_path)
        if wt is not None and wt != blob:
            scan_bytes(f"{rel} (working tree)", wt, local_denylist, violations)
            scanned += 1

    untracked_out = subprocess.check_output(
        ["git", "-C", root, "ls-files", "-z", "--others", "--exclude-standard"]
    )
    for raw_path in untracked_out.split(b"\x00"):
        if not raw_path:
            continue
        rel = raw_path.decode("utf-8", "surrogateescape")
        abs_path = os.path.join(root, rel)
        wt = read_worktree_bytes(abs_path)
        if wt is not None:
            scan_bytes(f"{rel} (untracked)", wt, local_denylist, violations)
            scanned += 1

    if violations:
        print("check-privacy failed:", file=sys.stderr)
        for v in violations:
            print(f"  - {v}", file=sys.stderr)
        sys.exit(1)

    print(f"check-privacy: ok ({scanned} blobs/files scanned)")


if __name__ == "__main__":
    main()
PY
