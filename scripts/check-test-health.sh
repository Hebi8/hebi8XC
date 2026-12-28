#!/bin/sh
set -eu
exec python3 - "$@" <<'PY'
import fnmatch
import os
import re
import subprocess
import sys

MAX_FILE_LINES = 850
MAX_FUNC_LINES = 220
MAX_SLOG_SET_DEFAULT = 2
MAX_PROD_FILE_LINES = 1200

# Non-increasing line ceilings for legacy production files currently above or
# near MAX_PROD_FILE_LINES. Shrink these ceilings as files are split; never raise.
LEGACY_PROD_FILE_CEILINGS = {
    "internal/sessions/store.go": 1580,
    "internal/sessions/service.go": 1540,
    "scripts/websmoke/main.go": 1440,
    "internal/sessions/archive_store.go": 1400,
    "internal/web/static/app.js": 1220,
}

BANNED_FILE_PATTERNS = (
    "*_final_test.go",
    "*_edge_cases_test.go",
    "schema[0-9]*_test.go",
    "*issue[0-9]*_test.go",
    "*bug[0-9]*_test.go",
)

JS_TEST_PATTERNS = (
    "*.test.js",
    "*.spec.js",
    "*.test.mjs",
    "*.spec.mjs",
    "*_test.js",
)

BANNED_TICKET_FUNC_RE = re.compile(r"^Test(?:B\d+|Issue\d+|Bug\d+|PR\d+)(?:[A-Z_]|$)")
FUNC_DECL_RE = re.compile(r"^func\s+(?:\([^)]*\)\s*)?(\w+)(?:\[[^\]]*\])?\s*\(", re.MULTILINE)
TIME_SLEEP_RE = re.compile(r"\btime\s*\.\s*Sleep\s*\(")
UNIX_LISTEN_RE = re.compile(r'\bnet\s*\.\s*Listen\s*\(\s*"unix(?:gram|packet)?"')
PARALLEL_RE = re.compile(r"\.\s*Parallel\s*\(")
GLOBAL_MUT_RE = re.compile(r"\b(?:Setenv|Chdir)\s*\(|\bslog\s*\.\s*SetDefault\s*\(")
SLOG_SET_DEFAULT_RE = re.compile(r"\bslog\s*\.\s*SetDefault\s*\(")

JS_FOCUS_RE = re.compile(r"\b(?:test|it|describe)\s*\.\s*only\s*\(")
JS_FS_READ_RE = re.compile(r"\b(?:readFileSync|readFile)\s*\(")
JS_SOURCE_ASSET_RE = re.compile(r"""['"`][^'"`]*(?:\.js|\.html|\.css)['"`]""")
JS_DECL_HEAD_RE = re.compile(r"\b(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=\s*")
JS_MODULE_CALL_RE = re.compile(r"^\s*(?:await\s+)?(?:require|import)\s*\(")
JS_STR_LIT_RE = re.compile(r"""'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|`(?:\\.|[^`\\])*`""", re.DOTALL)

UNIX_NETWORKS = frozenset(("unix", "unixgram", "unixpacket"))


def repo_root():
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--show-toplevel"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        if out:
            return out
    except (OSError, subprocess.CalledProcessError):
        pass
    return os.getcwd()


def is_js_test_file(rel):
    base = os.path.basename(rel).lower()
    return any(fnmatch.fnmatchcase(base, pat) for pat in JS_TEST_PATTERNS)


def discover_files_by_patterns(root, patterns):
    try:
        out = subprocess.check_output(
            [
                "git",
                "-C",
                root,
                "ls-files",
                "-z",
                "--cached",
                "--others",
                "--exclude-standard",
                "--",
                *patterns,
            ],
            stderr=subprocess.DEVNULL,
        )
        candidates = [p for p in out.decode("utf-8", "surrogateescape").split("\0") if p]
    except (OSError, subprocess.CalledProcessError):
        candidates = []
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = [d for d in dirnames if d not in (".git", "vendor")]
            for fn in filenames:
                if any(fnmatch.fnmatchcase(fn, pat) for pat in patterns):
                    rel = os.path.relpath(os.path.join(dirpath, fn), root).replace(os.sep, "/")
                    candidates.append(rel)

    files = []
    for rel in sorted(set(candidates)):
        if os.path.isfile(os.path.join(root, rel)):
            files.append(rel)
    return files


def discover_repo_files(root):
    all_source = discover_files_by_patterns(root, ("*.go", "*.js", "*.mjs"))
    go_tests = []
    js_tests = []
    prod_files = []
    for rel in all_source:
        if rel.endswith("_test.go"):
            go_tests.append(rel)
        elif is_js_test_file(rel):
            js_tests.append(rel)
        elif rel.endswith(".go") or rel.endswith(".js"):
            prod_files.append(rel)
    return go_tests, js_tests, prod_files


def filter_files(root, all_files, raw_filters):
    if not raw_filters:
        return all_files

    prefixes = []
    for arg in raw_filters:
        abs_arg = os.path.abspath(arg)
        if not os.path.exists(abs_arg):
            print(f"check-test-health: path not found: {arg}", file=sys.stderr)
            sys.exit(2)
        rel = os.path.relpath(abs_arg, root).replace(os.sep, "/").strip("/")
        if rel == ".":
            return all_files
        prefixes.append(rel)

    matched = []
    for rel in all_files:
        for p in prefixes:
            if rel == p or rel.startswith(p + "/"):
                matched.append(rel)
                break
    return matched


def strip_go(src):
    """Strip Go comments and string/raw-string/rune literals while preserving line numbers.

    Preserves exact "unix"/"unixgram"/"unixpacket" string literal tokens so raw
    net.Listen("unix", ...) calls remain detectable without matching comments or
    unrelated string literals.
    """
    out = []
    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        if c == "/" and i + 1 < n and src[i + 1] == "/":
            i += 2
            while i < n and src[i] != "\n":
                i += 1
        elif c == "/" and i + 1 < n and src[i + 1] == "*":
            i += 2
            while i + 1 < n and not (src[i] == "*" and src[i + 1] == "/"):
                if src[i] == "\n":
                    out.append("\n")
                i += 1
            i = min(i + 2, n)
            out.append(" ")
        elif c == '"':
            j = i + 1
            newlines = 0
            while j < n and src[j] != '"':
                if src[j] == "\\" and j + 1 < n:
                    if src[j + 1] == "\n":
                        newlines += 1
                    j += 2
                else:
                    if src[j] == "\n":
                        newlines += 1
                    j += 1
            lit = src[i + 1 : j]
            if lit in UNIX_NETWORKS and newlines == 0:
                out.append(f'"{lit}"')
            else:
                out.append('"' + ("\n" * newlines) + '"')
            i = j + 1 if j < n else n
        elif c == "`":
            j = i + 1
            newlines = 0
            while j < n and src[j] != "`":
                if src[j] == "\n":
                    newlines += 1
                j += 1
            lit = src[i + 1 : j]
            if lit in UNIX_NETWORKS and newlines == 0:
                out.append(f'"{lit}"')
            else:
                out.append('"' + ("\n" * newlines) + '"')
            i = j + 1 if j < n else n
        elif c == "'":
            j = i + 1
            newlines = 0
            while j < n and src[j] != "'":
                if src[j] == "\\" and j + 1 < n:
                    if src[j + 1] == "\n":
                        newlines += 1
                    j += 2
                else:
                    if src[j] == "\n":
                        newlines += 1
                    j += 1
            out.append("'" + ("\n" * newlines) + "'")
            i = j + 1 if j < n else n
        else:
            out.append(c)
            i += 1
    return "".join(out)


def strip_js_comments(src):
    """Strip // and /* */ comments from JS while preserving line numbers and strings."""
    out = []
    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        if c == "/" and i + 1 < n and src[i + 1] == "/":
            i += 2
            while i < n and src[i] != "\n":
                i += 1
        elif c == "/" and i + 1 < n and src[i + 1] == "*":
            i += 2
            while i + 1 < n and not (src[i] == "*" and src[i + 1] == "/"):
                if src[i] == "\n":
                    out.append("\n")
                i += 1
            i = min(i + 2, n)
            out.append(" ")
        elif c in ('"', "'", "`"):
            quote = c
            out.append(c)
            i += 1
            while i < n and src[i] != quote:
                if src[i] == "\\" and i + 1 < n:
                    out.append(src[i : i + 2])
                    i += 2
                else:
                    out.append(src[i])
                    i += 1
            if i < n:
                out.append(src[i])
                i += 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def skip_balanced(src, pos, open_ch, close_ch):
    depth = 0
    n = len(src)
    while pos < n:
        ch = src[pos]
        if ch == open_ch:
            depth += 1
        elif ch == close_ch:
            depth -= 1
            if depth == 0:
                return pos + 1
        pos += 1
    return n


def find_func_body_open(src, pos):
    """Locate the '{' opening a Go function body starting right after parameter ')'."""
    n = len(src)
    pdepth = 0
    bdepth = 0
    prev_ident = ""
    while pos < n:
        ch = src[pos]
        if ch.isalpha() or ch == "_":
            end = pos + 1
            while end < n and (src[end].isalnum() or src[end] == "_"):
                end += 1
            prev_ident = src[pos:end]
            pos = end
            continue
        if ch == "(":
            pdepth += 1
            prev_ident = ""
        elif ch == ")":
            pdepth = max(0, pdepth - 1)
            prev_ident = ""
        elif ch == "[":
            bdepth += 1
            prev_ident = ""
        elif ch == "]":
            bdepth = max(0, bdepth - 1)
            prev_ident = ""
        elif ch == "{":
            if pdepth > 0 or bdepth > 0 or prev_ident in ("struct", "interface"):
                pos = skip_balanced(src, pos, "{", "}")
                prev_ident = ""
                continue
            return pos
        elif ch == "\n" and pdepth == 0 and bdepth == 0:
            if prev_ident not in ("func", "chan", "map", "struct", "interface"):
                return -1
        elif not ch.isspace():
            prev_ident = ""
        pos += 1
    return -1


def extract_functions(stripped):
    funcs = []
    for m in FUNC_DECL_RE.finditer(stripped):
        name = m.group(1)
        start_line = stripped.count("\n", 0, m.start()) + 1
        after_params = skip_balanced(stripped, m.end() - 1, "(", ")")
        body_open = find_func_body_open(stripped, after_params)
        if body_open < 0:
            continue
        body_after = skip_balanced(stripped, body_open, "{", "}")
        end_pos = max(body_open, body_after - 1)
        end_line = stripped.count("\n", 0, end_pos) + 1
        funcs.append((name, start_line, end_line, stripped[body_open:body_after]))
    return funcs


def line_of(text, offset):
    return text.count("\n", 0, offset) + 1


def main():
    root = repo_root()
    raw_filters = sys.argv[1:]
    all_go_tests, all_js_tests, all_prod_files = discover_repo_files(root)

    go_tests = filter_files(root, all_go_tests, raw_filters)
    js_tests = filter_files(root, all_js_tests, raw_filters)
    prod_files = filter_files(root, all_prod_files, raw_filters)

    violations = []
    slog_calls = []

    for rel in go_tests:
        base_lower = os.path.basename(rel).lower()
        for pat in BANNED_FILE_PATTERNS:
            if fnmatch.fnmatchcase(base_lower, pat):
                violations.append(f"{rel}: banned test filename pattern ({pat})")
                break

        abs_path = os.path.join(root, rel)
        with open(abs_path, "r", encoding="utf-8") as fh:
            raw = fh.read()

        line_count = len(raw.splitlines())
        if line_count > MAX_FILE_LINES:
            violations.append(f"{rel}: file has {line_count} lines (max {MAX_FILE_LINES})")

        stripped = strip_go(raw)

        for m in TIME_SLEEP_RE.finditer(stripped):
            ln = line_of(stripped, m.start())
            violations.append(f"{rel}:{ln}: forbidden time.Sleep( call in test")

        for m in UNIX_LISTEN_RE.finditer(stripped):
            ln = line_of(stripped, m.start())
            violations.append(f'{rel}:{ln}: forbidden raw net.Listen("unix" call in test')

        for m in SLOG_SET_DEFAULT_RE.finditer(stripped):
            slog_calls.append((rel, line_of(stripped, m.start())))

        for name, start_line, end_line, body in extract_functions(stripped):
            func_lines = end_line - start_line + 1
            if func_lines > MAX_FUNC_LINES:
                violations.append(
                    f"{rel}:{start_line}: func {name} has {func_lines} lines (max {MAX_FUNC_LINES})"
                )
            if BANNED_TICKET_FUNC_RE.match(name):
                violations.append(f"{rel}:{start_line}: banned ticket-named test func {name}")
            if name.startswith("Test") and PARALLEL_RE.search(body):
                mut = GLOBAL_MUT_RE.search(body)
                if mut:
                    violations.append(
                        f"{rel}:{start_line}: func {name} mixes .Parallel() with global mutation ({mut.group(0).strip()})"
                    )

    if len(slog_calls) > MAX_SLOG_SET_DEFAULT:
        locs = ", ".join(f"{f}:{ln}" for f, ln in slog_calls)
        violations.append(
            f"slog.SetDefault( count is {len(slog_calls)} (max {MAX_SLOG_SET_DEFAULT}): {locs}"
        )

    for rel in js_tests:
        abs_path = os.path.join(root, rel)
        with open(abs_path, "r", encoding="utf-8") as fh:
            raw = fh.read()

        line_count = len(raw.splitlines())
        if line_count > MAX_FILE_LINES:
            violations.append(f"{rel}: JS test file has {line_count} lines (max {MAX_FILE_LINES})")

        code = strip_js_comments(raw)
        for m in JS_FOCUS_RE.finditer(code):
            ln = line_of(code, m.start())
            violations.append(f"{rel}:{ln}: forbidden focused JS test ({m.group(0).strip()})")

        asset_vars = set()
        for vm in JS_DECL_HEAD_RE.finditer(code):
            pos = vm.end()
            depth = 0
            while pos < len(code):
                ch = code[pos]
                if ch in "([{":
                    depth += 1
                elif ch in ")]}":
                    depth = max(0, depth - 1)
                elif ch == ";" and depth == 0:
                    break
                elif ch == "\n" and depth == 0:
                    break
                pos += 1
            rhs = code[vm.end() : pos]
            if not JS_MODULE_CALL_RE.match(rhs) and JS_SOURCE_ASSET_RE.search(rhs):
                asset_vars.add(vm.group(1))
        asset_var_re = (
            re.compile(r"\b(?:" + "|".join(re.escape(v) for v in sorted(asset_vars)) + r")\b")
            if asset_vars
            else None
        )

        for m in JS_FS_READ_RE.finditer(code):
            open_paren = m.end() - 1
            close_after = skip_balanced(code, open_paren, "(", ")")
            args = code[open_paren:close_after]
            args_no_strings = JS_STR_LIT_RE.sub(" ", args)
            if JS_SOURCE_ASSET_RE.search(args) or (asset_var_re and asset_var_re.search(args_no_strings)):
                ln = line_of(code, m.start())
                violations.append(
                    f"{rel}:{ln}: JS anti-cement violation (reading production .js/.html/.css source text in test)"
                )

    for rel in prod_files:
        abs_path = os.path.join(root, rel)
        with open(abs_path, "r", encoding="utf-8") as fh:
            line_count = sum(1 for _ in fh)

        ceiling = LEGACY_PROD_FILE_CEILINGS.get(rel, MAX_PROD_FILE_LINES)
        if line_count > ceiling:
            kind = "legacy non-increasing ceiling" if rel in LEGACY_PROD_FILE_CEILINGS else "max"
            violations.append(f"{rel}: production file has {line_count} lines ({kind} {ceiling})")

    if violations:
        print("check-test-health failed:", file=sys.stderr)
        for v in violations:
            print(f"  - {v}", file=sys.stderr)
        sys.exit(1)

    print(
        f"check-test-health: ok ({len(go_tests)} go test, {len(js_tests)} js test, {len(prod_files)} prod files)"
    )


if __name__ == "__main__":
    main()
PY
