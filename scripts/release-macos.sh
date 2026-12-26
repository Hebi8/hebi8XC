#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/release-macos.sh <vX.Y.Z> [--dry-run] [--skip-notarize]

Build all 6 release targets from a clean detached git worktree, sign the macOS
binaries with Apple Developer ID Application (hardened runtime + timestamp),
notarize them with Apple notarytool, verify version stamping and signatures,
generate checksums.txt, and publish to GitHub Releases via gh.

Options:
  --dry-run        Build, sign, (optionally) notarize, verify, and checksum
                   without creating or uploading a GitHub Release. If <tag>
                   does not exist locally yet, builds from HEAD.
  --skip-notarize  Skip xcrun notarytool submission (only allowed together with
                   --dry-run for local packaging smoke tests).
  -h, --help       Show this help message.

Environment variables:
  APPLE_SIGNING_IDENTITY   Optional codesign identity (SHA-1 or common name).
                           Defaults to auto-discovering a unique
                           "Developer ID Application: " identity in Keychain.
  APPLE_NOTARY_PROFILE     Keychain profile name for xcrun notarytool.
  APPLE_API_KEY_PATH       Path to App Store Connect API .p8 key file.
  APPLE_API_KEY_P8_BASE64  Base64-encoded App Store Connect API .p8 key.
  APPLE_API_KEY_ID         App Store Connect API Key ID (with key path/base64).
  APPLE_API_ISSUER_ID      App Store Connect Issuer ID (with key path/base64).
  GH_REPO                  Target GitHub repo (default: Hebi8/hebi8XC).
EOF
}

if [[ "$(uname -s)" != "Darwin" ]]; then
  echo "error: scripts/release-macos.sh must be run on macOS" >&2
  exit 1
fi

if ! command -v go >/dev/null 2>&1 && [[ -x "$HOME/.local/go/bin/go" ]]; then
  export PATH="$HOME/.local/go/bin:$PATH"
fi

TAG=""
DRY_RUN=0
SKIP_NOTARIZE=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      usage
      exit 0
      ;;
    --dry-run)
      DRY_RUN=1
      ;;
    --skip-notarize)
      SKIP_NOTARIZE=1
      ;;
    -*)
      echo "error: unknown flag: $1" >&2
      usage >&2
      exit 1
      ;;
    *)
      if [[ -n "$TAG" ]]; then
        echo "error: unexpected positional argument: $1" >&2
        usage >&2
        exit 1
      fi
      TAG="$1"
      ;;
  esac
  shift
done

if [[ -z "$TAG" ]]; then
  echo "error: release tag <vX.Y.Z> is required" >&2
  usage >&2
  exit 1
fi

num='(0|[1-9][0-9]*)'
id="($num|[0-9A-Za-z-]*[A-Za-z-][0-9A-Za-z-]*)"
semver="^v$num\.$num\.$num(-$id(\.$id)*)?$"
if [[ ! "$TAG" =~ $semver ]]; then
  echo "error: tag $TAG is not a valid SemVer tag (expected vX.Y.Z or vX.Y.Z-prerelease)" >&2
  exit 1
fi

if (( SKIP_NOTARIZE == 1 && DRY_RUN == 0 )); then
  echo "error: --skip-notarize is only allowed together with --dry-run" >&2
  exit 1
fi

need_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "error: required command not found on PATH: $1" >&2
    exit 1
  fi
}

for cmd in git go codesign security tar zip unzip shasum; do
  need_cmd "$cmd"
done
if (( SKIP_NOTARIZE == 0 )); then
  need_cmd xcrun
  need_cmd plutil
fi
if (( DRY_RUN == 0 )); then
  need_cmd gh
fi

REPO_ROOT="$(git rev-parse --show-toplevel)"
GH_REPO_TARGET="${GH_REPO:-${GITHUB_REPOSITORY:-Hebi8/hebi8XC}}"

TAG_EXISTS=0
if git -C "$REPO_ROOT" rev-parse -q --verify "refs/tags/${TAG}^{commit}" >/dev/null 2>&1; then
  TARGET_REF="refs/tags/${TAG}"
  TAG_EXISTS=1
elif (( DRY_RUN == 1 )); then
  TARGET_REF="HEAD"
  echo "note: tag ${TAG} does not exist yet; --dry-run will build from HEAD" >&2
else
  echo "error: git tag ${TAG} does not exist locally; create the tag first before publishing" >&2
  exit 1
fi

# Resolve signing identity early so missing or ambiguous Keychain certificates fail fast.
SIGN_IDENTITY="${APPLE_SIGNING_IDENTITY:-}"
if [[ -z "$SIGN_IDENTITY" ]]; then
  discovered="$(security find-identity -v -p codesigning | awk '/"Developer ID Application: / {print $2}' | sort -u)"
  if [[ -z "$discovered" ]]; then
    echo "error: no valid \"Developer ID Application: \" signing identity found in Keychain (set APPLE_SIGNING_IDENTITY to specify one)" >&2
    exit 1
  fi
  id_count="$(printf '%s\n' "$discovered" | wc -l | tr -d '[:space:]')"
  if [[ "$id_count" -ne 1 ]]; then
    echo "error: multiple \"Developer ID Application: \" identities found in Keychain; set APPLE_SIGNING_IDENTITY explicitly" >&2
    exit 1
  fi
  id_re='^[[:xdigit:]]{40}$'
  if [[ ! "$discovered" =~ $id_re ]]; then
    echo "error: unexpected signing identity fingerprint: $discovered" >&2
    exit 1
  fi
  SIGN_IDENTITY="$discovered"
fi

# Validate notarization credentials early when notarization is enabled.
NOTARY_MODE=""
NOTARY_PROFILE="${APPLE_NOTARY_PROFILE:-}"
NOTARY_KEY_PATH="${APPLE_API_KEY_PATH:-}"
NOTARY_KEY_P8_B64="${APPLE_API_KEY_P8_BASE64:-}"
NOTARY_KEY_ID="${APPLE_API_KEY_ID:-}"
NOTARY_ISSUER_ID="${APPLE_API_ISSUER_ID:-}"
export -n APPLE_API_KEY_P8_BASE64 APPLE_API_KEY_ID APPLE_API_ISSUER_ID || true

if (( SKIP_NOTARIZE == 0 )); then
  if [[ -n "$NOTARY_PROFILE" ]]; then
    NOTARY_MODE="profile"
  elif [[ -n "$NOTARY_KEY_ID" && -n "$NOTARY_ISSUER_ID" && ( -n "$NOTARY_KEY_PATH" || -n "$NOTARY_KEY_P8_B64" ) ]]; then
    if [[ -n "$NOTARY_KEY_PATH" && ! -r "$NOTARY_KEY_PATH" ]]; then
      echo "error: APPLE_API_KEY_PATH is not readable: $NOTARY_KEY_PATH" >&2
      exit 1
    fi
    NOTARY_MODE="apikey"
  else
    echo "error: notarization requires APPLE_NOTARY_PROFILE or (APPLE_API_KEY_PATH|APPLE_API_KEY_P8_BASE64 + APPLE_API_KEY_ID + APPLE_API_ISSUER_ID)" >&2
    echo "       pass --dry-run --skip-notarize for a local packaging smoke test" >&2
    exit 1
  fi
fi

if (( DRY_RUN == 0 )); then
  if ! gh auth status >/dev/null 2>&1; then
    echo "error: gh CLI is not authenticated; run 'gh auth login' first" >&2
    exit 1
  fi
fi

TMP_BASE="${TMPDIR:-/tmp}"
TMP_ROOT="$(mktemp -d "${TMP_BASE%/}/h8c-release.XXXXXXXX")"
WORKTREE_DIR="$TMP_ROOT/src"
STAGE_DIR="$TMP_ROOT/stage"
WORK_DIR="$TMP_ROOT/work"
DIST_DIR="$STAGE_DIR/dist"

cleanup() {
  git -C "$REPO_ROOT" worktree remove --force "$WORKTREE_DIR" >/dev/null 2>&1 || true
  rm -rf "$TMP_ROOT"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

mkdir -p "$STAGE_DIR" "$WORK_DIR" "$DIST_DIR"

echo "==> Creating clean detached worktree at ${TARGET_REF}"
git -C "$REPO_ROOT" worktree add --detach --quiet "$WORKTREE_DIR" "$TARGET_REF"
if [[ -n "$(git -C "$WORKTREE_DIR" status --porcelain)" ]]; then
  echo "error: detached worktree is not clean" >&2
  exit 1
fi

pack_tar() {
  local src_dir="$1"
  local archive="$2"
  COPYFILE_DISABLE=1 tar --no-mac-metadata --no-xattrs \
    --uid 0 --gid 0 --uname root --gname wheel \
    -C "$src_dir" -czf "$archive" h8c
  if [[ "$(tar -tzf "$archive")" != "h8c" ]]; then
    echo "error: unexpected tar entries in $archive" >&2
    exit 1
  fi
}

build_linux() {
  local arch="$1"
  local dir="$WORK_DIR/linux_${arch}"
  mkdir -p "$dir"
  (
    cd "$WORKTREE_DIR"
    CGO_ENABLED=0 GOOS=linux GOARCH="$arch" \
      go build -trimpath -buildvcs=true -o "$dir/h8c" ./cmd/h8c
  )
  chmod 0755 "$dir/h8c"
  pack_tar "$dir" "$DIST_DIR/h8c_${TAG}_linux_${arch}.tar.gz"
}

build_darwin_raw() {
  local arch="$1"
  local dir="$STAGE_DIR/darwin_${arch}"
  mkdir -p "$dir"
  (
    cd "$WORKTREE_DIR"
    CGO_ENABLED=0 GOOS=darwin GOARCH="$arch" \
      go build -trimpath -buildvcs=true -o "$dir/h8c" ./cmd/h8c
  )
  chmod 0755 "$dir/h8c"
}

build_windows() {
  local arch="$1"
  local dir="$WORK_DIR/windows_${arch}"
  local archive="$DIST_DIR/h8c_${TAG}_windows_${arch}.zip"
  mkdir -p "$dir"
  (
    cd "$WORKTREE_DIR"
    CGO_ENABLED=0 GOOS=windows GOARCH="$arch" \
      go build -trimpath -buildvcs=true -o "$dir/h8c.exe" ./cmd/h8c
  )
  (
    cd "$dir"
    zip -q "$archive" h8c.exe
  )
  if [[ "$(unzip -Z1 "$archive")" != "h8c.exe" ]]; then
    echo "error: unexpected zip entries in $archive" >&2
    exit 1
  fi
}

echo "==> Building all 6 release targets (CGO_ENABLED=0, -buildvcs=true)"
pids=()
build_linux amd64 & pids+=($!)
build_linux arm64 & pids+=($!)
build_darwin_raw amd64 & pids+=($!)
build_darwin_raw arm64 & pids+=($!)
build_windows amd64 & pids+=($!)
build_windows arm64 & pids+=($!)

rc=0
for pid in "${pids[@]}"; do
  wait "$pid" || rc=$?
done
if (( rc != 0 )); then
  exit "$rc"
fi

echo "==> Signing macOS binaries with Developer ID Application"
for arch in amd64 arm64; do
  bin="$STAGE_DIR/darwin_${arch}/h8c"
  chmod 0755 "$bin"
  codesign --force --sign "$SIGN_IDENTITY" --timestamp --options runtime \
    --identifier io.github.hebi8.h8c "$bin"
  codesign --verify --strict "$bin"

  req_out="$(codesign -d -r- "$bin" 2>&1)"
  if [[ "$req_out" != *'identifier "io.github.hebi8.h8c"'* ]]; then
    echo "error: unexpected designated requirement for $bin" >&2
    exit 1
  fi

  dvvv_out="$(codesign -dvvv "$bin" 2>&1)"
  if [[ "$dvvv_out" == *"TeamIdentifier=not set"* ]] || ! printf '%s\n' "$dvvv_out" | grep -qE '^TeamIdentifier=[A-Za-z0-9]+$'; then
    echo "error: signed binary $bin is missing a valid Apple TeamIdentifier (refusing ad-hoc or self-signed release)" >&2
    exit 1
  fi
done

if (( SKIP_NOTARIZE == 1 )); then
  echo "==> Skipping notarization (--dry-run --skip-notarize)"
else
  echo "==> Submitting macOS binaries for Apple notarization"
  notary_zip="$TMP_ROOT/h8c-notary.zip"
  notary_json="$TMP_ROOT/notary.json"
  (
    cd "$STAGE_DIR"
    zip -q "$notary_zip" darwin_amd64/h8c darwin_arm64/h8c
  )

  if [[ "$NOTARY_MODE" == "profile" ]]; then
    xcrun notarytool submit "$notary_zip" \
      --keychain-profile "$NOTARY_PROFILE" \
      --wait --timeout 30m --output-format json | tee "$notary_json"
  else
    key_file="$NOTARY_KEY_PATH"
    if [[ -z "$key_file" ]]; then
      key_file="$TMP_ROOT/AuthKey.p8"
      (
        umask 077
        printf '%s' "$NOTARY_KEY_P8_B64" | tr -d '[:space:]' | base64 --decode > "$key_file"
      )
      test -s "$key_file"
    fi
    xcrun notarytool submit "$notary_zip" \
      --key "$key_file" \
      --key-id "$NOTARY_KEY_ID" \
      --issuer "$NOTARY_ISSUER_ID" \
      --wait --timeout 30m --output-format json | tee "$notary_json"
    if [[ -z "$NOTARY_KEY_PATH" ]]; then
      rm -f "$key_file"
    fi
  fi

  status="$(plutil -extract status raw -o - "$notary_json")"
  if [[ "$status" != "Accepted" ]]; then
    echo "error: notarization failed with status: ${status}" >&2
    exit 1
  fi
fi

echo "==> Verifying darwin/arm64 version output and signatures"
for arch in amd64 arm64; do
  codesign --verify --strict "$STAGE_DIR/darwin_${arch}/h8c"
done

ver_out="$("$STAGE_DIR/darwin_arm64/h8c" version)"
printf '%s\n' "$ver_out"
line_count="$(printf '%s\n' "$ver_out" | wc -l | tr -d '[:space:]')"
line1="$(printf '%s\n' "$ver_out" | sed -n '1p')"
line2="$(printf '%s\n' "$ver_out" | sed -n '2p')"
line3="$(printf '%s\n' "$ver_out" | sed -n '3p')"

if [[ "$line_count" -ne 3 ]]; then
  echo "error: unexpected darwin/arm64 version line count: ${line_count} (want 3)" >&2
  exit 1
fi
if (( TAG_EXISTS == 1 )); then
  if [[ "$line1" != "h8c ${TAG}" ]]; then
    echo "error: unexpected darwin/arm64 version header: ${line1} (want: h8c ${TAG})" >&2
    exit 1
  fi
else
  if [[ "$line1" != h8c\ * || "$line1" == *+dirty ]]; then
    echo "error: unexpected untagged dry-run version header: ${line1}" >&2
    exit 1
  fi
  echo "note: skipping exact tag match (${line1} vs h8c ${TAG}) because ${TAG} is not tagged yet" >&2
fi
printf '%s\n' "$line2" | grep -Ex 'commit [0-9a-f]{12}' >/dev/null || {
  echo "error: unexpected darwin/arm64 commit line: ${line2}" >&2
  exit 1
}
printf '%s\n' "$line3" | grep -Ex 'protocol [0-9]+' >/dev/null || {
  echo "error: unexpected darwin/arm64 protocol line: ${line3}" >&2
  exit 1
}

echo "==> Packaging macOS release archives"
for arch in amd64 arm64; do
  pack_tar "$STAGE_DIR/darwin_${arch}" "$DIST_DIR/h8c_${TAG}_darwin_${arch}.tar.gz"
done

echo "==> Generating and verifying checksums.txt"
(
  cd "$DIST_DIR"
  LC_ALL=C shasum -a 256 \
    "h8c_${TAG}_darwin_amd64.tar.gz" \
    "h8c_${TAG}_darwin_arm64.tar.gz" \
    "h8c_${TAG}_linux_amd64.tar.gz" \
    "h8c_${TAG}_linux_arm64.tar.gz" \
    "h8c_${TAG}_windows_amd64.zip" \
    "h8c_${TAG}_windows_arm64.zip" \
    > checksums.txt
  shasum -a 256 -c checksums.txt
  test "$(wc -l < checksums.txt | tr -d '[:space:]')" -eq 6
  test "$(find . -maxdepth 1 -type f | wc -l | tr -d '[:space:]')" -eq 7
)

if (( DRY_RUN == 1 )); then
  echo "==> [dry-run] Release artifacts verified (skipping gh release publish for ${TAG} in ${GH_REPO_TARGET}):"
  cat "$DIST_DIR/checksums.txt"
  exit 0
fi

echo "==> Publishing GitHub Release ${TAG} to ${GH_REPO_TARGET}"
if gh release view "$TAG" -R "$GH_REPO_TARGET" >/dev/null 2>&1; then
  gh release upload "$TAG" "$DIST_DIR"/* --clobber -R "$GH_REPO_TARGET"
  if [[ "$TAG" == *-* ]]; then
    gh release edit "$TAG" --prerelease -R "$GH_REPO_TARGET"
  fi
else
  args=(--verify-tag --generate-notes)
  if [[ "$TAG" == *-* ]]; then
    args+=(--prerelease)
  fi
  gh release create "$TAG" "$DIST_DIR"/* "${args[@]}" -R "$GH_REPO_TARGET"
fi
