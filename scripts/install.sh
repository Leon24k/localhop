#!/usr/bin/env sh
set -eu

REPO="Leon24k/localhop"
BIN_NAME="${LOCALHOP_BIN:-localhop}"
INSTALL_DIR="${LOCALHOP_INSTALL_DIR:-$HOME/.local/bin}"

OS="$(uname -s)"
ARCH="$(uname -m)"

case "$OS" in
  Darwin)
    case "$ARCH" in
      arm64|aarch64) TARGET="aarch64-apple-darwin" ;;
      x86_64)        TARGET="x86_64-apple-darwin" ;;
      *) echo "Unsupported macOS arch: $ARCH" >&2; exit 1 ;;
    esac
    ;;
  Linux)
    case "$ARCH" in
      x86_64|amd64)  TARGET="x86_64-unknown-linux-gnu" ;;
      aarch64|arm64) TARGET="aarch64-unknown-linux-gnu" ;;
      *) echo "Unsupported Linux arch: $ARCH" >&2; exit 1 ;;
    esac
    ;;
  *)
    echo "Unsupported OS: $OS. Use 'cargo install localhop' or Windows zip from GitHub Releases." >&2
    exit 1
    ;;
esac

if [ -n "${LOCALHOP_VERSION:-}" ]; then
  TAG="$LOCALHOP_VERSION"
else
  TAG="$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
  if [ -z "$TAG" ]; then
    echo "Could not determine latest release tag from GitHub (is a release published yet?)." >&2
    exit 1
  fi
fi

if command -v sha256sum >/dev/null 2>&1; then
  compute_sha256() { sha256sum "$1" | awk '{print tolower($1)}'; }
elif command -v shasum >/dev/null 2>&1; then
  compute_sha256() { shasum -a 256 "$1" | awk '{print tolower($1)}'; }
else
  echo "Error: neither sha256sum nor shasum is installed; cannot verify download checksum." >&2
  exit 1
fi

ARCHIVE="${BIN_NAME}-${TAG}-${TARGET}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${TAG}"
URL="${BASE_URL}/${ARCHIVE}"
SUMS_URL="${BASE_URL}/SHA256SUMS.txt"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo "Downloading ${BIN_NAME} ${TAG} (${TARGET})..."
curl -fsSL "$URL" -o "${TMP_DIR}/${ARCHIVE}"
curl -fsSL "$SUMS_URL" -o "${TMP_DIR}/SHA256SUMS.txt"

EXPECTED_SHA="$(awk -v file="$ARCHIVE" '
  {
    sub(/\r$/, "")
    name = $2
    sub(/^\*/, "", name)
    if (name == file && length($1) == 64 && $1 ~ /^[0-9A-Fa-f]+$/) {
      print tolower($1)
      exit
    }
  }
' "${TMP_DIR}/SHA256SUMS.txt")"

if [ -z "$EXPECTED_SHA" ]; then
  echo "Error: checksum for ${ARCHIVE} not found in SHA256SUMS.txt for release ${TAG}." >&2
  exit 1
fi

ACTUAL_SHA="$(compute_sha256 "${TMP_DIR}/${ARCHIVE}")"
if [ "$ACTUAL_SHA" != "$EXPECTED_SHA" ]; then
  echo "Error: SHA-256 checksum mismatch for ${ARCHIVE}." >&2
  echo "  expected: ${EXPECTED_SHA}" >&2
  echo "  actual:   ${ACTUAL_SHA}" >&2
  exit 1
fi

tar -xzf "${TMP_DIR}/${ARCHIVE}" -C "$TMP_DIR"

mkdir -p "$INSTALL_DIR"
install -m 755 "${TMP_DIR}/${BIN_NAME}" "${INSTALL_DIR}/${BIN_NAME}"

echo "Installed ${BIN_NAME} to ${INSTALL_DIR}/${BIN_NAME}"
case ":$PATH:" in
  *":${INSTALL_DIR}:"*) ;;
  *)
    echo ""
    echo "Add ${INSTALL_DIR} to your PATH:"
    echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    ;;
esac
