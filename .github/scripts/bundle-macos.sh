#!/usr/bin/env bash
# Keep the P12 and its temporary keychain scoped to the packaging step.
set -euo pipefail
target=${1:?missing macOS target}
if [[ -z "${APPLE_SIGNING_IDENTITY:-}${APPLE_CERTIFICATE:-}${APPLE_CERTIFICATE_PASSWORD:-}" ]]; then
  echo "::warning::Ad-hoc signing. macOS may require new permissions after updates."
  exec bash packaging/macos/build.sh "$target"
fi
if [[ -z "${APPLE_SIGNING_IDENTITY:-}" || -z "${APPLE_CERTIFICATE:-}" || -z "${APPLE_CERTIFICATE_PASSWORD:-}" ]]; then
  echo "::error::Set APPLE_SIGNING_IDENTITY, APPLE_CERTIFICATE and APPLE_CERTIFICATE_PASSWORD together."
  exit 1
fi
umask 077
work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/airhand-sign.XXXXXXXX")
chain="$work/signing.keychain-db"
cleanup() {
  security delete-keychain "$chain" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
printf '%s' "$APPLE_CERTIFICATE" | base64 -D > "$work/cert.p12"
unset APPLE_CERTIFICATE
password=$(openssl rand -hex 32)
security create-keychain -p "$password" "$chain"
security unlock-keychain -p "$password" "$chain"
security import "$work/cert.p12" -k "$chain" -P "$APPLE_CERTIFICATE_PASSWORD" -T /usr/bin/codesign
unset APPLE_CERTIFICATE_PASSWORD
security set-key-partition-list -S apple-tool:,apple:,codesign: -s -k "$password" "$chain" >/dev/null
AIRHAND_SIGNING_KEYCHAIN="$chain" bash packaging/macos/build.sh "$target"
