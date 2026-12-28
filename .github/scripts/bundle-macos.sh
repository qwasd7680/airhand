#!/usr/bin/env bash
# Run from client/ after tauri build --no-bundle. Only this step needs the signing secrets.
set -euo pipefail
target=${1:?missing macOS target}

if [[ -z "${APPLE_SIGNING_IDENTITY:-}${APPLE_CERTIFICATE:-}${APPLE_CERTIFICATE_PASSWORD:-}" ]]; then
  # GitHub passes unset secrets as empty strings. Tauri treats even empty values as configured.
  unset APPLE_SIGNING_IDENTITY APPLE_CERTIFICATE APPLE_CERTIFICATE_PASSWORD
  echo "::warning::Using ad-hoc signing. macOS permissions may need to be granted again after updates."
elif [[ -z "${APPLE_SIGNING_IDENTITY:-}" || -z "${APPLE_CERTIFICATE:-}" || -z "${APPLE_CERTIFICATE_PASSWORD:-}" ]]; then
  echo "::error::Set APPLE_SIGNING_IDENTITY (variable), APPLE_CERTIFICATE and APPLE_CERTIFICATE_PASSWORD (secrets) together."
  exit 1
fi

./node_modules/.bin/tauri bundle --target "$target"
unset APPLE_CERTIFICATE APPLE_CERTIFICATE_PASSWORD

app="src-tauri/target/$target/release/bundle/macos/Airhand.app"
codesign --verify --strict -R='identifier "app.airhand.client"' "$app"
if [[ -n "${APPLE_SIGNING_IDENTITY:-}" ]]; then
  signer=$(codesign -dvv "$app" 2>&1 | sed -n 's/^Authority=//p' | sed -n '1p')
  requirement=$(codesign -dr- "$app")
  if [[ "$signer" != "$APPLE_SIGNING_IDENTITY" || "$requirement" != *designated* || "$requirement" == *cdhash* ]]; then
    echo "::error::Airhand.app does not have the expected signing identity and stable designated requirement."
    exit 1
  fi
fi
