#!/bin/sh
set -eu
cd "$(dirname "$0")"
: "${HURDLY_BINARY:?Set HURDLY_BINARY to the separately built Darwin executable}"
: "${VERSION:=0.0.0}"
printf '%s\n' "$VERSION" | LC_ALL=C grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$' || { echo 'VERSION must be MAJOR.MINOR.PATCH' >&2; exit 1; }
if { [ -n "${APPLICATION_SIGN_IDENTITY:-}" ] && [ -z "${INSTALLER_SIGN_IDENTITY:-}" ]; } ||
   { [ -z "${APPLICATION_SIGN_IDENTITY:-}" ] && [ -n "${INSTALLER_SIGN_IDENTITY:-}" ]; }; then
  echo 'Set both signing identities, or neither' >&2
  exit 1
fi
out="${OUTPUT_DIR:-$PWD/build}"
mkdir -p "$out"
stage=$(mktemp -d "${TMPDIR:-/tmp}/hurdly-package.XXXXXXXX")
cleanup() { find "$stage" -depth -delete; }
trap cleanup EXIT HUP INT TERM
mkdir -p "$stage/usr/local/libexec/hurdly" "$stage/Library/LaunchDaemons" "$stage/Library/LaunchAgents" "$stage/Applications/Hurdly Notifications.app/Contents/MacOS"
install -m 755 "$HURDLY_BINARY" "$stage/usr/local/libexec/hurdly/hurdly"
install -m 644 com.github.d1ys3nk0.hurdly.plist "$stage/Library/LaunchDaemons/"
install -m 644 com.github.d1ys3nk0.hurdly.notifications.plist "$stage/Library/LaunchAgents/"
install -m 644 Info.plist "$stage/Applications/Hurdly Notifications.app/Contents/Info.plist"
/usr/libexec/PlistBuddy -c "Set :CFBundleShortVersionString $VERSION" "$stage/Applications/Hurdly Notifications.app/Contents/Info.plist"
/usr/libexec/PlistBuddy -c "Set :CFBundleVersion $VERSION" "$stage/Applications/Hurdly Notifications.app/Contents/Info.plist"
swiftc -parse-as-library -O Notifications.swift -o "$stage/Applications/Hurdly Notifications.app/Contents/MacOS/HurdlyNotifications"
if [ -n "${APPLICATION_SIGN_IDENTITY:-}" ]; then
  codesign --force --options runtime --sign "$APPLICATION_SIGN_IDENTITY" "$stage/usr/local/libexec/hurdly/hurdly"
  codesign --force --options runtime --sign "$APPLICATION_SIGN_IDENTITY" "$stage/Applications/Hurdly Notifications.app"
fi
if [ -n "${INSTALLER_SIGN_IDENTITY:-}" ]; then
  pkgbuild --root "$stage" --identifier com.github.d1ys3nk0.hurdly.package --version "$VERSION" --ownership recommended --sign "$INSTALLER_SIGN_IDENTITY" "$out/Hurdly.pkg"
else
  pkgbuild --root "$stage" --identifier com.github.d1ys3nk0.hurdly.package --version "$VERSION" --ownership recommended "$out/Hurdly.pkg"
fi
