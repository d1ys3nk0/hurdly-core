#!/bin/sh
set -eu
cd "$(dirname "$0")"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/hurdly-check.XXXXXXXX")
cleanup() { find "$tmp" -depth -delete; }
trap cleanup EXIT HUP INT TERM
plutil -lint Info.plist com.github.d1ys3nk0.hurdly.plist com.github.d1ys3nk0.hurdly.notifications.plist
swiftc -parse-as-library Notifications.swift -o "$tmp/helper"
actual=$(printf '%s\n' '{"type":"snapshot"}' '{"type":"update"}' 'invalid' | "$tmp/helper" --check-events)
expected=$(printf 'ignored\nupdate\nignored')
[ "$actual" = "$expected" ]
