#!/bin/sh
# Builds the driver and lays it out as Docklet installs it:
#   dist/mongodb/manifest.json + dist/mongodb/docklet-driver-mongodb(.exe)
# Optional arguments: GOOS GOARCH, else this machine.
set -eu
cd "$(dirname "$0")/.."
os="${1:-$(go env GOOS)}"
arch="${2:-$(go env GOARCH)}"
exe=docklet-driver-mongodb
[ "$os" = windows ] && exe="$exe.exe"
rm -rf dist/mongodb
mkdir -p dist/mongodb
CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" go build -trimpath -ldflags="-s -w" -o "dist/mongodb/$exe" .
cp manifest.json dist/mongodb/
echo "$(pwd)/dist/mongodb"
