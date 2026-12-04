#!/bin/sh
set -eu

if [ "${MINI_INFLUX_DATA:-}" = /app/data/instance ] &&
   { [ -e /app/data/meta ] || [ -e /app/data/db ] || [ -e /app/data/wal ]; }; then
    echo 'Legacy data found in /app/data. Stop MiniInflux and move the existing database into /app/data/instance before starting this image. See docs/README.md.' >&2
    exit 1
fi

exec /app/MiniInflux "$@"
