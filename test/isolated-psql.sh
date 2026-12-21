#!/bin/sh
# Run each psql in a private directory for client-side COPY files.
set -eu
dir=$(mktemp -d)
trap 'rm -f "$dir/tdigest.txt" "$dir/tdigest.bin"; rmdir "$dir"' EXIT
(cd "$dir" && "$@")
