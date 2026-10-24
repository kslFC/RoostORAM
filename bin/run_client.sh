#!/bin/sh
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PROJECT_ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
cd "$PROJECT_ROOT" || exit 1

# Match Roost ORAM's default bucket storage location.
mkdir -p /tmp/serverStorage

# Set PATHORAM_READ_DIAGNOSTICS=1 to print per-READ path and eviction timings.
if [ "${PATHORAM_READ_DIAGNOSTICS:-0}" = "1" ]; then
	exec java -Dpathoram.readDiagnostics=true -cp "$SCRIPT_DIR:$SCRIPT_DIR/lib/guava-33.0.0-jre.jar" com.client.Client "$@"
fi

exec java -cp "$SCRIPT_DIR:$SCRIPT_DIR/lib/guava-33.0.0-jre.jar" com.client.Client "$@"
