#!/bin/sh
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
set -- "$SCRIPT_DIR"/com/server/*.java "$SCRIPT_DIR"/com/pathoram/*.java \
	"$SCRIPT_DIR"/com/client/*.java "$SCRIPT_DIR"/com/example/*.java

javac --release 17 -cp "$SCRIPT_DIR:$SCRIPT_DIR/lib/guava-33.0.0-jre.jar" "$@"
