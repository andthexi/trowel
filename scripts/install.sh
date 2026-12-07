#!/usr/bin/env bash
SOURCE="${BASH_SOURCE[0]}"
while [ -L "$SOURCE" ]; do
	SOURCE_DIR="${SOURCE%/*}"
	if [ "$SOURCE_DIR" = "$SOURCE" ]; then
		SOURCE_DIR="."
	fi
	SOURCE_DIR="$(cd -P "$SOURCE_DIR" >/dev/null 2>&1 && pwd)" || {
		printf 'Unable to resolve installer location.\n' >&2
		exit 1
	}
	LINK_TARGET="$(readlink "$SOURCE")" || {
		printf 'Unable to resolve installer symlink: %s\n' "$SOURCE" >&2
		exit 1
	}
	case "$LINK_TARGET" in
		/*) SOURCE="$LINK_TARGET" ;;
		*) SOURCE="$SOURCE_DIR/$LINK_TARGET" ;;
	esac
done
SCRIPT_DIR="${SOURCE%/*}"
if [ "$SCRIPT_DIR" = "$SOURCE" ]; then
	SCRIPT_DIR="."
fi
SCRIPT_DIR="$(cd -P "$SCRIPT_DIR" >/dev/null 2>&1 && pwd)" || {
	printf 'Unable to resolve installer directory.\n' >&2
	exit 1
}
TROWEL_ROOT="$(cd "$SCRIPT_DIR/.." >/dev/null 2>&1 && pwd -P)" || {
	printf 'Unable to resolve Trowel checkout.\n' >&2
	exit 1
}

if [ ! -f "$TROWEL_ROOT/package.json" ]; then
	printf 'Trowel package.json not found in owning checkout: %s\n' "$TROWEL_ROOT" >&2
	exit 1
fi
if [ ! -f "$TROWEL_ROOT/src/main.ts" ]; then
	printf 'Trowel src/main.ts not found in owning checkout: %s\n' "$TROWEL_ROOT" >&2
	exit 1
fi
if [ ! -f "$TROWEL_ROOT/bin/trowel" ]; then
	printf 'Trowel bin/trowel not found in owning checkout: %s\n' "$TROWEL_ROOT" >&2
	exit 1
fi
if [ ! -x "$TROWEL_ROOT/node_modules/.bin/tsx" ]; then
	printf 'Local Trowel tsx executable not found. Run pnpm install --frozen-lockfile in %s and retry.\n' "$TROWEL_ROOT" >&2
	exit 1
fi
if ! command -v node >/dev/null 2>&1; then
	printf 'Node.js 24.11.0 or newer in the 24.x line is required by package.json devEngines.runtime.\n' >&2
	exit 1
fi
NODE_VERSION="$(node --version 2>/dev/null)" || {
	printf 'Unable to read the installed Node.js version; Node.js 24.11.0 or newer in the 24.x line is required.\n' >&2
	exit 1
}
if [[ ! "$NODE_VERSION" =~ ^v([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
	printf 'Unable to parse Node.js version: %s\n' "$NODE_VERSION" >&2
	exit 1
fi
NODE_MAJOR="${BASH_REMATCH[1]}"
NODE_MINOR="${BASH_REMATCH[2]}"
if [ "$NODE_MAJOR" -ne 24 ] || [ "$NODE_MINOR" -lt 11 ]; then
	printf 'Node.js 24.11.0 or newer in the 24.x line is required by package.json devEngines.runtime; found %s.\n' "$NODE_VERSION" >&2
	exit 1
fi
if ! command -v npm >/dev/null 2>&1; then
	printf 'npm is required to link Trowel; install Node.js 24.11.0 or newer in the 24.x line and ensure npm is on PATH.\n' >&2
	exit 1
fi

printf 'Running npm link from Trowel checkout: %s\n' "$TROWEL_ROOT"
(
	cd "$TROWEL_ROOT" || exit 1
	npm link
)
LINK_STATUS=$?
if [ "$LINK_STATUS" -ne 0 ]; then
	exit "$LINK_STATUS"
fi
printf 'Trowel linked globally from %s.\n' "$TROWEL_ROOT"
