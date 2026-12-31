# Shared by the release scripts. Source it from the repository's root.
set -euo pipefail
export GOCACHE=${GOCACHE:-$(go env GOCACHE)}
P=github.com/ubgo/workflow
# Every module that gets a tag, each after the ones it needs. "." is the root.
MODULES=". lib sqlstore sqlstore/pgnotify sqlstore/pgxtx admin cli otel sentry recorder recorder/sqlrecorder workflowvet"
tag_of() { [ "$1" = . ] && echo "$2" || echo "$1/$2"; }
path_of() { [ "$1" = . ] && echo "$P" || echo "$P/$1"; }
# section_of is the version as the changelog names it: a candidate has that of its release.
section_of() { local v=${1#v}; echo "${v%-rc.*}"; }
# unreleased reads a changelog and prints what is under its heading [Unreleased].
unreleased() { awk '/^## /{on=/^## \[Unreleased\]/; next} on'; }
die() { echo "STOP: $*" >&2; exit 1; }
[[ "${1:-}" =~ ^v0\.3\.[0-9]+(-rc\.[0-9]+)?$ ]] || die "first argument: a version, v0.3.0-rc.1 or v0.3.0"
VERSION=$1
