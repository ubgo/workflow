#!/usr/bin/env bash
# rehearse.sh [COMMIT]: the release of COMMIT (default HEAD) from end to end, as
# v0.3.0-rc.1 and then as v0.3.0, against a throwaway copy of the repository in a new
# folder. It pushes to that copy only and needs no secret. The job "release rehearsal"
# of .github/workflows/test.yml runs it.
#
# Not rehearsed, since they exist only on GitHub: the gh commands that 4-notes.sh
# prints, and the public proxy of Go for our own modules.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SRC=$(git rev-parse --show-toplevel); C=$(git rev-parse "${1:-HEAD}^{commit}")
GOCACHE=$(go env GOCACHE); export GOCACHE
OLD=$(git rev-parse 'origin/main^{commit}')
W=$(mktemp -d); trap 'chmod -R u+w "$W"; rm -rf "$W"' EXIT
stop() { echo "STOP: $*" >&2; exit 1; }

git init -q --bare -b main "$W/origin.git"
git -C "$W/origin.git" fetch -q "$SRC" "$OLD:refs/heads/main" 'refs/tags/*:refs/tags/*'
# From here on github.com/ubgo/workflow is the copy, for git and for the go command.
cat > "$W/gitconfig" <<EOF
[url "file://$W/origin.git"]
	insteadOf = https://github.com/ubgo/workflow
[user]
	name = release rehearsal
	email = rehearsal@example.com
[safe]
	directory = *
EOF
export GIT_CONFIG_GLOBAL=$W/gitconfig GIT_CONFIG_NOSYSTEM=1
git clone -q "$W/origin.git" "$W/work"; cd "$W/work"
[ "$(git remote get-url --push origin)" = "$W/origin.git" ] || stop "origin is not the copy"
git fetch -q "$SRC" "$C:refs/heads/next"

prepare() { bash "$HERE/1-prepare.sh" "$@"; }
# merge squashes the branch of a version into main, as the button on GitHub does.
merge() {
  local c; c=$(git commit-tree "release/$1^{tree}" -p origin/main -F "$HERE/message-$1.txt")
  git push -q origin "$c:refs/heads/main"; git fetch -q origin
}
tags() { bash "$HERE/2-tags.sh" "$1" origin/main push; }
# outside asks for the modules as a stranger does: from the copy, by its tags.
outside() {
  GONOPROXY=github.com/ubgo/workflow GONOSUMDB=github.com/ubgo/workflow GOMODCACHE="$W/mod" bash "$HERE/3-outside.sh" "$@"
}

echo "-- main moved: the script must stop"
moved=$(git commit-tree 'origin/main^{tree}' -p origin/main -m moved)
git push -q origin "$moved:refs/heads/main"
if said=$(prepare v0.3.0-rc.1 next "$W/moved" 2>&1); then stop "it went on though main moved"; fi
grep -q 'main moved' <<<"$said" || stop "it stopped for another reason: $said"
git push -q -f origin "$OLD:refs/heads/main"; git fetch -q origin

folded=yes
if ! prepare v0.3.0-rc.1 next "$W/unfolded" >"$W/said" 2>&1; then
  grep -q 'under \[Unreleased\]' "$W/said" || { cat "$W/said"; stop "1-prepare.sh failed for another reason"; }
  folded=no
  echo "-- the changelog has entries under [Unreleased]: the script stopped, as it must"
  echo "   NOTE: they are left out of this copy, so the notes rehearsed here are not the final ones"
  git worktree add -q "$W/next" next
  (cd "$W/next"
   awk '/^## /{on=/^## \[Unreleased\]/; print; if (on) print ""; next} !on' CHANGELOG.md > "$W/changelog"
   cp "$W/changelog" CHANGELOG.md
   git commit -qam "rehearsal: nothing under [Unreleased]")
else
  git worktree remove --force "$W/unfolded"; git branch -q -D release/v0.3.0-rc.1
fi

echo "-- v0.3.0-rc.1"
prepare v0.3.0-rc.1 next "$W/rc1"; merge v0.3.0-rc.1
echo "-- a revert of the merge gives the main of today"
git worktree add -q --detach "$W/revert" origin/main
(cd "$W/revert" && git revert --no-edit HEAD >/dev/null)
[ "$(git -C "$W/revert" rev-parse 'HEAD^{tree}')" = "$(git rev-parse "$OLD^{tree}")" ] || stop "the revert left other files"
tags v0.3.0-rc.1; outside v0.3.0-rc.1

echo "-- v0.3.0"
prepare v0.3.0 origin/main "$W/final"; merge v0.3.0
tags v0.3.0; outside v0.3.0 v0.3
(cd "$W/final" && bash "$HERE/4-notes.sh" v0.3.0 "$W/notes")
[ $folded = yes ] || echo "NOTE: rehearsed without what is under [Unreleased]; fold it into [0.3.0, every module] before the release"
echo "REHEARSED ${C:0:8}: nothing left this machine"
