#!/usr/bin/env bash
# For a real release it is run by the maintainer of the release (rehearse.sh runs it
# against a copy).
# 1-prepare.sh VERSION FROM DIR: make branch release/VERSION in a new worktree
# DIR: ONE commit on top of origin/main with the tree of FROM (v03 for rc.1,
# origin/main after it) and every module requiring VERSION. Pushes nothing.
source "$(dirname "$0")/lib.sh"
HERE=$(cd "$(dirname "$0")" && pwd); FROM=$2; DIR=$3
MSG=$HERE/message-$VERSION.txt; [ -s "$MSG" ] || die "no $MSG"
git fetch -q origin main
git merge-base --is-ancestor origin/main "$FROM" || die "$FROM does not contain origin/main: main moved. Merge origin/main into it first, or this release would undo what was merged there"
# The notes of the release are the section of its version, and nothing else.
left=$(git show "$FROM:CHANGELOG.md" | unreleased | { grep -vcE '^(#.*|[[:space:]]*)$' || true; })
[ "$left" -eq 0 ] || die "CHANGELOG.md has $left lines under [Unreleased], which the notes would leave out: fold them into [$(section_of $VERSION), every module] first"
git worktree add -q -b "release/$VERSION" "$DIR" origin/main
cd "$DIR"
git read-tree -u --reset "$FROM"
# The versions. replace stays: it serves this repository, users never see it.
git ls-files '*go.mod' | xargs sed -i -E "s#(github\.com/ubgo/workflow(/[a-z0-9/]+)?) v0\.(0\.0|3\.[0-9]+(-rc\.[0-9]+)?)( |\$)#\1 $VERSION\5#"
# Go answers "@v0.3" only once v0.3.0 is out, so a candidate's pages name the candidate.
case $VERSION in *-rc.*) ask=$VERSION ;; *) ask=v0.3 ;; esac
git grep -lE "$P(/[a-z0-9/-]+)?@v0\.3" -- '*.md' ':!CHANGELOG.md' | xargs sed -i -E "s#($P(/[a-z0-9/-]+)?@)v0\.3(\.0-rc\.[0-9]+)?([^.0-9]|\$)#\1$ask\4#g"
case $VERSION in *-rc.*) ;; *) sed -i -E "s/^## \[${VERSION#v}, every module\] - .*/## [${VERSION#v}, every module] - $(date +%F)/" CHANGELOG.md ;; esac
# Go reads "retract" only from the newest release of a module: a line that is lost
# here offers the withdrawn version again.
for m in $MODULES; do f=go.mod; [ "$m" = . ] || f=$m/go.mod
  was=$(git show "origin/main:$f" 2>/dev/null | grep '^retract' || true)
  [ -z "$was" ] || grep -qxF "$was" "$f" || die "$f lost: $was"
done
for m in $(git ls-files '*go.mod' ':!*/testdata/*' ':!.ds' ':!.lore' | xargs -n1 dirname); do
  (cd "$m" && GOWORK=off go list -mod=readonly -deps ./... >/dev/null) || die "$m does not load alone"
done
go build ./... && go run ./internal/tools/doccheck/readmeversion README.md docs/guides/operations.md && go run ./internal/tools/doccheck/snippets docs README.md
git add -A
git commit -q -F "$MSG"
echo "ready: $(git log -1 --format='%h %s')"
echo "files that differ from $FROM:"; git diff --stat "$FROM" HEAD | cat
