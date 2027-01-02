#!/usr/bin/env bash
# With "push" it is run by the maintainer of the release, and by nobody else: a tag that
# is out never moves. rehearse.sh runs it against a copy.
# 2-tags.sh VERSION COMMIT [push]: check COMMIT and make the 12 tags; only with
# "push" they go out, all in one push that lands whole or not at all.
source "$(dirname "$0")/lib.sh"
C=$(git rev-parse "$2^{commit}"); tags=()
git fetch -q origin main
git merge-base --is-ancestor "$C" origin/main || die "$2 is not on origin/main"
for m in $MODULES; do
  f=go.mod; [ "$m" = . ] || f=$m/go.mod
  mod=$(git show "$C:$f") || die "$f is not in $2"
  grep -qx "module $(path_of $m)" <<<"$mod" || die "$f has another path"
  bad=$(grep -E "^(require )?[[:space:]]*$P(/[a-z0-9/]+)? v" <<<"$mod" | grep -vE " $VERSION( |\$)" || true)
  [ -z "$bad" ] || die "$f does not require $VERSION: $bad"
  t=$(tag_of $m $VERSION); tags+=("refs/tags/$t")
  [ -z "$(git ls-remote --tags origin "refs/tags/$t")" ] || die "$t is on the remote already; a published tag never moves, take the next number"
done
for m in $MODULES; do t=$(tag_of $m $VERSION)
  if at=$(git rev-parse -q --verify "$t^{commit}"); then [ "$at" = "$C" ] || die "local tag $t is on another commit"
  else git tag -a "$t" -m "$t" "$C"; fi
done
echo "12 tags on $(git log -1 --format='%h %s' "$C")"; printf '  %s\n' "${tags[@]#refs/tags/}"
[ "${3:-}" = push ] && git push --atomic origin "${tags[@]}" || echo "not pushed (add: push)"
