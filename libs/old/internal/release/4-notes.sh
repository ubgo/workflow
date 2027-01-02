#!/usr/bin/env bash
# 4-notes.sh VERSION DIR: write the text of each GitHub release, a file per tag,
# and print the commands that publish them. Runs none of them.
source "$(dirname "$0")/lib.sh"
D=$2; mkdir -p "$D"; base=${VERSION%-rc.*}
sect=$(awk -v h="## [${base#v}, every module]" 'index($0,h)==1{on=1;next} /^## \[/{on=0} on' CHANGELOG.md)
[ -n "$sect" ] || die "no section ${base#v} in CHANGELOG.md"
# Links of the changelog are relative to the repository; a release page needs whole ones.
root=$(sed -E "s#\]\((docs|README|SECURITY|CONTRIBUTING)#](https://$P/blob/$VERSION/\1#g" <<<"$sect")
what() { case $1 in
 lib) echo "Libraries for flows: \`ratelimit\` for outside APIs, \`guard\` for who may start what. New module.";;
 sqlstore) echo "Keeps runs in SQLite or Postgres. New tables beside those of v0.2, which it never touches. Needs Go 1.25. There is no MySQL.";;
 sqlstore/pgnotify) echo "Wakes workers through Postgres LISTEN/NOTIFY, so new work starts at once.";;
 sqlstore/pgxtx) echo "Starts a run inside your own pgx transaction.";;
 admin) echo "The JSON API and the page for operators. Same path as in v0.2, new API.";;
 cli) echo "The \`workflow\` command. Same path as in v0.2, new API.";;
 otel) echo "OpenTelemetry traces and metrics. Same path as in v0.2, new API.";;
 sentry) echo "Reports failures to Sentry. Same path as in v0.2, new API.";;
 recorder) echo "Keeps a history of runs. Same path as in v0.2, new API.";;
 recorder/sqlrecorder) echo "Keeps the history in SQLite, Postgres or MySQL, in new tables \`recorder_…\`. It does not read the history of v0.2.";;
 workflowvet) echo "Finds mistakes in flows, and changed types that would break waiting runs, before a deploy. New module.";;
 esac; }
for m in $MODULES; do t=$(tag_of $m $VERSION); f=$D/$(tr / _ <<<"$t").md; pre=; latest=--latest=false
  case $VERSION in *-rc.*) pre=" --prerelease"; echo "> A release candidate, to try before $base. \`go get -u\` does not pick it; ask for \`@$VERSION\`." >"$f"; echo >>"$f";; *) : >"$f"; [ $m = . ] && latest=--latest;; esac
  if [ $m = . ]; then echo "$root" >>"$f"
  else { what $m; echo; echo "    go get $(path_of $m)@$VERSION"; echo; echo "Moving from v0.2 changes your code and your tables: read [the notes of $VERSION](https://$P/releases/tag/$VERSION) first."; } >>"$f"; fi
  echo "gh release create '$t' -R ubgo/workflow --verify-tag$pre $latest --title '$t' --notes-file '$f'"
done
