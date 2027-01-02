#!/bin/sh
# Prints the build overlay that puts onsql/memory.go in the place of the
# workflow/memory package, and a store in SQL in that of the inline tests. Run from the repository root.
root=$(pwd)
printf '{"Replace":{"%s/memory/onsql.go":"%s/sqlstore/enginetest/onsql/memory.go"' "$root" "$root"
for f in memory/*.go; do printf ',"%s/%s":""' "$root" "$f"; done
for p in undo update lib/ratelimit; do
	printf ',"%s/%s/store_test.go":"%s/%s/%s_store.go.txt"' "$root" "$p" "$root" sqlstore/enginetest/onsql "$(basename $p)"
done
printf '}}\n'
