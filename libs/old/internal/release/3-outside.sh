#!/usr/bin/env bash
# 3-outside.sh VERSION [NAME]: be a stranger. Get every module into an empty
# program, build it, run a flow, run both commands. NAME is how the docs write
# the version (v0.3); default VERSION. Uses no file of the repository.
source "$(dirname "$0")/lib.sh"
export GOWORK=off GOFLAGS=-modcacherw; N=${2:-$VERSION}; W=$(mktemp -d); echo "in $W"
one() { m=$1
  d=$W/$(tr / _ <<<"m_$m"); mkdir "$d"; cd "$d"; go mod init example.com/try >/dev/null 2>&1
  p=$(path_of $m); go get "$p@$N" >log 2>&1 || { cat log; die "go get $p@$N"; }
  got=$(go list -m -f '{{.Version}}' "$p"); [ "$got" = "$VERSION" ] || die "$p@$N gave $got"
  pk=$(go list -f '{{if ne .Name "main"}}{{.ImportPath}}{{end}}' "$p/..." 2>/dev/null | grep -v /internal/ || true)
  [ -n "$pk" ] || pk=$p
  { echo 'package main'; echo 'import ('; for i in $pk; do echo "_ \"$i\""; done; echo ')'; echo 'func main() {}'; } > main.go
  go mod tidy >log 2>&1 || { cat log; die "tidy with $p"; }
  go build -o /dev/null . || die "build with $p"
  other=$(go list -m all | grep "^$P" | grep -v " $VERSION\$" || true); [ -z "$other" ] || die "$p brings $other"
  echo "ok  $p $got  ($(wc -w <<<"$pk") packages)"
}
jobs=(); for m in $MODULES; do (one "$m") & jobs+=($!); [ $(( ${#jobs[@]} % 4 )) = 0 ] && wait "${jobs[@]: -4:1}" || true; done
for j in "${jobs[@]}"; do wait "$j" || die "a module failed, see above"; done
mkdir "$W/run"; cd "$W/run"; go mod init example.com/run >/dev/null 2>&1
cat > main.go <<'G'
package main

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
)

func main() {
	hello := workflow.Define("hello", func(_ workflow.Ctx, name string) (string, error) { return "hello " + name, nil })
	out, err := workflow.RunInline(context.Background(), hello, "release")
	fmt.Println(out, err)
}
G
go get "$P@$N" >log 2>&1; go mod tidy >>log 2>&1; [ "$(go run . 2>&1)" = "hello release <nil>" ] || { go run . || true; die "the flow did not run"; }
echo "ok  a flow runs"
go run "$P/workflowvet/cmd/workflowvet@$N" ./... || die workflowvet; echo "ok  workflowvet"
GOBIN=$W/bin go install "$P/cli/cmd/workflow@$N"; "$W/bin/workflow" -h >h 2>&1 || true; grep -qi usage h || { cat h; die cli; }; echo "ok  the workflow command"
echo "ALL GOOD for $VERSION"
