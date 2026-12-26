#!/usr/bin/env bash
# make.sh: write the upgrade tests' fixtures, the databases the release
# named in go.mod leaves, into sqlstore/enginetest/testdata/upgrade/<release>.
#
#   scripts/upgrade-fixtures/make.sh v0.2.12
#
# It starts a throwaway Postgres 17 and MySQL 8.4 (Docker, random local
# ports), runs main.go on each engine plain and under the t_ prefix, dumps
# each database and gzips it, and removes the containers at exit, pass or
# fail. Postgres is dumped by Postgres 17's pg_dump (--inserts, no owner, no
# privileges), which Postgres 17 and 18 both load; MySQL by mysqldump; SQLite
# is the database file itself. The search_path line pg_dump writes is left
# out, since the tests load the dump through a pooled connection, and so are
# its \restrict and \unrestrict lines, which only psql reads.
set -euo pipefail
release=${1:?usage: make.sh <release, e.g. v0.2.12>}
here=$(cd "$(dirname "$0")" && pwd)
out=$here/../../sqlstore/enginetest/testdata/upgrade/$release
mkdir -p "$out"
tmp=$(mktemp -d)
pg=upgfix-pg-$$ my=upgfix-my-$$
cleanup() { docker rm -f "$pg" "$my" >/dev/null 2>&1 || true; rm -rf "$tmp"; }
trap cleanup EXIT
# A free local port each, picked here (Docker's own pick can collide under
# rootless Docker).
freeport() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }
pgport=$(freeport) myport=$(freeport)
docker run -d --name "$pg" -e POSTGRES_PASSWORD=fixture -p "127.0.0.1:$pgport:5432" postgres:17 >/dev/null
docker run -d --name "$my" -e MYSQL_ROOT_PASSWORD=fixture -p "127.0.0.1:$myport:3306" mysql:8.4 >/dev/null
until docker exec "$pg" pg_isready -U postgres >/dev/null 2>&1; do sleep 1; done
until docker exec "$my" mysqladmin ping -uroot -pfixture >/dev/null 2>&1; do sleep 1; done
sleep 2
(cd "$here" && GOWORK=off go build -o "$tmp/gen" .)
for tag in plain t; do
  prefix=""; [ "$tag" = t ] && prefix=t_
  db=fixture_$tag
  docker exec "$pg" psql -qU postgres -c "CREATE DATABASE $db" >/dev/null
  "$tmp/gen" -engine postgres -dsn "postgres://postgres:fixture@127.0.0.1:$pgport/$db?sslmode=disable" -prefix "$prefix"
  docker exec "$pg" pg_dump -U postgres --inserts --no-owner --no-privileges -d "$db" |
    grep -v "^SELECT pg_catalog.set_config('search_path'" | grep -v '^\\\(un\)\?restrict ' | gzip -9n > "$out/postgres-$tag.sql.gz"
  docker exec "$my" mysql -uroot -pfixture -e "CREATE DATABASE $db" 2>/dev/null
  "$tmp/gen" -engine mysql -dsn "root:fixture@tcp(127.0.0.1:$myport)/$db" -prefix "$prefix"
  docker exec "$my" mysqldump -uroot -pfixture --skip-comments --skip-dump-date "$db" 2>/dev/null | gzip -9n > "$out/mysql-$tag.sql.gz"
  "$tmp/gen" -engine sqlite -dsn "$tmp/$tag.db" -prefix "$prefix"
  gzip -9nc "$tmp/$tag.db" > "$out/sqlite-$tag.db.gz"
done
ls -la "$out"
