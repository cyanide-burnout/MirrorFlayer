#!/bin/sh
# The compatibility matrix of README.md (Compatibility), one run after another
# on a Docker host through Tests/RemoteTest.sh:
#   Tests/MatrixTest.sh host [run ...]
# Without runs named, all of them. A log per run in LOGS (.work/matrix by
# default), a summary line per run; the status is that of the first failure.
set -u

HOST=${1:?usage: Tests/MatrixTest.sh host [run ...]}
shift

cd "$(dirname "$0")/.."
LOGS=${LOGS:-$(pwd)/.work/matrix}
mkdir -p "$LOGS"
rm -f "$LOGS/failed"
THREADED=tarantool/tarantool:3.9.0
status=0

matrix() {
  cat <<EOF
mariadb SERVER=mariadb
mysql SERVER=mysql
postgresql SERVER=postgresql
galera SERVER=galera
mariadb-thread SERVER=mariadb THREAD=1 TARANTOOL_IMAGE=$THREADED
mysql-thread SERVER=mysql THREAD=1 TARANTOOL_IMAGE=$THREADED
postgresql-thread SERVER=postgresql THREAD=1 TARANTOOL_IMAGE=$THREADED
mysql-pj-full SERVER=mysql PARTIAL_JSON=1 ROW_IMAGE=FULL
mysql-pj-minimal SERVER=mysql PARTIAL_JSON=1 ROW_IMAGE=MINIMAL
mysql-pj-noblob SERVER=mysql PARTIAL_JSON=1 ROW_IMAGE=NOBLOB
mysql-pj-minimal-thread SERVER=mysql PARTIAL_JSON=1 ROW_IMAGE=MINIMAL THREAD=1 TARANTOOL_IMAGE=$THREADED
mariadb-nodup SERVER=mariadb ROW_IMAGE=FULL_NODUP
mysql-files SERVER=mysql GTID=0
percona84 SERVER=mysql SERVER_IMAGE=percona/percona-server:8.4
percona80 SERVER=mysql SERVER_IMAGE=percona/percona-server:8.0
percona84-pj-minimal-thread SERVER=mysql SERVER_IMAGE=percona/percona-server:8.4 PARTIAL_JSON=1 ROW_IMAGE=MINIMAL THREAD=1 TARANTOOL_IMAGE=$THREADED
EOF
}

matrix | while read -r name variables; do
  if [ $# -gt 0 ]; then
    case " $* " in
      *" $name "*) ;;
      *) continue ;;
    esac
  fi
  # ssh of RemoteTest.sh would read the rest of the matrix from stdin
  # shellcheck disable=SC2086
  env $variables sh Tests/RemoteTest.sh "$HOST" < /dev/null > "$LOGS/$name.log" 2>&1
  result=$?
  summary=$(grep -E '^all phases passed' "$LOGS/$name.log" | tail -1)
  echo "$name: exit $result, $(grep -c 'FAIL' "$LOGS/$name.log") FAIL lines${summary:+, $summary}"
  [ $result -eq 0 ] || echo "$name" >> "$LOGS/failed"
done

if [ -s "$LOGS/failed" ]; then
  status=1
  rm -f "$LOGS/failed"
fi
exit $status
