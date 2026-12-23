#!/bin/bash
# Checks that the repository contains nothing that must not be public: keys, tokens, obfuscated passwords, internal
# hosts, private paths, links to private sites, old licence text, backup copies, inherited workflow secrets.
# Prints findings by rule and exits 1 if there are any. $1 = repository root (default: .).
# Usage of chk: chk <name> <grep options and pattern...> [-- <extra pathspecs, e.g. ':!file'>]
cd "${1:-.}" || exit 2
bad=0

chk() {
  local name="$1"; shift
  local args=() paths=()
  while [ $# -gt 0 ] && [ "$1" != "--" ]; do args+=( "$1" ); shift; done
  [ "${1:-}" = "--" ] && shift
  paths=( "$@" )
  local out rc
  out=$(git grep -nIE "${args[@]}" -- . ':!*package-lock.json' ':!ci/scan.sh' "${paths[@]}")
  rc=$?
  if [ $rc -gt 1 ]; then echo "== $name: git grep failed (rc $rc)"; bad=1; return; fi
  if [ -n "$out" ]; then echo "== $name"; echo "$out" | head -5 | cut -c1-150; bad=1; fi
}

chk "private key" "BEGIN [A-Z ]*PRIVATE KEY"
chk "cloud key" "AKIA[0-9A-Z]{16}|ASIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{35}"
chk "token" "gh[pousr]_[A-Za-z0-9]{30,}|github_pat_|xox[baprs]-[A-Za-z0-9-]{10,}|ATATT[A-Za-z0-9_-]{20,}|sk-[A-Za-z0-9]{32,}"
# the one allowed: the login of the throwaway database that JdbcTunableTest creates
chk "obfuscated password" "<password>Encrypted [0-9a-f]+" \
  -- ':!pdi-spark-app/pdi-spark-engine-operations/src/test/resources/newTableInputSparkOperationTest.ktr'
chk "internal host" -i "iwiki\.|pentahoqa\.|\.hitachivantara\.com|\.orl\.eng\.|10\.72\.[0-9]"
chk "home path or session" "/Users/[a-z]+/|/home/[a-z]+/\.|sess_[0-9a-f]{8}|\.kiro/|mcp\.json"
chk "atlassian site" "[a-z0-9-]+\.atlassian\.net"
# Pentaho-origin files keep their own (Business Source License) header
chk "old licence text" -i "hitachi vantara" \
  -- ':!daemon/pdi-websocket-daemon/src/main/resources/spring.xml' \
     ':!pdi-spark-app/pdi-spark-driver/src/main/resources/kettle-password-encoder-plugins.xml'
chk "inherited secrets" "secrets: inherit"

backups=$(git ls-files '*.bak' | wc -l | tr -d ' ')
if [ "$backups" != "0" ]; then echo "== backup files: $backups"; bad=1; fi

[ $bad = 0 ] && echo "scan clean"
exit $bad
