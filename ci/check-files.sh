#!/bin/bash
# Syntax checks that need no build: shell scripts, Python tools, transformations and POMs.
set -uo pipefail
cd "${1:-.}"; bad=0
while IFS= read -r f; do bash -n "$f" || { echo "shell syntax: $f"; bad=1; }; done < <(git ls-files '*.sh')
while IFS= read -r f; do python3 -m py_compile "$f" || { echo "python syntax: $f"; bad=1; }; done < <(git ls-files '*.py')
while IFS= read -r f; do xmllint --noout "$f" 2>/dev/null || { echo "xml: $f"; bad=1; }; done < <(git ls-files '*.ktr' '*.kjb' 'pom.xml' '*/pom.xml')
[ $bad = 0 ] && echo "files ok"; exit $bad
