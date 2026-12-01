#!/bin/sh
# Arguments, environment, stdin, an input file; output to a file, stdout and
# stderr; a nonzero exit code.
for a in "$@"; do echo "arg=[$a]"; done
echo "greeting=$GREETING"
echo "stdin=$(cat)"
echo "input=$(cat input.txt)"
echo "computed" > result.txt
echo "to stderr" >&2
exit 3
