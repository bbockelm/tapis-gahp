#!/bin/sh
# Reports the account's $SCRATCH and allocations to the Stampede3 Annex
# site app. It runs as a Tapis FORK job on a login node, outside Slurm,
# so no allocation is charged.
#
# Output, one item per line:
#   scratch=<path>
#   allocation=<name>|<available SUs>|<expires>
# The SUs and expiry are empty when only Slurm's list could be read.

TACCINFO=${TACCINFO:-/usr/local/etc/taccinfo}

echo "scratch=${SCRATCH:-}"

found=
if [ -x "$TACCINFO" ]; then
    # The "Project balances" table: | NAME  SUS  EXPIRES | ... |
    found=$("$TACCINFO" 2>/dev/null | awk '
        /Project balances/ { inside = 1; next }
        /Disk quotas/ { inside = 0 }
        inside && /^\|/ {
            sub(/^\|/, ""); split($0, cols, "|")
            n = split(cols[1], f, " ")
            if (n >= 3 && f[1] != "Name") print "allocation=" f[1] "|" f[2] "|" f[3]
        }')
fi
if [ -z "$found" ] && command -v sacctmgr >/dev/null 2>&1; then
    # Slurm's accounts; "default" is not a charge code.
    found=$(sacctmgr -nP show assoc where user="${USER:-$(id -un)}" format=account 2>/dev/null |
        awk 'NF && $0 != "default" && !seen[$0]++ { print "allocation=" $0 "||" }')
fi
[ -n "$found" ] && echo "$found"
exit 0
