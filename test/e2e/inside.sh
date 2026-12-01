#!/bin/bash
# Runs inside the HTCondor container. Submits grid-universe jobs with
# grid_resource = batch tapis through a stock schedd and gridmanager, and
# checks what comes back.
set -u
JOBS=/home/submituser/e2e
TAPIS=${TAPIS:-http://minitapis:8080}
FAILED=0
pass() { echo "PASS: $*"; }
fail() { echo "FAIL: $*"; FAILED=1; }
as_user() { su submituser -s /bin/bash -c "cd $JOBS && $*"; }

# Wait for the schedd.
for _ in $(seq 1 60); do
	condor_q >/dev/null 2>&1 && break
	sleep 2
done
condor_q >/dev/null 2>&1 || { echo "schedd never came up"; exit 1; }

# wait_status <cluster> <want JobStatus> <timeout s>: wait in queue or history.
wait_status() {
	local c=$1 want=$2 timeout=$3 st
	for _ in $(seq 1 "$timeout"); do
		st=$(condor_q "$c" -af JobStatus 2>/dev/null | head -1)
		[ -z "$st" ] && st=$(condor_history "$c" -limit 1 -af JobStatus 2>/dev/null | head -1)
		[ "$st" = "$want" ] && return 0
		sleep 1
	done
	echo "cluster $c: JobStatus=${st:-none}, wanted $want"
	return 1
}

submit() { as_user condor_submit -terse "$1" | head -1 | cut -d. -f1; }

attr() { # attr <cluster> <name>: from the queue or the history
	local v
	v=$(condor_q "$1" -af "$2" 2>/dev/null | head -1)
	[ -z "$v" ] && v=$(condor_history "$1" -limit 1 -af "$2" 2>/dev/null | head -1)
	echo "$v"
}

check_file() { # check_file <path> <expected contents>
	local got
	got=$(cat "$1" 2>/dev/null)
	if [ "$got" = "$2" ]; then pass "$1"; else fail "$1: got [$got] want [$2]"; fi
}

echo "== basic: args, env, stdin, input file, remapped output, exit code"
c=$(submit basic.sub)
if wait_status "$c" 4 180; then
	pass "basic completed"
	check_file $JOBS/basic.out "arg=[one]
arg=[two words]
arg=[it's]
greeting=hello world
stdin=from stdin
input=file contents"
	check_file $JOBS/basic.err "to stderr"
	check_file $JOBS/basic.result "computed"
	ec=$(attr "$c" ExitCode)
	[ "$ec" = 3 ] && pass "ExitCode 3" || fail "ExitCode=$ec"
	gid=$(attr "$c" GridJobId)
	case "$gid" in "batch tapis "*" tapis/"*) pass "GridJobId $gid" ;; *) fail "GridJobId=$gid" ;; esac
	grep -q "Job submitted to grid resource" $JOBS/basic.log && pass "grid submit event" || fail "no grid submit event"
	grep -q "Job terminated" $JOBS/basic.log && pass "terminate event" || fail "no terminate event"
else
	fail "basic did not complete: $(attr "$c" HoldReason)"
fi

echo "== dirs: directory contents in, directory tree out"
c=$(submit dirs.sub)
if wait_status "$c" 4 180; then
	check_file $JOBS/outdir/joined.txt "A
B"
	check_file $JOBS/outdir/nested/deep.txt "deep"
else
	fail "dirs did not complete: $(attr "$c" HoldReason)"
fi

echo "== missing output -> hold"
c=$(submit missing.sub)
if wait_status "$c" 5 180; then
	reason=$(attr "$c" HoldReason)
	case "$reason" in *never_created.txt*) pass "hold reason: $reason" ;; *) fail "hold reason: $reason" ;; esac
	condor_rm "$c" >/dev/null
else
	fail "missing-output job was not held"
fi

echo "== condor_rm cancels the Tapis job"
c=$(submit sleep.sub)
for _ in $(seq 1 120); do
	[ "$(attr "$c" GridJobStatus)" = "RUNNING" ] && break
	sleep 1
done
[ "$(attr "$c" GridJobStatus)" = "RUNNING" ] && pass "sleep job running in Tapis" || fail "sleep job never ran: GridJobStatus=$(attr "$c" GridJobStatus)"
uuid=$(attr "$c" GridJobId | sed 's|.*tapis/||')
condor_rm "$c" >/dev/null
wait_status "$c" 3 120 && pass "removed" || fail "not removed"
tok=$(curl -fsS -H 'Content-Type: application/json' \
	-d '{"username":"testuser","password":"testpassword","grant_type":"password"}' \
	"$TAPIS/v3/oauth2/tokens" | python3 -c 'import json,sys; print(json.load(sys.stdin)["result"]["access_token"]["access_token"])')
tstat=""
for _ in $(seq 1 60); do
	tstat=$(curl -fsS -H "X-Tapis-Token: $tok" "$TAPIS/v3/jobs/$uuid/status" | python3 -c 'import json,sys; print(json.load(sys.stdin)["result"]["status"])')
	[ "$tstat" = CANCELLED ] && break
	sleep 1
done
[ "$tstat" = CANCELLED ] && pass "Tapis job $uuid CANCELLED" || fail "Tapis job $uuid status $tstat"

echo "== the GAHP dies mid-job; the gridmanager restarts it and the job still finishes"
c=$(submit restart.sub)
for _ in $(seq 1 120); do
	[ "$(attr "$c" GridJobStatus)" = "RUNNING" ] && break
	sleep 1
done
old=$(pgrep -f /usr/libexec/condor/tapis_gahp | head -1)
if [ -n "$old" ]; then
	kill -9 "$old"
	pass "killed tapis_gahp pid $old"
else
	fail "no tapis_gahp process to kill"
fi
if wait_status "$c" 4 240; then
	check_file $JOBS/restart.out "survived"
	new=$(pgrep -f /usr/libexec/condor/tapis_gahp | head -1)
	[ -n "$new" ] && [ "$new" != "$old" ] && pass "new tapis_gahp pid $new" || fail "tapis_gahp pid $new (old $old)"
else
	fail "job did not finish after GAHP restart: $(attr "$c" HoldReason)"
fi

echo "== 20 jobs at once"
c=$(submit many.sub)
ok=1
for p in $(seq 0 19); do
	wait_status "$c.$p" 4 300 || ok=0
done
for p in $(seq 0 19); do
	[ "$(cat $JOBS/many.$p.out 2>/dev/null)" = "job $p" ] || { ok=0; echo "many.$p.out: $(cat $JOBS/many.$p.out 2>&1)"; }
done
[ $ok = 1 ] && pass "20 concurrent jobs" || fail "concurrent jobs"

if [ $FAILED != 0 ]; then
	echo "---- GridmanagerLog (tail)"
	tail -n 80 "$(condor_config_val GRIDMANAGER_LOG 2>/dev/null || echo /var/log/condor/GridmanagerLog.submituser)"* 2>/dev/null
	echo "---- tapis_gahp.log (tail)"
	tail -n 80 /tmp/tapis_gahp.log
	echo "E2E FAILED"
	exit 1
fi
echo "E2E PASSED"
