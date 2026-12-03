#!/bin/bash
# GlideinWMS end to end: a user job on the VO's schedd -> the frontend asks
# for a glidein -> the factory submits a glidein to the HTCondor-CE -> the
# CE's route sends it, as a batch tapis job, through tapis_gahp to
# minitapis -> the glidein joins the VO pool -> the user job runs on it
# and its output comes back.
#
# Run from the repository root after `make linux` (`make e2e-glideinwms`
# does both). `run.sh logs` prints the daemons' logs. KEEP=1 leaves the
# containers up.
set -eu
cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME=tapis-gahp-gwms
compose() { docker compose -f docker-compose.yml "$@"; }
on() { local c=$1; shift; compose exec -T "$c" "$@"; }
TIMEOUT=${TIMEOUT:-900} # seconds for the user job, from submission

logs() {
	compose logs --no-color minitapis | tail -n 100
	on factory bash -c 'tail -n 60 /var/log/gwms-factory/server/factory/*.err.log /var/log/gwms-factory/server/entry_*/*.err.log \
		/var/log/condor/SchedLog /var/log/condor/GridmanagerLog.* 2>/dev/null; \
		find /var/log/gwms-factory/client -name "*.err" -size +0 | head -3 | xargs -r tail -n 80' || true
	on ce bash -c 'tail -n 80 /var/log/condor-ce/JobRouterLog /var/log/condor-ce/SchedLog /var/log/condor-ce/GridmanagerLog.* \
		/var/log/condor-ce/user/TapisGahpLog* 2>/dev/null' || true
	on vo bash -c 'tail -n 60 /var/log/gwms-frontend/frontend/*.err.log /var/log/gwms-frontend/group_main/*.err.log \
		/var/log/condor/CollectorLog /var/log/condor/SchedLog 2>/dev/null' || true
}
if [ "${1:-}" = logs ]; then logs; exit 0; fi

FAILED=0
pass() { echo "PASS: $*"; }
fail() { echo "FAIL: $*"; FAILED=1; }

trap '[ "${KEEP:-}" ] || compose down -v --remove-orphans >/dev/null 2>&1' EXIT
compose down -v --remove-orphans >/dev/null 2>&1 || true
compose build
compose up -d --wait

echo "== the CE's Tapis identity, as the user its route runs as"
for _ in $(seq 1 60); do on ce condor_ce_q >/dev/null 2>&1 && break; sleep 2; done
as_ce_user() { on ce runuser -u tapisuser -- env CONDOR_CONFIG=/etc/condor-ce/condor_config "$@"; }
as_ce_user htcondor-tapis login --base-url http://minitapis:8080 \
	--username testuser --password-file /home/tapisuser/tapis-password
as_ce_user htcondor-tapis setup --host localhost --root /hpc --system hpc \
	--base-url http://minitapis:8080 --username testuser --password-file /home/tapisuser/tapis-password
as_ce_user htcondor-tapis verify --system hpc --app htcondor-runner-testuser

echo "== a user job in the VO pool"
for _ in $(seq 1 120); do on vo condor_q >/dev/null 2>&1 && break; sleep 2; done
on vo bash -c 'mkdir -p /home/alice/job && cp /etc/gwms-test/job/* /home/alice/job/ && chown -R alice: /home/alice/job'
cluster=$(on vo runuser -u alice -- bash -c 'cd /home/alice/job && condor_submit -terse job.sub' | head -1 | cut -d. -f1)
echo "submitted cluster $cluster"

start=$(date +%s)
status=""
while :; do
	status=$(on vo condor_q "$cluster" -af JobStatus 2>/dev/null | head -1 || true)
	[ -z "$status" ] && status=$(on vo condor_history "$cluster" -limit 1 -af JobStatus 2>/dev/null | head -1 || true)
	[ "$status" = 4 ] && break
	if [ $(( $(date +%s) - start )) -ge "$TIMEOUT" ]; then break; fi
	sleep 10
done
echo "user job: JobStatus=${status:-none} after $(( $(date +%s) - start ))s"

echo "== what happened"
# The frontend asked the factory for glideins.
if on factory condor_status -any -constraint 'MyType == "glideclient"' -af ClientName 2>/dev/null | grep -q vo_frontend; then
	pass "frontend advertised a glidein request to the factory"
else
	fail "no glideclient ad from the frontend at the factory"
fi
# The factory submitted a glidein to the CE.
g=$(on factory bash -c 'condor_q -allusers -af GridResource; condor_history -af GridResource' 2>/dev/null | sort -u | tr '\n' ' ')
case "$g" in *"condor ce.gwms.test ce.gwms.test:9619"*) pass "factory submitted a glidein to the CE ($g)" ;; *) fail "factory glideins: [$g]" ;; esac
# The CE routed it to tapis_gahp, which made a Tapis job.
r=$(on ce bash -c 'condor_ce_q -allusers -af GridJobId; condor_ce_history -af GridJobId' 2>/dev/null | sort -u | tr '\n' ' ')
case "$r" in *"batch tapis "*" tapis/"*) pass "CE routed the glidein to a Tapis job (${r%%\?*})" ;; *) fail "CE routed jobs: [$r]" ;; esac
# The Tapis job asked for what the entry did: xcount 2 is one node of two
# cores, maxMemory 1024 MB, maxWallTime 30 minutes; the queue is the route's.
uuid=$(echo "$r" | sed -n 's|.* tapis/\([0-9a-f-]*\).*|\1|p' | head -1)
spec=$(on ce runuser -u tapisuser -- python3 -c '
import json, sys, urllib.request
cred = json.load(open("/home/tapisuser/.tapis/credential.json"))
req = urllib.request.Request("http://minitapis:8080/v3/jobs/" + sys.argv[1], headers={"X-Tapis-Token": cred["access_token"]})
j = json.load(urllib.request.urlopen(req))["result"]
print("nodes=%s cores=%s memoryMB=%s maxMinutes=%s queue=%s" % (j["nodeCount"], j["coresPerNode"], j["memoryMB"], j["maxMinutes"], j["execSystemLogicalQueue"]))
' "$uuid" 2>&1 || true)
[ "$spec" = "nodes=1 cores=2 memoryMB=1024 maxMinutes=30 queue=normal" ] && pass "Tapis job $spec" || fail "Tapis job: [$spec]"
# The glidein's startd joined the VO pool, from the Tapis site.
g=$(on vo condor_status -af Name GLIDEIN_Site 2>/dev/null | tr '\n' ' ')
case "$g" in *"TapisSite"*) pass "glidein joined the VO pool ($g)" ;; *) fail "VO pool slots: [$g]" ;; esac
st=$(on vo condor_history "$cluster" -limit 1 -af LastRemoteHost 2>/dev/null || true)
[ -z "$st" ] && st=$(on vo condor_q "$cluster" -af LastRemoteHost 2>/dev/null || true)
case "$st" in *glidein*) pass "user job ran on a glidein slot ($st)" ;; *) fail "user job remote host: [$st]" ;; esac
# The user job ran inside it and its output came back.
if [ "$status" = 4 ]; then
	pass "user job completed"
	out=$(on vo cat /home/alice/job/job.out 2>/dev/null || true)
	want="site=TapisSite
input=from alice"
	[ "$out" = "$want" ] && pass "job.out" || fail "job.out: [$out]"
	res=$(on vo cat /home/alice/job/result.txt 2>/dev/null || true)
	[ "$res" = "result from TapisSite" ] && pass "result.txt" || fail "result.txt: [$res]"
else
	fail "user job did not complete in ${TIMEOUT}s"
fi

if [ "$FAILED" != 0 ]; then
	logs
	echo "FAILED"
	exit 1
fi
echo "ALL PASSED"
