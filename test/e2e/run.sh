#!/bin/bash
# End-to-end test: stock HTCondor (htcondor/mini) submits grid-universe jobs
# with grid_resource = batch tapis; its gridmanager runs tapis_gahp, which
# drives minitapis. Run from the repository root after `make linux app`
# (`make e2e` does both). `run.sh logs` prints the containers' logs.
set -eu
cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME=tapis-gahp-e2e
compose() { docker compose -f docker-compose.yml "$@"; }

if [ "${1:-}" = logs ]; then
	compose logs --no-color minitapis | tail -n 200
	compose exec -T condor bash -c 'tail -n 200 /var/log/condor/GridmanagerLog* /tmp/tapis_gahp.log' || true
	exit 0
fi

trap '[ "${KEEP:-}" ] || compose down -v --remove-orphans >/dev/null 2>&1' EXIT
compose down -v --remove-orphans >/dev/null 2>&1 || true
compose build
compose up -d --wait
compose exec -T condor python3 /usr/local/bin/tapis-register.py \
	--base-url http://minitapis:8080 --username testuser \
	--password-file /etc/condor/tapis-password --exec-system hpc \
	--app-archive /usr/local/share/htcondor-runner-1.0.tgz --create-system /hpc
compose exec -T condor /usr/local/bin/e2e-inside.sh
