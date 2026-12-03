#!/bin/bash
#
# An HTCondor annex glidein for one node of an HPC system, run as a
# grid-universe job through tapis_gahp. It fetches an HTCondor tarball,
# configures an execute point that offers the whole node to its owner's
# schedd (direct attach, no negotiator) and authenticates with the IDTOKEN
# in the job's sandbox, and runs it until it has been idle for a while or
# the batch job is about to end.
#
# Based on HTCondor's annex glideins (src/condor_scripts/annex: annex-setup.sh,
# annex-job-setup.sh, annex-node.sh, 00-annex-glidein-base), whose knobs it
# uses. Differences: one node per job (no srun), and the master does not
# advertise, so the token needs no ADVERTISE_MASTER.
#
# The token needs these authorization levels at the access point:
#   READ              the startd looks the schedd up in the pool's collector
#   WRITE             DIRECT_ATTACH at the schedd
#   ADVERTISE_STARTD  the startd's ads, and CCB_REGISTER, at the collector
#
# Usage: glidein.sh --schedd NAME --pool HOST[:PORT] --owner USER [options]
# Run with --help for the options.

set -o errexit -o nounset -o pipefail

DEFAULT_TARBALL_BASE=${TAPIS_ANNEX_TARBALL_BASE:-https://htcss-downloads.chtc.wisc.edu/tarball/current/current/}
# Shut down this long before the batch job's end, as annex-node.sh does.
CLEAN_UP_TIME=300

usage() {
    cat <<'EOF'
Usage: glidein.sh --schedd NAME --pool HOST[:PORT] --owner USER [options]

  --schedd NAME        the schedd to attach to (STARTD_DIRECT_ATTACH_SCHEDD_NAME)
  --pool HOST[:PORT]   the collector that knows the schedd (STARTD_DIRECT_ATTACH_SCHEDD_POOL)
  --owner USER         run only this user's jobs (Owner)
  --ccb HOST[:PORT]    collector for CCB and the startd's ads (default: --pool)
  --token FILE         IDTOKEN for the access point (default: idtoken)
  --annex-name NAME    AnnexName of the slots (default: tapis-<owner>)
  --request-id ID      hpc_annex_request_id of the slots (default: the Slurm job id)
  --require-target     run only jobs whose TargetAnnexName is this annex's
                       (default: also jobs that name no annex)
  --idle SECONDS       shut down after this long with no claim (default 300)
  --lifetime SECONDS   run at most this long, when the batch job's end is unknown
  --cpus N             cores to offer (default: all of the node's)
  --memory MB          memory to offer (default: the node's, less 10%)
  --tarball-url URL    HTCondor tarball (default: the current release for this
                       platform from htcss-downloads.chtc.wisc.edu, or from
                       TAPIS_ANNEX_TARBALL_BASE; also HTCONDOR_TARBALL_URL)
  --dry-run DIR        write the configuration into DIR and stop
EOF
}

log() {
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $(hostname -s 2>/dev/null || hostname) $*"
}

die() {
    log "ERROR: $*" >&2
    exit 1
}

SCHEDD_NAME=
POOL=
CCB=
OWNER=
TOKEN=idtoken
ANNEX_NAME=
REQUEST_ID=${SLURM_JOB_ID:-}
REQUIRE_TARGET=false
IDLE=300
LIFETIME=
CPUS=
MEMORY_MB=
TARBALL_URL=${HTCONDOR_TARBALL_URL:-}
DRY_RUN=

while [ $# -gt 0 ]; do
    opt=$1
    case "$opt" in
        --help|-h) usage; exit 0 ;;
        --require-target) REQUIRE_TARGET=true; shift; continue ;;
    esac
    [ $# -ge 2 ] || die "$opt needs a value"
    case "$opt" in
        --schedd) SCHEDD_NAME=$2 ;;
        --pool) POOL=$2 ;;
        --ccb) CCB=$2 ;;
        --owner) OWNER=$2 ;;
        --token) TOKEN=$2 ;;
        --annex-name) ANNEX_NAME=$2 ;;
        --request-id) REQUEST_ID=$2 ;;
        --idle) IDLE=$2 ;;
        --lifetime) LIFETIME=$2 ;;
        --cpus) CPUS=$2 ;;
        --memory) MEMORY_MB=$2 ;;
        --tarball-url) TARBALL_URL=$2 ;;
        --dry-run) DRY_RUN=$2 ;;
        *) usage >&2; die "unknown option $opt" ;;
    esac
    shift 2
done

# Values go into HTCondor configuration and ClassAd strings: no quotes,
# spaces, $ or newlines.
check() { # name value pattern
    [[ $2 =~ $3 ]] || die "$1 '$2' is not valid"
}
[ -n "$SCHEDD_NAME" ] || die "--schedd is required"
[ -n "$POOL" ] || die "--pool is required"
[ -n "$OWNER" ] || die "--owner is required"
CCB=${CCB:-$POOL}
ANNEX_NAME=${ANNEX_NAME:-tapis-$OWNER}
REQUEST_ID=${REQUEST_ID:-pid-$$}
check --schedd "$SCHEDD_NAME" '^[A-Za-z0-9._@:-]+$'
check --pool "$POOL" '^[][A-Za-z0-9._:<>?&=,-]+$'
check --ccb "$CCB" '^[][A-Za-z0-9._:<>?&=,-]+$'
check --owner "$OWNER" '^[A-Za-z0-9._-]+$'
check --annex-name "$ANNEX_NAME" '^[A-Za-z0-9._-]+$'
check --request-id "$REQUEST_ID" '^[A-Za-z0-9._-]+$'
check --idle "$IDLE" '^[0-9]+$'
[ -z "$LIFETIME" ] || check --lifetime "$LIFETIME" '^[0-9]+$'
[ -z "$CPUS" ] || check --cpus "$CPUS" '^[1-9][0-9]*$'
[ -z "$MEMORY_MB" ] || check --memory "$MEMORY_MB" '^[1-9][0-9]*$'
[ -s "$TOKEN" ] || die "no IDTOKEN in '$TOKEN'"
# Read after the cd into HTCondor's directory.
case "$TOKEN" in /*) ;; *) TOKEN=$PWD/$TOKEN ;; esac

#
# When to stop: before the batch job's end (Slurm tells us), else after
# --lifetime.
#
NOW=$(date +%s)
END=
if [ -n "${SLURM_JOB_END_TIME:-}" ]; then
    END=$SLURM_JOB_END_TIME
elif [ -n "$LIFETIME" ]; then
    END=$((NOW + LIFETIME))
fi
SHUTDOWN_AT=
if [ -n "$END" ]; then
    SHUTDOWN_AT=$((END - CLEAN_UP_TIME))
    [ "$SHUTDOWN_AT" -gt $((NOW + 60)) ] || die "the batch job ends in $((END - NOW)) seconds, too soon to start"
fi

#
# The whole node: HTCondor counts the cores itself. Slurm's view is not the
# node's size here: Tapis asks for one core and 100 MB when the job names
# none, and whole-node systems do not enforce either.
#
if [ -z "$MEMORY_MB" ] && [ -r /proc/meminfo ]; then
    total_kb=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
    if [ -n "$total_kb" ]; then
        MEMORY_MB=$((total_kb * 9 / 10 / 1024))
    fi
fi

tarball_url() {
    if [ -n "$TARBALL_URL" ]; then
        echo "$TARBALL_URL"
        return
    fi
    local arch distro_id distro_ver distro
    arch=$(uname -m)
    # shellcheck source=/dev/null
    distro_id=$( . /etc/os-release && echo "${ID:-}")
    # shellcheck source=/dev/null
    distro_ver=$( . /etc/os-release && echo "${VERSION_ID:-}" | cut -d. -f1)
    case "$distro_id" in
        rhel|centos|almalinux|rocky) distro=AlmaLinux$distro_ver ;;
        debian) distro=Debian$distro_ver ;;
        ubuntu) distro=Ubuntu$distro_ver ;;
        opensuse-leap) distro=openSUSE$distro_ver ;;
        *) die "unrecognized Linux distribution '$distro_id'; give --tarball-url" ;;
    esac
    echo "${DEFAULT_TARBALL_BASE}condor-${arch}_${distro}-stripped.tar.gz"
}

# write_config CONFIG_DIR: the annex configuration, as HTCondor's annex
# glideins write it (00-annex-glidein-base, 20-annex-glidein-instance,
# 30-annex-node).
write_config() {
    local dir=$1
    mkdir -p "$dir"

    cat > "$dir/00-annex-glidein-base" <<'EOF'
# The base configuration of an annex execute point, from HTCondor's
# src/condor_scripts/annex/00-annex-glidein-base. 20-annex-glidein-instance
# sets the ANNEX_GLIDEIN_* parameters.

use role:execute
use security:recommended
use feature:PartitionableSlot

COLLECTOR_HOST = $(ANNEX_GLIDEIN_CCB)
# The master does not advertise: the token has no ADVERTISE_MASTER.
MASTER.COLLECTOR_HOST =
# The master still evaluates DAEMON_SHUTDOWN_FAST at each would-be update.
MASTER_UPDATE_INTERVAL = 60

SHARED_PORT_PORT = 0

SEC_PASSWORD_DIRECTORY = $(LOCAL_DIR)/passwords.d
SEC_TOKEN_SYSTEM_DIRECTORY = $(LOCAL_DIR)/tokens.d
SEC_TOKEN_DIRECTORY = $(LOCAL_DIR)/tokens.d
# Authenticate with the IDTOKEN only.
SEC_DEFAULT_AUTHENTICATION_METHODS = IDTOKENS
SEC_CLIENT_AUTHENTICATION_METHODS = IDTOKENS

RUNBENCHMARKS = FALSE

CCB_ADDRESS = $(ANNEX_GLIDEIN_CCB)

# Shut down after being idle for long enough.
STARTD_NOCLAIM_SHUTDOWN = $(ANNEX_GLIDEIN_IDLE)

# Only start jobs from the owner.
START = $(START) && stringListMember( Owner, "$(ANNEX_GLIDEIN_OWNERS)" )
# Only start jobs for this annex.
START = $(START) && $(ANNEX_GLIDEIN_TARGET)

# The standard annex attributes.
IsAnnex = TRUE
AnnexName = "$(ANNEX_GLIDEIN_JOB_NAME)"
hpc_annex_request_id = "$(ANNEX_GLIDEIN_REQUEST_ID)"
STARTD_ATTRS = $(STARTD_ATTRS) AnnexName IsAnnex hpc_annex_request_id
MASTER_ATTRS = $(MASTER_ATTRS) AnnexName IsAnnex hpc_annex_request_id

# Connect directly to the schedd.
STARTD_DIRECT_ATTACH_SCHEDD_NAME = $(ANNEX_GLIDEIN_SCHEDD_NAME)
STARTD_DIRECT_ATTACH_SCHEDD_POOL = $(ANNEX_GLIDEIN_COLLECTOR)

# The direct attach interval is the minimum interval; it is checked every
# UPDATE_INTERVAL.
STARTD_DIRECT_ATTACH_INTERVAL = 5
UPDATE_INTERVAL = 5
EOF

    local target='MY.AnnexName == TARGET.TargetAnnexName'
    if [ "$REQUIRE_TARGET" != true ]; then
        target='(TARGET.TargetAnnexName =?= undefined || MY.AnnexName == TARGET.TargetAnnexName)'
    fi
    cat > "$dir/20-annex-glidein-instance" <<EOF
# Instance settings of this annex glidein.
ANNEX_GLIDEIN_COLLECTOR = $POOL
ANNEX_GLIDEIN_CCB = $CCB
ANNEX_GLIDEIN_OWNERS = $OWNER
ANNEX_GLIDEIN_JOB_NAME = $ANNEX_NAME
ANNEX_GLIDEIN_REQUEST_ID = $REQUEST_ID
ANNEX_GLIDEIN_SCHEDD_NAME = $SCHEDD_NAME
ANNEX_GLIDEIN_IDLE = $IDLE
ANNEX_GLIDEIN_TARGET = $target
EOF

    {
        echo "# Resources and run time of this node."
        # NVIDIA GPUs, found as HTCondor's annex finds them when asked for
        # (Vista's gh nodes have one).
        local gpus=${TAPIS_ANNEX_NVIDIA_DEVICES:-/dev/nvidia[0-9]*}
        if compgen -G "$gpus" >/dev/null; then
            echo "use feature:GPUs"
        fi
        [ -z "$CPUS" ] || echo "NUM_CPUS = $CPUS"
        [ -z "$MEMORY_MB" ] || echo "MEMORY = $MEMORY_MB"
        if [ -n "$SHUTDOWN_AT" ]; then
            echo "MASTER.DAEMON_SHUTDOWN_FAST = time() > $SHUTDOWN_AT"
            echo "DaemonStopTime = $SHUTDOWN_AT"
            echo "STARTD_ATTRS = \$(STARTD_ATTRS) DaemonStopTime"
        fi
    } > "$dir/30-annex-node"
}

# install_token LOCAL_DIR
install_token() {
    mkdir -p "$1/tokens.d" "$1/passwords.d"
    chmod 0700 "$1/tokens.d" "$1/passwords.d"
    cp "$TOKEN" "$1/tokens.d/ap.idtoken"
    chmod 0600 "$1/tokens.d/ap.idtoken"
}

URL=$(tarball_url)

if [ -n "$DRY_RUN" ]; then
    write_config "$DRY_RUN/config.d"
    install_token "$DRY_RUN"
    log "dry run: configuration in $DRY_RUN; HTCondor would come from $URL"
    [ -z "$SHUTDOWN_AT" ] || log "dry run: would shut down at $SHUTDOWN_AT ($(date -u -d "@$SHUTDOWN_AT" 2>/dev/null || date -u -r "$SHUTDOWN_AT"))"
    exit 0
fi

IWD=$PWD
LOGS=$IWD/glidein-logs.tar.gz
# Declared as an output: it must exist however the glidein ends.
: > "$LOGS"

#
# HTCondor, cached across glideins in the user's scratch.
#
CACHE=${TAPIS_ANNEX_CACHE:-${SCRATCH:-$HOME}/.cache/tapis-annex}
mkdir -p "$CACHE"
FILE=$CACHE/$(basename "$URL")
fetch() {
    if [ -s "$FILE" ] && [ -n "$(find "$FILE" -mtime -7 2>/dev/null)" ]; then
        log "using $FILE"
        return
    fi
    log "downloading $URL"
    local tmp=$FILE.part.$$
    curl -fsSL --retry 3 -o "$tmp" "$URL" || { rm -f "$tmp"; die "could not download $URL"; }
    case "$URL" in
        "$DEFAULT_TARBALL_BASE"*)
            local want got
            # sha256sum.txt names the versioned files
            # (condor-25.15.15-x86_64_AlmaLinux9-stripped.tar.gz); the URL
            # is their unversioned alias.
            want=$(curl -fsSL --retry 3 "${DEFAULT_TARBALL_BASE}sha256sum.txt" | awk -v f="$(basename "$URL")" '
                {
                    name = $2
                    sub(/^\*/, "", name)
                    alias = name
                    sub(/^condor-[0-9][0-9.]*-/, "condor-", alias)
                    if (name == f || alias == f) { print $1; exit }
                }') || true
            if [ -z "$want" ]; then
                rm -f "$tmp"
                die "${DEFAULT_TARBALL_BASE}sha256sum.txt lists no checksum for $(basename "$URL")"
            fi
            got=$(sha256sum "$tmp" | awk '{print $1}')
            if [ "$want" != "$got" ]; then
                rm -f "$tmp"
                die "$URL does not match its published SHA-256 ($got, published $want)"
            fi
            ;;
    esac
    mv -f "$tmp" "$FILE"
}
if command -v flock >/dev/null; then
    (
        flock 9
        fetch
    ) 9> "$FILE.lock"
else
    fetch
fi

BASE=${TMPDIR:-/tmp}/tapis-annex.${SLURM_JOB_ID:-$$}
rm -rf "$BASE"
mkdir -p "$(dirname "$BASE")"
mkdir -m 0700 "$BASE"
# shellcheck disable=SC2317,SC2329 # run by the EXIT trap
cleanup() {
    if [ -d "${CONDOR_DIR:-}/local/log" ]; then
        tar -czf "$LOGS" -C "$CONDOR_DIR/local" log 2>/dev/null || true
    fi
    rm -rf "$BASE"
}
trap cleanup EXIT

log "unpacking HTCondor in $BASE"
tar -xzf "$FILE" -C "$BASE"
CONDOR_DIR=$(find "$BASE" -mindepth 1 -maxdepth 1 -type d -name 'condor-*' | head -n 1)
[ -n "$CONDOR_DIR" ] || die "$FILE holds no condor-* directory"
cd "$CONDOR_DIR"
./bin/make-personal-from-tarball > make-personal.log 2>&1 || { cat make-personal.log; die "make-personal-from-tarball failed"; }
rm -f local/config.d/00-personal-condor
write_config local/config.d
install_token local

# shellcheck disable=SC1091
. ./condor.sh

log "starting HTCondor: schedd $SCHEDD_NAME in $POOL, owner $OWNER, annex $ANNEX_NAME${SHUTDOWN_AT:+, until $SHUTDOWN_AT}"
condor_master -f &
MASTER=$!

# shellcheck disable=SC2317,SC2329 # run by the TERM and INT trap
stop() {
    log "stopping HTCondor ($1)"
    kill -QUIT "$MASTER" 2>/dev/null || true
}
trap 'stop "signal"' TERM INT
if [ -n "$SHUTDOWN_AT" ]; then
    # In case the master's own DAEMON_SHUTDOWN_FAST has not acted a minute
    # after it should have.
    # Its sleep is stopped with it. It has none of the glidein's output:
    # a sleep left behind (stopped before the trap was set) would keep
    # that open until the batch job's end.
    (
        nap=
        trap '[ -z "$nap" ] || kill "$nap" 2>/dev/null; exit 0' TERM
        delay=$((SHUTDOWN_AT - $(date +%s) + 60))
        [ "$delay" -gt 0 ] || delay=1
        sleep "$delay" &
        nap=$!
        wait "$nap"
        kill -QUIT "$MASTER" 2>/dev/null || true
    ) < /dev/null > /dev/null 2>&1 &
    WATCHDOG=$!
fi

rc=0
while :; do
    wait "$MASTER" && rc=0 || rc=$?
    # A trapped signal interrupts wait; the master is still stopping.
    kill -0 "$MASTER" 2>/dev/null || break
done
[ -z "${WATCHDOG:-}" ] || kill "$WATCHDOG" 2>/dev/null || true
log "HTCondor exited with status $rc"
# 99 (DAEMON_NO_RESTART) is the master stopping as told: DAEMON_SHUTDOWN_FAST.
[ "$rc" -ne 99 ] || rc=0
exit "$rc"
