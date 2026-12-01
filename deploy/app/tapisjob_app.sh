#!/bin/bash
# Entry point of the htcondor-runner Tapis app (ZIP runtime). Tapis unpacks
# the app archive into the job's exec directory and runs this script there
# with the job's appArgs. tapis_gahp passes one argument: the name of the
# wrapper script it uploaded, which runs the HTCondor job and records its
# exit status. The wrapper always exits 0, so a FAILED Tapis job means the
# job could not be run, not that it exited nonzero.
set -u
exec /bin/sh "$@"
