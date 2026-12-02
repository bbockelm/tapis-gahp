# tapis-gahp

`tapis_gahp` runs HTCondor jobs on HPC systems through a
[Tapis v3](https://tapis.readthedocs.io) tenant. It speaks the blahp's GAHP
protocol, so a stock HTCondor uses it with configuration only:

```
# condor_config
TAPIS_GAHP = /usr/libexec/condor/tapis_gahp
TAPIS_GAHP_BASE_URL = https://tacc.tapis.io
TAPIS_GAHP_EXEC_SYSTEM = <your exec system>
TAPIS_GAHP_APP_ID = htcondor-runner
TAPIS_GAHP_USE_CREDD = true      # each user runs `tapis-gahp login --credd` once
```

```
# submit file
universe = grid
grid_resource = batch tapis
executable = job.sh
transfer_input_files = data.csv
transfer_output_files = results
output = job.out
error = job.err
log = job.log
queue
```

The Tapis side needs an execution system that runs plain jobs, your SSH
credential on it, and the runner app. `tapis-gahp setup` makes all three:

```
tapis-gahp login                                  # approve in a browser
tapis-gahp setup --from stampede3-tapis --root $SCRATCH
```

- [docs/admin.md](docs/admin.md): installing and configuring it, and the
  credential modes (credd, file, delegated access tokens).
- [docs/tacc.md](docs/tacc.md): setting up against TACC.
- [DESIGN.md](DESIGN.md): how it works, and what is done and not done.

`tapis-gahp` creates and refreshes users' Tapis credentials and prepares the
tenant. It never asks for a password: logins go through the tenant's own
web pages.

## Development

```
make build     # bin/tapis_gahp, bin/tapis-gahp, bin/minitapis
make race      # all tests with the race detector
make e2e       # stock HTCondor in docker -> tapis_gahp -> minitapis
```

`make race` includes `test/condor`, which starts a mini HTCondor pool
(golang-htcondor's test harness) with a credd and the gridmanager, and runs
jobs through the built `tapis_gahp` against minitapis, an in-process mock of
Tapis. It skips when HTCondor's binaries are not on `PATH`.

The GAHP protocol library is
[golang-gahp](https://github.com/bbockelm/golang-gahp).

## License

Apache License 2.0. See [LICENSE](LICENSE).
