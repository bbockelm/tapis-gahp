# tapis-gahp

`tapis_gahp` runs HTCondor jobs on HPC systems through a
[Tapis v3](https://tapis.readthedocs.io) tenant. It speaks the blahp's GAHP
protocol, so a stock HTCondor uses it with configuration only. Jobs use
`grid_resource = batch tapis`; other `batch` jobs keep using the blahp.

The package (`tapis-gahp`, RPM or DEB from the
[releases](https://github.com/bbockelm/tapis-gahp/releases)) installs:

- `/usr/libexec/condor/tapis_gahp`, the GAHP, which the gridmanager starts;
- `htcondor-tapis`, the command users and administrators run: it logs in to
  the tenant, prepares it (`setup`) and checks it (`verify`);
- `/etc/condor/config.d/50-tapis-gahp.conf`, which sets `TAPIS_GAHP`.

Getting started on TACC (details in [docs/tacc.md](docs/tacc.md)):

```
htcondor-tapis create-client --base-url https://tacc.tapis.io   # once
htcondor-tapis login                                            # approve in a browser
htcondor-tapis setup --from stampede3-tapis --root $SCRATCH --project <charge code> > hello.sub
htcondor-tapis verify
condor_submit hello.sub
```

`setup` prepares the tenant and prints a complete submit file. It assumes
nothing of the access point but `TAPIS_GAHP`:

```
universe      = grid
grid_resource = batch tapis

executable            = job.sh
transfer_input_files  = data.csv
transfer_output_files = results
output = job.out
error  = job.err
log    = job.log

+remote_TapisBaseUrl      = "https://tacc.tapis.io"
+remote_TapisTokenFile    = "$ENV(HOME)/.tapis/credential.json"
+remote_TapisExecSystemId = "stampede3-<you>"
+remote_TapisAppId        = "htcondor-runner-<you>"

batch_queue   = skx-dev
batch_project = <charge code>
batch_runtime = 600
+remote_RequestCpus = 48
queue
```

An administrator may set some of these as defaults (see
[docs/admin.md](docs/admin.md)), but a job never needs them.

`htcondor-tapis` never asks for a password: logins go through the tenant's
own web pages.

- [docs/admin.md](docs/admin.md): installing and configuring it, credential
  modes (credd, file, delegated access tokens), per-job settings,
  operations.
- [docs/tacc.md](docs/tacc.md): from nothing to a job on Stampede3.
- [DESIGN.md](DESIGN.md): how it works, and what is done and not done.

## Development

```
make build     # bin/tapis_gahp, bin/htcondor-tapis, bin/minitapis
make race      # all tests with the race detector
make e2e       # stock HTCondor in docker -> tapis_gahp -> minitapis
make packages  # RPM and DEB in dist/ (nfpm; see the Makefile)
```

`make race` includes `test/condor`, which starts a mini HTCondor pool
(golang-htcondor's test harness) with a credd and the gridmanager, and runs
jobs through the built `tapis_gahp` against minitapis, an in-process mock of
Tapis. It skips when HTCondor's binaries are not on `PATH`. `test/live` runs
one real job against a real tenant when asked (see its package comment).

The GAHP protocol library is
[golang-gahp](https://github.com/bbockelm/golang-gahp).

## License

Apache License 2.0. See [LICENSE](LICENSE).
