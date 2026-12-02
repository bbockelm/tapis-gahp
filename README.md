# tapis-gahp

`tapis_gahp` runs HTCondor jobs on HPC systems through a
[Tapis v3](https://tapis.readthedocs.io) tenant. It speaks the blahp's GAHP
protocol, so a stock HTCondor uses it with configuration only. Jobs use
`grid_resource = batch tapis`; other `batch` jobs keep using the blahp.

## Install

On the access point, which already runs HTCondor (Enterprise Linux 8 or 9,
or Debian and Ubuntu; for `aarch64`/`arm64` substitute the architecture):

```
sudo dnf install https://github.com/bbockelm/tapis-gahp/releases/latest/download/tapis-gahp.x86_64.rpm
```

```
curl -LO https://github.com/bbockelm/tapis-gahp/releases/latest/download/tapis-gahp_amd64.deb
sudo apt install ./tapis-gahp_amd64.deb
```

Running the same command again upgrades. Each release also carries
versioned packages, a tarball of the binaries, and SHA-256 checksums
([releases](https://github.com/bbockelm/tapis-gahp/releases)). The package
installs:

- `/usr/libexec/condor/tapis_gahp`, the GAHP, which the gridmanager starts;
- `htcondor-tapis`, the command users and administrators run: it logs in to
  the tenant, prepares it (`setup`), checks it (`verify`), and runs a test
  job (`test`);
- `/etc/condor/config.d/50-tapis-gahp.conf`, which sets `TAPIS_GAHP`. Run
  `condor_reconfig` after installing.

## Getting started

On TACC (details in [docs/tacc.md](docs/tacc.md)):

```
htcondor-tapis create-client --base-url https://tacc.tapis.io
htcondor-tapis login
htcondor-tapis setup --from stampede3-tapis --root $SCRATCH --project <charge code> > hello.sub
htcondor-tapis verify
htcondor-tapis test --queue skx-dev --cpus 48
condor_submit hello.sub
```

`create-client` is needed once; `login` opens the tenant's page in a
browser for approval. `setup` prepares the tenant, records what it made in
`~/.tapis`, and prints a complete submit file. `tapis_gahp` finds the
credential and the system and app in `~/.tapis` by itself, so the submit
file names none of them, and it assumes nothing of the access point but
`TAPIS_GAHP`:

```
universe      = grid
grid_resource = batch tapis

executable            = job.sh
transfer_input_files  = data.csv
transfer_output_files = results
output = job.out
error  = job.err
log    = job.log

batch_queue   = skx-dev
batch_project = <charge code>
batch_runtime = 600
+remote_RequestCpus = 48
queue
```

A job can also name its tenant, credential, system and app
(`+remote_TapisTokenFile`, `+remote_TapisExecSystemId`, ...), and an
administrator can set defaults (see [docs/admin.md](docs/admin.md)).

`htcondor-tapis` never asks for a password: logins go through the tenant's
own web pages.

- [docs/admin.md](docs/admin.md): installing and configuring it, credential
  modes (credd, file, delegated access tokens), per-job settings,
  operations.
- [docs/tacc.md](docs/tacc.md): from nothing to a job on Stampede3.
- [docs/glideinwms.md](docs/glideinwms.md): GlideinWMS glideins at TACC,
  through an HTCondor-CE.
- [docs/annex.md](docs/annex.md): the Stampede3 Annex site app: a user
  adds Stampede3 nodes to an access point for their own jobs, from the
  HTCondor API server's web pages.
- [DESIGN.md](DESIGN.md): how it works, and what is done and not done.

## Development

```
make build     # bin/tapis_gahp, bin/htcondor-tapis, bin/minitapis
make race      # all tests with the race detector
make e2e       # stock HTCondor in docker -> tapis_gahp -> minitapis
make e2e-glideinwms  # GlideinWMS factory and frontend -> HTCondor-CE -> tapis_gahp (slow)
make packages  # RPM and DEB in dist/ (nfpm; see the Makefile)
make annex-bundle  # the site app, dist/tapis-annex.zip and its .sha256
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
