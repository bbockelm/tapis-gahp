# Running jobs at TACC

This walks one user from nothing to a job on Stampede3 through TACC's Tapis
tenant (`https://tacc.tapis.io`). It was first done on 2026-12-01: the job
ran on `skx-dev` (Slurm job 3783070) and its outputs came back. The same
steps work for Frontera and Vista; substitute their public system
(`frontera-tapis`, `vista-tapis`).

You need:

- an allocation on the machine (a TACC project with SUs), and its charge
  code: `/usr/local/etc/taccinfo` on a login node lists it;
- to have logged in to the machine once over SSH (MFA), so your account
  exists there;
- the `tapis-gahp` package on the access point (it installs
  `htcondor-tapis`), or `make build` from source (then use
  `bin/htcondor-tapis`).

Your TACC password goes only into TACC's own pages, never into
`htcondor-tapis`.

## 1. A credential

1. **Get a token in the browser.** Open
   <https://tacc.tapis.io/v3/oauth2/webapp> (the Tapis Token Web App), log in
   (MFA included), and copy the access token it shows. It lasts about four
   hours and is used only for the next step.
2. **Create your OAuth client** with that token. The client id and key are
   saved to `~/.tapis/client.json`, mode 0600:

   ```
   htcondor-tapis create-client --base-url https://tacc.tapis.io   # paste the token; input is hidden
   ```

3. **Log in** with that client. Open the URL it prints and enter the code on
   TACC's device page. This yields a refresh token (a year by default)
   stored in `~/.tapis/credential.json`, mode 0600:

   ```
   htcondor-tapis login
   htcondor-tapis show
   ```

   On an access point that runs a credd, `htcondor-tapis login --credd`
   keeps the credential in the credd instead of a file
   (see [admin.md](admin.md)).

## 2. The tenant

```
htcondor-tapis setup --from stampede3-tapis --root $SCRATCH
```

Use the value of `$SCRATCH` on the machine (e.g. `/scratch/02597/<you>`).
`setup` prints the HTCondor settings for step 3. It does three things, each
left alone if already done, so it can be run again:

1. **An execution system.** TACC's public systems run only container jobs
   (`jobRuntimes: SINGULARITY`); tapis_gahp's runner app is a plain `ZIP`
   app. So `setup` creates `stampede3-<you>`, a copy of the public system
   (host, port, scheduler, queues) with a `ZIP` runtime, no scheduler
   profile, `rootDir` = your scratch, and `defaultAuthnMethod: TMS_KEYS`.
2. **Your SSH credential.** If Tapis cannot list the root directory, it asks
   TACC's key service for your keys
   (`POST /v3/systems/credential/<system>/user/<you>?createTmsKeys=true`).
   Tapis checks new keys with the system's default login method, so the
   system must use `TMS_KEYS`: with `PKI_KEYS` the check finds no key and
   the new keys are discarded.
3. **The runner app.** It uploads the app (built into `htcondor-tapis`) to
   `$SCRATCH/apps/` and creates `htcondor-runner-<you>`, private to you.
   App ids are unique across the tenant, hence your name in it.

Job directories go under `$SCRATCH/htcondor-jobs` (`TAPIS_GAHP_STAGING_DIR`,
relative to the system's `rootDir`).

## 3. HTCondor

Put what `setup` printed in the access point's configuration, e.g.
`/etc/condor/config.d/60-tapis-<you>.conf` (the package's
`50-tapis-gahp.conf` already sets `TAPIS_GAHP`):

```
TAPIS_GAHP_BASE_URL = https://tacc.tapis.io
TAPIS_GAHP_CREDENTIAL_FILE = $ENV(HOME)/.tapis/credential.json
TAPIS_GAHP_EXEC_SYSTEM = stampede3-<you>
TAPIS_GAHP_APP_ID = htcondor-runner-<you>
TAPIS_GAHP_APP_VERSION = 1.0
TAPIS_GAHP_STAGING_DIR = htcondor-jobs
```

With several users on one access point, set these per job instead
(`+remote_TapisExecSystemId`, `+remote_TapisAppId`; see
[admin.md](admin.md#per-job-settings)).

Then check everything, changing nothing:

```
htcondor-tapis verify
```

It checks the credential, the system, Tapis's login to it, the app and its
archive, and that HTCondor's settings point at them; each failure says how
to fix it.

## 4. A first job

```
universe = grid
grid_resource = batch tapis
executable = hello.sh
output = hello.out
error = hello.err
log = hello.log
batch_queue = skx-dev
batch_project = <charge code>
batch_runtime = 600
+remote_RequestCpus = 48
queue
```

- `batch_queue` becomes the Tapis job's logical queue. It must name one of
  the system's logical queues (`htcondor-tapis verify` lists the system;
  Stampede3's are `skx`, `skx-dev`, `icx`, `spr`, `pvc`). `skx-dev` allows
  two hours and three jobs at a time.
- `batch_project` becomes `sbatch --account`. Slurm shows it in lower case
  (`sacct -j <id> --format=Account`).
- `batch_runtime` (seconds) becomes the Tapis job's `maxMinutes`, rounded
  up.
- `+remote_RequestCpus` becomes cores per node. Without it Tapis asks for one
  core, and Stampede3 charges the whole node regardless: 48 cores on `skx`,
  80 on `icx`, 112 on `spr`. HTCondor does not pass `request_cpus` to the
  GAHP itself.

A job like this costs about a sixth of a node-hour. `go test ./test/live`
runs it from a source tree against your own system, app and allocation
(see `test/live/live_test.go`).

## What the first job showed

- Uploads into a new job directory work; Jobs accepts the `rootDir`-relative
  job directory; the job's notes come back intact (the GAHP fetched the
  outputs they list).
- The wrapper runs under the `ZIP` runtime and reports the exit code. A
  non-zero exit has not been tried at TACC yet.
- Without `+remote_RequestCpus` the job got one CPU (`nproc` = 1) of a
  node charged in full.

## Calling the API yourself

For `curl`, write a fresh access token to a file:

```
htcondor-tapis refresh --access-token-out ~/.tapis/token
curl -H "X-Tapis-Token: $(cat ~/.tapis/token)" https://tacc.tapis.io/v3/systems/stampede3-<you>
```
