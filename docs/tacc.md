# Running against TACC's Tapis tenant

All steps have been run against `tacc.tapis.io` and Stampede3
(2026-12-01): the first job ran on `skx-dev` (Slurm job 3783070) and its
outputs came back. `go test ./test/live` repeats it with your own system,
app and allocation (see `test/live/live_test.go`).

## 1. Credential

Your TACC password goes only into TACC's own pages, never into
`tapis-gahp`.

1. **Get a token in the browser.** Open
   <https://tacc.tapis.io/v3/oauth2/webapp> (the Tapis Token Web App), log in
   (MFA included), and copy the access token it shows. It lasts about 4 hours
   and is used only for the next step.
2. **Create your own OAuth client** with that token. The client id and key
   are saved to `~/.tapis/client.json`, mode 0600:

   ```
   bin/tapis-gahp create-client --base-url https://tacc.tapis.io   # paste the token; input is hidden
   ```

   Or skip `tapis-gahp` for this step:

   ```
   curl -H "X-Tapis-Token: $TOKEN" -H 'Content-Type: application/json' \
     -d '{"description":"HTCondor tapis-gahp"}' https://tacc.tapis.io/v3/oauth2/clients
   ```

3. **Device login** with that client. Open the URL it prints and enter the
   code on TACC's device page. This yields a refresh token (1 year by
   default) bound to your client, stored in `~/.tapis/credential.json`,
   mode 0600:

   ```
   bin/tapis-gahp login
   bin/tapis-gahp show
   bin/tapis-gahp refresh --force && bin/tapis-gahp show   # proves the refresh path
   ```

   On an access point that runs a credd, `bin/tapis-gahp login --credd`
   keeps the credential there instead (see [admin.md](admin.md)).

4. **An access token file**, if you want to call the Tapis API with `curl`:

   ```
   bin/tapis-gahp refresh --access-token-out ~/.tapis/token
   ```

## 2–4. Execution system, SSH credential, runner app

Log in to the machine once over SSH (MFA) so your account exists, then:

```
bin/tapis-gahp setup --from stampede3-tapis --root $SCRATCH
```

It prints the HTCondor settings for step 5. What it does, each step left
alone if already done:

1. **System.** TACC's public systems (`stampede3-tapis`, `frontera-tapis`,
   `vista-tapis`) run only container jobs (`jobRuntimes: SINGULARITY`), and
   the runner app is a plain `ZIP` app. So it creates `stampede3-<you>`, a
   copy of the public one (host, port, scheduler, queues) with a `ZIP`
   runtime, no scheduler profile, `rootDir` = your scratch, and
   `defaultAuthnMethod: TMS_KEYS`.
2. **SSH credential.** If Tapis cannot list the root directory, it asks
   TACC's key service for your keys
   (`POST /v3/systems/credential/<system>/user/<you>?createTmsKeys=true`).
   Tapis verifies new keys with the system's default method, so the
   system must use `TMS_KEYS` (with `PKI_KEYS` the check finds no key and
   the TMS keys are discarded); it also needs `effectiveUserId:
   ${apiUserId}`.
3. **App.** It uploads the runner app (built into `tapis-gahp`) to
   `apps/` under your scratch and creates `htcondor-runner-<you>` (app ids
   are unique across the tenant), private to you.

The staging directory (`TAPIS_GAHP_STAGING_DIR`, a Files path relative to
the system's `rootDir`) is then `htcondor-jobs`: `$SCRATCH/htcondor-jobs`.

## 5. HTCondor

```
TAPIS_GAHP = /usr/libexec/condor/tapis_gahp
TAPIS_GAHP_BASE_URL = https://tacc.tapis.io
TAPIS_GAHP_CREDENTIAL_FILE = $ENV(HOME)/.tapis/credential.json
TAPIS_GAHP_EXEC_SYSTEM = stampede3-<you>
TAPIS_GAHP_APP_ID = htcondor-runner-<you>
TAPIS_GAHP_APP_VERSION = 1.0
TAPIS_GAHP_STAGING_DIR = htcondor-jobs
TAPIS_GAHP_LOG = /tmp/tapis_gahp.$ENV(USER).log
TAPIS_GAHP_DEBUG = true
```

## 6. First job

```
universe = grid
grid_resource = batch tapis
executable = hello.sh
output = hello.out
error = hello.err
log = hello.log
batch_queue = skx-dev
batch_project = <charge code, e.g. from /usr/local/etc/taccinfo>
batch_runtime = 600
+remote_RequestCpus = 48
queue
```

`batch_queue` becomes `execSystemLogicalQueue`. It must name one of the
system's logical queues, which is not necessarily the Slurm partition name.
`batch_project` becomes `--account=<allocation>`, and `batch_runtime` (in seconds) becomes `maxMinutes`, rounded up.

## What the first job showed

- Uploads into a new job directory work; Jobs accepts the `rootDir`-relative
  exec directory; the job's notes come back intact (the GAHP fetched the
  outputs they list).
- The wrapper ran under the ZIP runtime and the job reported exit 0. A
  non-zero exit has not been tried on TACC yet.
- The job got **one CPU** (`nproc` = 1): Tapis asks Slurm for one core per
  node unless told otherwise, and the gridmanager does not pass
  `request_cpus` to the GAHP. Stampede3 charges whole nodes regardless, so
  set `+remote_RequestCpus` (48 on `skx`/`skx-dev`, 80 on `icx`, 112 on
  `spr`); the GAHP sends it as Tapis's cores per node. HTCondor-CE routes
  can pass `RequestCpus` in `CERequirements` instead.
