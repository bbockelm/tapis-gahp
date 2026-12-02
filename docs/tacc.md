# Running against TACC's Tapis tenant

All steps have been run against `tacc.tapis.io` and Stampede3
(2026-12-01): the first job ran on `skx-dev` (Slurm job 3783070) and its
outputs came back. `go test ./test/live` repeats it with your own system,
app and allocation (see `test/live/live_test.go`).

## 1. Credential

Your TACC password goes only into TACC's own pages, never into
`tapis-token`.

1. **Get a token in the browser.** Open
   <https://tacc.tapis.io/v3/oauth2/webapp> (the Tapis Token Web App), log in
   (MFA included), and copy the access token it shows. It lasts about 4 hours
   and is used only for the next step.
2. **Create your own OAuth client** with that token. The client id and key
   are saved to `~/.tapis/client.json`, mode 0600:

   ```
   bin/tapis-token create-client --base-url https://tacc.tapis.io   # paste the token; input is hidden
   ```

   Or skip `tapis-token` for this step:

   ```
   curl -H "X-Tapis-Token: $TOKEN" -H 'Content-Type: application/json' \
     -d '{"description":"HTCondor tapis-gahp"}' https://tacc.tapis.io/v3/oauth2/clients
   ```

3. **Device login** with that client. Open the URL it prints and enter the
   code on TACC's device page. This yields a refresh token (1 year by
   default) bound to your client, stored in `~/.tapis/credential.json`,
   mode 0600:

   ```
   bin/tapis-token login
   bin/tapis-token show
   bin/tapis-token refresh --force && bin/tapis-token show   # proves the refresh path
   ```

   On an access point that runs a credd, `bin/tapis-token login --credd`
   keeps the credential there instead (see [admin.md](admin.md)).

4. **An access token file** for the `curl` and `register.py` steps below:

   ```
   bin/tapis-token refresh --access-token-out ~/.tapis/token
   ```

## 2. Execution system

TACC's public systems (`stampede3-tapis`, `frontera-tapis`, `vista-tapis`)
run only container jobs (`jobRuntimes: SINGULARITY`). The runner app is a
plain `ZIP` app, so create your own system for the same host. Steps 2–4
were run against Stampede3 on 2026-12-01; they create records under your
account only and spend no allocation.

Copy TACC's definition and change three things: a `ZIP` runtime, no
scheduler profile, and `TMS_KEYS` login (Tapis then gets an SSH key from
TACC's key service, with no password):

```json
{
  "id": "stampede3-<you>",
  "systemType": "LINUX",
  "host": "stampede3.tacc.utexas.edu",
  "port": 22,
  "defaultAuthnMethod": "TMS_KEYS",
  "effectiveUserId": "${apiUserId}",
  "rootDir": "<your $SCRATCH>",
  "canExec": true,
  "canRunBatch": true,
  "jobRuntimes": [{"runtimeType": "ZIP"}],
  "jobWorkingDir": "HOST_EVAL($SCRATCH)/tapis/${JobUUID}",
  "batchScheduler": "SLURM",
  "batchDefaultLogicalQueue": "skx-dev",
  "batchLogicalQueues": "<copy from GET /v3/systems/stampede3-tapis>"
}
```

```
T=$(cat ~/.tapis/token)
curl -H "X-Tapis-Token: $T" -H 'Content-Type: application/json' --data @system.json \
  'https://tacc.tapis.io/v3/systems?skipCredentialCheck=true'
curl -X POST -H "X-Tapis-Token: $T" -H 'Content-Type: application/json' -d '{}' \
  'https://tacc.tapis.io/v3/systems/credential/stampede3-<you>/user/<you>?createTmsKeys=true'
curl -H "X-Tapis-Token: $T" 'https://tacc.tapis.io/v3/files/ops/stampede3-<you>/?limit=5'   # proves the login
```

`createTmsKeys` needs `defaultAuthnMethod: TMS_KEYS`: Tapis verifies the new
credential with the system's default method, and with `PKI_KEYS` it finds
no key and discards the TMS one. It also needs `effectiveUserId:
${apiUserId}` and no login-user mapping. Your account on the machine must
exist (log in once over SSH).

## 3. Staging directory

`TAPIS_GAHP_STAGING_DIR` is a Files path relative to the system's `rootDir`.
With `rootDir` set to your `$SCRATCH`, the default `htcondor-jobs` means
`$SCRATCH/htcondor-jobs`.

## 4. The runner app

App ids are unique across the tenant; include your name:

```
make app
deploy/app/register.py --base-url https://tacc.tapis.io --token-file ~/.tapis/token \
  --exec-system stampede3-<you> --app-id htcondor-runner-<you> --app-archive bin/htcondor-runner-1.0.tgz
```

This uploads the archive to `$SCRATCH/apps/` and creates the app (ZIP
runtime, BATCH), private to you.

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
