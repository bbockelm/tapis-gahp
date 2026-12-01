# Running against TACC's Tapis tenant

Step 1 has been run against `tacc.tapis.io`. The rest is the plan for the
first real job; correct it as you go.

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

List the systems you can use:

```
curl -s -H "X-Tapis-Token: $(cat ~/.tapis/token)" 'https://tacc.tapis.io/v3/systems?listType=ALL&select=id,host,rootDir,jobWorkingDir,canRunBatch'
```

The system must have:

- `canExec: true`, `canRunBatch: true` and `batchScheduler: SLURM`;
- a `ZIP` entry in `jobRuntimes`;
- credentials registered for you. TACC uses TMS keys; see the Tapis
  "Systems" docs.

If you create your own system, put `HOST_EVAL($SCRATCH)` in its
`jobWorkingDir`.

## 3. Staging directory

`TAPIS_GAHP_STAGING_DIR` is a Files API path relative to the system's
`rootDir`, and the Files API does not evaluate `HOST_EVAL`. So:

- With `rootDir = HOST_EVAL($HOME)` (or your home path), the default
  `htcondor-jobs` works. It means `~/htcondor-jobs`.
- With `rootDir = /`, give the full path, e.g.
  `scratch/<group>/<you>/htcondor-jobs`. Scratch is the right place on TACC
  machines.

## 4. The runner app

```
make app
deploy/app/register.py --base-url https://tacc.tapis.io --token-file ~/.tapis/token \
  --exec-system <system> --app-archive bin/htcondor-runner-1.0.tgz
```

This uploads the archive to `apps/` on the exec system and creates
`htcondor-runner` 1.0 (ZIP runtime, BATCH).

## 5. HTCondor

```
TAPIS_GAHP = /usr/libexec/condor/tapis_gahp
TAPIS_GAHP_BASE_URL = https://tacc.tapis.io
TAPIS_GAHP_CREDENTIAL_FILE = $ENV(HOME)/.tapis/credential.json
TAPIS_GAHP_EXEC_SYSTEM = <system>
TAPIS_GAHP_APP_ID = htcondor-runner
TAPIS_GAHP_APP_VERSION = 1.0
TAPIS_GAHP_STAGING_DIR = <from step 3>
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
batch_queue = development
batch_project = <allocation>
batch_runtime = 600
queue
```

`batch_queue` becomes `execSystemLogicalQueue`. It must name one of the
system's logical queues, which is not necessarily the Slurm partition name.
`batch_project` becomes `--account=<allocation>`, and `batch_runtime` (in seconds) becomes `maxMinutes`, rounded up.

## What to watch the first time

- **Upload paths.** Does `POST /v3/files/ops/<system>/<path>` create the
  parent directories on a TACC system?
- **Exec directories.** Does Jobs accept a leading-`/` `execSystemExecDir`
  that is relative to `rootDir`? It should.
- **Notes.** Does the `notes` object round-trip unchanged on
  `GET /v3/jobs/{uuid}`? Restart safety depends on it.
- **Wrapper and exit code.** `tapisjob_app.sh` runs `/bin/sh .htcondor_job.sh`
  in the exec dir, and `.htcondor_exit_status` should appear there.
- **Scheduler options.** Does `--account=` in `schedulerOptions` pass TACC's
  `--tapis-profile` checks, and is the `name` field on scheduler options
  accepted?
