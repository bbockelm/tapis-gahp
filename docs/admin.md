# Administering tapis_gahp

`tapis_gahp` lets an HTCondor access point (AP) send grid-universe jobs to
HPC systems through a [Tapis v3](https://tapis.readthedocs.io) tenant. It
speaks the blahp's GAHP protocol, so HTCondor needs configuration only, not
patches. This guide covers installing it, choosing how users' Tapis
credentials are kept, and running it.

## How it fits together

```
condor_submit -> schedd -> condor_gridmanager (one per user)
                              |  BLAH_JOB_SUBMIT / STATUS / CANCEL
                              v
                          tapis_gahp (runs as the job owner)
                              |  HTTPS, X-Tapis-Token
                              v
                     Tapis: Files, Jobs, Systems, Apps
                              |
                              v
                  Slurm on the execution system
```

- Jobs use `grid_resource = batch tapis`. The gridmanager starts
  `$(TAPIS_GAHP)` for them; other `batch` jobs keep using the blahp.
- `tapis_gahp` uploads the job's inputs and a small wrapper script to a job
  directory on the execution system, submits a Tapis job running the
  `htcondor-runner` app, polls it, and downloads the outputs into the job's
  `Iwd` before reporting it complete. The access point is the only place
  files move to and from.
- One GAHP runs per user per schedd, as that user.

## Requirements

- HTCondor on the AP. Tested with 25.x and 26.x; no changes to HTCondor.
- For credd-kept credentials: a `condor_credd` on the AP with
  `SEC_CREDENTIAL_DIRECTORY_OAUTH` set.
- A Tapis tenant, and for each user:
  - a Tapis execution system with `canRunBatch: true`, `batchScheduler:
    SLURM`, a `ZIP` job runtime, and the user's login registered (at TACC,
    TMS keys);
  - the runner app, registered by `htcondor-tapis setup` (or
    `htcondor-tapis app register`), visible to the user.

## Install

The access point needs HTCondor already installed (the package depends on
`condor`). On Enterprise Linux 8 or 9:

```
sudo dnf install https://github.com/bbockelm/tapis-gahp/releases/latest/download/tapis-gahp.x86_64.rpm
```

On Debian or Ubuntu:

```
curl -LO https://github.com/bbockelm/tapis-gahp/releases/latest/download/tapis-gahp_amd64.deb
sudo apt install ./tapis-gahp_amd64.deb
```

For ARM, use `tapis-gahp.aarch64.rpm` or `tapis-gahp_arm64.deb`. The same
command upgrades. A particular version is at
`https://github.com/bbockelm/tapis-gahp/releases/download/v<version>/`,
with SHA-256 checksums next to each file.

The package installs `/usr/libexec/condor/tapis_gahp`,
`/usr/bin/htcondor-tapis` and `/etc/condor/config.d/50-tapis-gahp.conf`,
which sets `TAPIS_GAHP`; run `condor_reconfig`. Setting it routes only
`grid_resource = batch tapis` jobs; other `batch` jobs keep using the
blahp.

From source:

```
make build          # bin/tapis_gahp, bin/htcondor-tapis
install -m 0755 bin/tapis_gahp  /usr/libexec/condor/tapis_gahp
install -m 0755 bin/htcondor-tapis /usr/bin/htcondor-tapis
```

Each user (or the factory operator, per frontend identity) prepares the
tenant once, after logging in. On TACC:

```
htcondor-tapis login
htcondor-tapis setup --from stampede3-tapis
htcondor-tapis verify
htcondor-tapis test --fork
```

`setup` creates an execution system that runs plain jobs (a copy of the
public one, with the `ZIP` runtime and TMS SSH keys), the user's SSH
credential on it, and the runner app, records them in
`~/.tapis/setup.json`, and prints a complete submit file. Steps already
done are left alone. `verify` checks all of it, changing nothing. `test`
starts `tapis_gahp` itself and runs a small job through it, reporting each
step. See [tacc.md](tacc.md).

## Configure HTCondor

HTCondor needs one setting, which the package's `50-tapis-gahp.conf` makes:

```
TAPIS_GAHP = /usr/libexec/condor/tapis_gahp
```

Everything else can come from the job, so users need nothing more from the
administrator.

An HTCondor with the `tapis` grid type also runs `TAPIS_GAHP` for
`grid_resource = tapis <tenant URL> [<system>]`, passing the tenant and
system as arguments. They override `TAPIS_GAHP_BASE_URL` and
`TAPIS_GAHP_EXEC_SYSTEM`; the job's own attributes override them. `condor_reconfig` is enough; running GAHPs pick up changes
when the gridmanager restarts them.

## Submitting jobs

`htcondor-tapis setup` prints a complete submit file for the user. For a
TACC user it looks like this, assuming nothing of the configuration but
`TAPIS_GAHP`:

```
universe      = grid
grid_resource = batch tapis

executable            = analyze.sh
transfer_input_files  = data.csv
transfer_output_files = results
output = job.out
error  = job.err
log    = job.log

# A logical queue of the system, the allocation (sbatch --account),
# the run time in seconds, and cores per node.
batch_queue   = skx-dev
batch_project = TG-ABC123456
batch_runtime = 3600
+remote_RequestCpus = 48
queue
```

The GAHP runs as the job owner, and finds in the owner's `~/.tapis`:

- the credential `htcondor-tapis login` wrote (`credential.json`);
- the system and app `htcondor-tapis setup` made (`setup.json`). Without
  it, the app defaults to `htcondor-runner-<tapis user>`, the one `setup`
  registers.

A job submitted from another account, or using another tenant, system or
credential, names them:

```
+remote_TapisBaseUrl      = "https://tacc.tapis.io"
+remote_TapisTokenFile    = "/home/alice/.tapis/credential.json"
+remote_TapisExecSystemId = "stampede3-alice"
+remote_TapisAppId        = "htcondor-runner-alice"
```

- A credential kept in the credd is named with
  `+remote_TapisCreddService = "tapisgahp"` (or `+remote_TapisCreddHandle`)
  instead of `+remote_TapisTokenFile`.
- `+remote_RequestCpus` is needed because the gridmanager does not pass
  `request_cpus` to the GAHP; without it Tapis asks for one core. HTCondor
  has no first-class submit command for these attributes; `+remote_X` and
  `MY.remote_X` are the same.
- Comments in submit files (and HTCondor configuration) go on lines of
  their own: `batch_runtime = 3600 # seconds` makes `# seconds` part of the
  value.

### Per-job settings

Every setting that shapes a job can be set per job, overriding the GAHP's.
One GAHP serves every job of a user on a schedd, so this is how one access
point reaches several tenants, systems or allocations.

| Job attribute | Overrides |
|---|---|
| `+remote_TapisBaseUrl` | `TAPIS_GAHP_BASE_URL` (tenant) |
| `+remote_TapisTokenFile` | the GAHP's credential: a credential file or access-token file |
| `+remote_TapisCreddHandle`, `+remote_TapisCreddService` | the GAHP's credential: one kept in the credd |
| `+remote_TapisExecSystemId` | `TAPIS_GAHP_EXEC_SYSTEM` |
| `+remote_TapisAppId`, `+remote_TapisAppVersion` | `TAPIS_GAHP_APP_ID`, `TAPIS_GAHP_APP_VERSION` |
| `+remote_TapisStagingDir` | `TAPIS_GAHP_STAGING_DIR` |
| `+remote_TapisSetupFrom`, `+remote_TapisSetupRoot` | `TAPIS_GAHP_SETUP_FROM`, `TAPIS_GAHP_SETUP_ROOT` (below) |
| `+remote_TapisJobType` | `FORK` runs the job on the system's host (a login node) outside the batch scheduler, as a Tapis FORK job; no allocation is charged. Default `BATCH`. |

A job's tenant and credential are recorded in its job id
(`GridJobId = batch tapis tapis/<uuid>?base=...&file=...`, or
`tapis/staging/<hash>?...` for a job whose inputs were still uploading when
it was submitted), so status and removal reach the right tenant with the
right credential after a restart.
A credential file and a credd handle are not both allowed, and a tenant
other than the GAHP's needs a credential of its own.

### Setup at submit

A job can have `tapis_gahp` do what `htcondor-tapis setup` does, for users
who cannot run it (a browser user of the HTTP API server):

```
+remote_TapisSetupFrom = "stampede3-tapis"
```

At submit, with the job's own credential, `tapis_gahp` makes whatever is
missing: the execution system `stampede3-<tapis user>` (a copy of
`TapisSetupFrom` with rootDir `TapisSetupRoot`), the user's TMS SSH
credential on it, and the runner app `htcondor-runner-<tapis user>`.
A system that exists keeps its own rootDir. For a new one, without
`TapisSetupRoot`, `tapis_gahp` finds the user's `$SCRATCH` as
`htcondor-tapis setup` does, with a helper system `<system>-root` rooted
at `/` ([tacc.md](tacc.md#2-the-tenant-and-your-submit-file)). A job that names `TapisExecSystemId` or
`TapisAppId` gets those set up instead.

- Setups for one Tapis user run one at a time, within a GAHP and, through a
  lock file in `TAPIS_GAHP_STATE_DIR`, across GAHPs. A setup that
  succeeded is not checked again for an hour.
- A failed setup holds the job with the reason, e.g. `setting up Tapis for
  alice (system stampede3-alice copied from stampede3-tapis, app
  htcondor-runner-alice): creating your SSH credential on stampede3-alice
  with TACC's key service (... your account on the host must exist: log in
  once over SSH): ...`. After fixing the cause, `condor_release` tries
  again.
- Administrator defaults: `TAPIS_GAHP_SETUP_FROM` and
  `TAPIS_GAHP_SETUP_ROOT` (which may hold `{tapis_user}`). A job's own
  `TapisSetupFrom` names the system it makes ahead of
  `TAPIS_GAHP_EXEC_SYSTEM`; the administrator's default comes after it and
  after the owner's `setup.json`.

### Administrator defaults (optional)

Each setting comes from the job, else the administrator's configuration,
else the owner's `~/.tapis`. An administrator can set defaults for jobs
that name nothing and whose owners have not run `setup`:

```
# /etc/condor/config.d/60-tapis.conf
TAPIS_GAHP_BASE_URL = https://tacc.tapis.io
TAPIS_GAHP_EXEC_SYSTEM = stampede3-{tapis_user}
TAPIS_GAHP_APP_ID = htcondor-runner-{tapis_user}
```

`{tapis_user}` in the system and app ids is replaced by each job's Tapis
username (from its credential), so one line serves every user whose
system and app follow `setup`'s names. Setting `TAPIS_GAHP_CREDENTIAL_FILE`
or `TAPIS_GAHP_USE_CREDD` replaces the `~/.tapis/credential.json` default.

### Settings

Each setting is read from the HTCondor configuration (subsystem
`TAPIS_GAHP`), or from an environment variable or `tapis_gahp` flag of the
same name.

| Setting | Default | Meaning |
|---|---|---|
| `TAPIS_GAHP_BASE_URL` | | Tenant URL |
| `TAPIS_GAHP_ALLOWED_BASE_URLS` | | The only tenants jobs may name (`TapisBaseUrl`), besides `TAPIS_GAHP_BASE_URL`. Without it, any `https` URL (or `http` to loopback). Set it where submit files are not the GAHP user's own (a CE, a factory) |
| `TAPIS_GAHP_USE_CREDD` | false | Read each user's credential from the credd |
| `TAPIS_GAHP_CREDD_SERVICE` | `tapisgahp` | credd service name of the credential |
| `TAPIS_GAHP_CREDENTIAL_FILE` | `~/.tapis/credential.json` | An `htcondor-tapis` credential file; the GAHP refreshes it |
| `TAPIS_GAHP_USER_DIR` | `~/.tapis` | Where the owner's `credential.json` and `setup.json` are looked for |
| `TAPIS_GAHP_TOKEN_FILE` | | A file holding an access token, re-read when it changes |
| `TAPIS_GAHP_USERNAME`, `TAPIS_GAHP_PASSWORD_FILE` | | Password grant, for service accounts only |
| `TAPIS_GAHP_EXEC_SYSTEM` | `setup.json` | Default execution system; `{tapis_user}` is replaced |
| `TAPIS_GAHP_APP_ID`, `TAPIS_GAHP_APP_VERSION` | `setup.json`, else `htcondor-runner-{tapis_user}` | The runner app; version defaults to the latest |
| `TAPIS_GAHP_SETUP_FROM` | | System to copy when a job's owner has no execution system or runner app; they are made at submit ([Setup at submit](#setup-at-submit)) |
| `TAPIS_GAHP_SETUP_ROOT` | | rootDir of a system `TAPIS_GAHP_SETUP_FROM` makes; `{tapis_user}` is replaced |
| `TAPIS_GAHP_STAGING_DIR` | `htcondor-jobs` | Job directories, relative to the system's `rootDir` |
| `TAPIS_GAHP_STATE_DIR` | `~/.tapis_gahp` | Per-user cache of finished jobs, and records of uploads under way |
| `TAPIS_GAHP_CLEANUP` | true | Delete a job's remote directory after its outputs arrive |
| `TAPIS_GAHP_MAX_TRANSFERS` | 8 | Concurrent file transfers per GAHP, and concurrent job uploads |
| `TAPIS_GAHP_STATUS_CACHE_TTL` | 30 | Seconds a job's status is reused; one jobs search then refreshes every job polled. Negative: one query per job per poll |
| `TAPIS_GAHP_MAX_REQUESTS_PER_SECOND` | 5 | Requests per second to each tenant (0: unlimited) |
| `TAPIS_GAHP_MAX_REQUESTS_IN_FLIGHT` | 16 | Concurrent requests to each tenant (0: unlimited) |
| `TAPIS_GAHP_SUBMIT_TIMEOUT` | 240 | Seconds a submit waits for its uploads; past it they continue in the background. Keep it below `GRIDMANAGER_GAHP_CALL_TIMEOUT` (300). |
| `TAPIS_GAHP_STAGING_TIMEOUT` | 21600 | Seconds a job's uploads and Tapis submit may take before the job is held |
| `TAPIS_GAHP_LOG` | | Log file, written as the job owner. Without one (or if it cannot be opened), warnings go to stderr, which the gridmanager logs at `D_FULLDEBUG`. |
| `TAPIS_GAHP_DEBUG` | false | Debug logging |

## Credentials

A Tapis access token carries the user's whole Tapis identity; it has no
scopes. It lasts a few hours. Long-running use needs a refresh token, which
lasts much longer and must be guarded like a password. Users obtain one with
`htcondor-tapis`, which never asks for their password: it uses the tenant's own
login pages.

Once per user:

```
htcondor-tapis create-client --base-url https://tacc.tapis.io
```

This asks for an access token copied from the tenant's token page
(`<base-url>/v3/oauth2/webapp`) and saves an OAuth client to
`~/.tapis/client.json`.

### File (the default for users)

The user runs `htcondor-tapis login`, which writes the credential to
`~/.tapis/credential.json`, mode 0600. The GAHP uses that file when the
job names no credential and the administrator has configured none. A job
can name a different file:

```
+remote_TapisTokenFile = "/home/alice/.tapis/other-tenant.json"
```

The GAHP runs as the user and refreshes the file in place. Several GAHPs and
`htcondor-tapis` can share it; refreshes are serialized with a lock file
beside it. The refresh token sits on disk, readable by the user only.

### credd (keeps the refresh token off the user's disk)

On an access point that runs a `condor_credd`, the user stores the
credential there instead:

```
htcondor-tapis login --credd
htcondor-tapis show --credd
```

and the job names it:

```
+remote_TapisBaseUrl      = "https://tacc.tapis.io"
+remote_TapisCreddService = "tapisgahp"
```

The credd keeps it as `$(SEC_CREDENTIAL_DIRECTORY_OAUTH)/<user>/tapisgahp.use`,
owned by root, mode 0600. Nothing is left in the user's home directory. The
GAHP fetches the user's credential from the credd, refreshes it, and stores
the refreshed copy back. A job whose credential is not stored is held with
the reason `no Tapis credential in the credd (service tapisgahp); store one
with htcondor-tapis login --credd`; after logging in, the user releases it
with `condor_release`.

Administrator default: `TAPIS_GAHP_USE_CREDD = true` (with
`TAPIS_GAHP_BASE_URL`). Administrator notes:

- **Idle users lose their credential.** The credd deletes a user's OAuth
  credentials about `ABSENT_OWNER_LIFETIME` + `SEC_CREDENTIAL_SWEEP_DELAY`
  (default 5 minutes + 1 hour) after the user's last job leaves the queue.
  To keep credentials across longer gaps, raise
  `SEC_CREDENTIAL_SWEEP_DELAY` (for example to `2592000`, 30 days).
- **Keep the credential off execute nodes.** A vanilla job with
  `use_oauth_services = tapisgahp` would have the credential copied into
  its sandbox. To refuse such jobs:

  ```
  SUBMIT_REQUIREMENT_NAMES = $(SUBMIT_REQUIREMENT_NAMES) NoTapisCredential
  SUBMIT_REQUIREMENT_NoTapisCredential = ! stringListMember("tapisgahp", OAuthServicesNeeded ?: "")
  SUBMIT_REQUIREMENT_NoTapisCredential_REASON = "The Tapis credential cannot be sent to jobs."
  ```

- The service name `tapisgahp` is chosen not to collide with an OAuth
  credmon provider. Change it with `TAPIS_GAHP_CREDD_SERVICE` (and
  `--credd-service` for `htcondor-tapis`, which also reads the setting from
  the configuration).
- No credmon is involved; the credential is stored with `NeedRefresh =
  false`, so a running OAuth credmon leaves it alone.
- Several credentials per user: `htcondor-tapis login --credd
  --credd-handle <handle>`, named in the job with `+remote_TapisCreddHandle`.
- The credd may instead hold an access token alone, in the credmon's
  `.use` form (`{"access_token": ..., "expires_at": ...}`), that another
  party keeps fresh. The HTCondor API server stores one for a connector
  to a Tapis tenant with `CREDD = true`, under the connector's service name (for
  `site:tacc`, `+remote_TapisCreddService = "webapi-site-tacc"`). The GAHP
  reads it again as it nears expiry and sends it only to the tenant that
  issued it.

### Access tokens only (delegation)

When the refresh token must stay elsewhere, such as a GlideinWMS frontend
providing credentials to a factory's access point, run on the holding host:

```
htcondor-tapis refresh --daemon --access-token-out /path/to/token
```

Ship the token file to the access point and have jobs name it with
`+remote_TapisTokenFile = "/path/to/token"` and `+remote_TapisBaseUrl`.
The GAHP sends the token only to the tenant whose URL its `iss` claim
names, so a job cannot send it elsewhere. The GAHP re-reads the file when
it changes. Only short-lived access tokens reach the access point.
Administrator default: `TAPIS_GAHP_TOKEN_FILE`.

A job may name any credential its owner can read. Where the submit ad is
not written by the GAHP's user (a CE route, a factory entry), the
attributes that name credentials (`TapisTokenFile`, `TapisCreddHandle`,
`TapisCreddService`) are the operator's to set: set them in the route or
entry, and set `TAPIS_GAHP_ALLOWED_BASE_URLS`.

## GlideinWMS factories

[glideinwms.md](glideinwms.md) walks through a factory entry and a frontend end to end.

A GlideinWMS factory can't submit `batch tapis` itself. For every `batch`
grid type it adds SSH options and `user@host` to the grid resource, which
selects the remote GAHP over SSH instead of `tapis_gahp`. Glideins go
through an HTCondor-CE instead. The factory entry is an ordinary `condor`
entry. The CE's route sets `GridResource = "batch tapis"` and every
`remote_Tapis*` attribute, and the CE's gridmanager runs `tapis_gahp` as
the local account the frontend's token maps to:

```
# /etc/condor-ce/config.d/90-tapis.conf on the CE
TAPIS_GAHP = /usr/libexec/condor/tapis_gahp
JOB_ROUTER_ROUTE_NAMES = Tapis
JOB_ROUTER_ROUTE_Tapis @=jrt
  GridResource = "batch tapis"
  default_queue = skx
  SET remote_TapisBaseUrl "https://tacc.tapis.io"
  SET remote_TapisTokenFile "/home/<account>/.tapis/credential.json"
  SET remote_TapisExecSystemId "stampede3-<TACC user>"
  SET remote_TapisAppId "htcondor-runner-<TACC user>"
  SET BatchProject "<charge code>"
@jrt
```

As that account, `htcondor-tapis login`, `setup` and `verify` prepare the
credential, system and app; give `verify` the CE's configuration with
`CONDOR_CONFIG=/etc/condor-ce/condor_config`. The CE passes the glidein's
`xcount` on as cores on one node.

Many GAHPs may submit to the same tenant. Each job carries the
gridmanager's `JobDirectory` (pool, schedd name, job id and submit time),
which is unique across access points as long as `COLLECTOR_HOST` names the
pool and `GLOBAL_JOB_ID_WITH_TIME` is not turned off.

## Operations

- **Diagnosing.** `htcondor-tapis verify`, run as the user, checks the
  credential, the system, Tapis's login to it, the app and the HTCondor
  settings, and says how to fix each failure. `htcondor-tapis test` then
  runs a small job through the installed `tapis_gahp` without HTCondor,
  reporting each step.
- **Logs.** Without `TAPIS_GAHP_LOG`, the GAHP writes warnings to its
  stderr, and the gridmanager log (`GridmanagerLog.<user>`) records them,
  and each GAHP command and reply, only with
  `GRIDMANAGER_DEBUG = D_FULLDEBUG`. For the GAHP's own log, set
  `TAPIS_GAHP_LOG = $ENV(HOME)/.tapis/tapis_gahp.log` and
  `TAPIS_GAHP_DEBUG = true`: the GAHP runs as the job owner, so the log
  must be somewhere the owner can write. If it cannot be opened, the GAHP
  says so on stderr and logs there.
- **Restarts.** A Tapis job records where its files are and what to bring
  back, so a restarted GAHP or gridmanager finishes jobs that an earlier one
  submitted. `TAPIS_GAHP_STATE_DIR` caches finished results and records
  uploads under way; a restarted GAHP resumes an interrupted upload when the
  gridmanager next asks about the job. Entries older than 30 days are
  pruned.
- **Removal.** `condor_rm` stops the job's uploads, cancels its Tapis job
  and deletes its remote directory.
- **Holds.** Common hold reasons:

  | Reason | Cause |
  |---|---|
  | `no Tapis credential in the credd ...` | The user has not stored one, or it was swept |
  | `no Tapis credential: run htcondor-tapis login ...` | The job names no credential, none is configured, and the owner has no `~/.tapis/credential.json` |
  | `the Tapis refresh token has expired ...` | The user must log in again |
  | `Tapis job failed: ...` | The job failed in Tapis; the rest is Tapis's last message |
  | `Output files missing on the execution system: ...` | A `transfer_output_files` entry was not produced |
  | `staging inputs failed: ...` | An upload, or the Tapis submit after it, failed in the background |
  | `staging inputs took longer than ... (TAPIS_GAHP_STAGING_TIMEOUT)` | Inputs did not upload within `TAPIS_GAHP_STAGING_TIMEOUT` |
  | `staging inputs took longer than ... and cannot continue in the background` | The submit ad has no `JobDirectory`, or the GAHP has no `TAPIS_GAHP_STATE_DIR` |
  | `tapis_gahp has no record of staging this job's inputs ...` | The staging record was lost (`TAPIS_GAHP_STATE_DIR` removed or changed) and Tapis has no job for it |
  | `no Tapis execution system` / `no Tapis app` | The owner has not run `htcondor-tapis setup`; or set `TAPIS_GAHP_EXEC_SYSTEM` / `TAPIS_GAHP_APP_ID`, or the job's `+remote_` attribute |
  | `setting up Tapis for ...` | A [setup at submit](#setup-at-submit) failed; the rest says which step and why |

- **Load on Tapis.** The gridmanager asks about each job about once a
  minute. The GAHP answers queued and running jobs from one jobs search per
  credential every `TAPIS_GAHP_STATUS_CACHE_TTL` seconds, and caps its
  request rate to each tenant. A 429 or 503 with `Retry-After` from a tenant
  holds every request to that tenant, and only that tenant, until then.
  Each GAHP (one per user per schedd) has its own limit.
- **Repeated submits.** Each Tapis job is tagged with a hash of the
  gridmanager's `JobDirectory` and records the full value in its notes. A
  submit the gridmanager repeats after a lost reply finds the live job and
  returns it, so a crash at the wrong moment does not start a second job.
  At startup the GAHP warns if `COLLECTOR_HOST` or
  `GLOBAL_JOB_ID_WITH_TIME` make that name less than unique.
- **Large inputs.** A submit waits up to `TAPIS_GAHP_SUBMIT_TIMEOUT` for
  its uploads. Past that it returns, the uploads continue in the
  background, and the job stays idle until its Tapis job is submitted. At
  most `TAPIS_GAHP_MAX_TRANSFERS` jobs upload at once; the rest wait their
  turn. Data that is already on the execution system, or reachable by URL
  in `transfer_input_files`, need not pass through the access point.
