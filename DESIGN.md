# tapis-gahp design

`tapis_gahp` runs HTCondor grid-universe jobs on HPC systems through a
[Tapis v3](https://tapis.readthedocs.io) tenant. It is a GAHP: a helper the
gridmanager starts, as the job owner, and drives over stdin/stdout.
`htcondor-tapis` is the command users and administrators run around it.

## How HTCondor reaches it

- **The blahp dialect.** Its model (submit a described job to a batch
  system, poll by id, cancel) matches Tapis Jobs, a REST facade over Slurm.
  The protocol layer is [golang-gahp](https://github.com/bbockelm/golang-gahp),
  checked against the real blahpd and the real gridmanager.
- **Routing without code changes.** `INFNBatchJob` reads `<batch-type>_GAHP`
  before `BATCH_GAHP`, so `grid_resource = batch tapis` with
  `TAPIS_GAHP = /usr/libexec/condor/tapis_gahp` sends only these jobs here.
  Anything after the batch type (`batch tapis user@host`) would make the
  gridmanager use a remote GAHP over SSH instead.
- **Per-job settings.** The gridmanager copies every `REMOTE_<attr>` job
  attribute into the submit ad as `<attr>`, so `+remote_TapisExecSystemId`
  reaches the GAHP as `TapisExecSystemId`. Attributes in `CERequirements`
  (HTCondor-CE routes) are read too (`blah.JobAttr`).
- **Local mode.** The gridmanager transfers no files for a local batch GAHP:
  it passes `Iwd`, `Cmd`, `In`/`Out`/`Err`, `TransferInput`,
  `TransferOutput` and remaps, and takes `JobStatus = 4` to mean the outputs
  are in place. `tapis_gahp` moves files both ways through the Tapis Files
  API.

## A job's life

1. **Submit.** Resolve the job's tenant, credential, system and app (below).
   Look for a live Tapis job from an earlier submit of the same job (below).
   Create `<staging dir>/<JobDirectory>-<random>` on the system, upload the
   executable, stdin, inputs and a wrapper script (`.htcondor_job.sh`); URL
   inputs become Tapis `fileInputs`. Submit with that directory as the exec,
   input and output directory, `archiveMode = NEVER`, the resources mapped
   from the ad, tags, and a `notes.htcondor` record of the system,
   directory, `Iwd`, outputs and submit key, and return `tapis/<uuid>`.
2. **Background staging.** The submit has a deadline
   (`TAPIS_GAHP_SUBMIT_TIMEOUT`, 240 s) below the gridmanager's 300 s. If
   the uploads and the Tapis submit have not finished by then, they
   continue detached from the request (bounded by
   `TAPIS_GAHP_STAGING_TIMEOUT`, 6 h), and the submit returns a provisional
   id, `tapis/staging/<submit-key hash>`. A staging record in
   `TAPIS_GAHP_STATE_DIR` (`<hash>.staging`, 0600) holds the submit ad, the
   job's tenant and credential reference (a path or credd handle, never a
   token), system, app, directory and state: staging, submitted (with the
   uuid), failed (with the reason) or cancelled. A job without a
   `JobDirectory`, or a GAHP without a state directory, fails the submit
   instead. At most `TAPIS_GAHP_MAX_TRANSFERS` stagings run at once; the
   rest wait, and their deadline starts when they run.
3. **The wrapper** sets the environment, runs the executable with its
   arguments and redirections, writes the exit code to
   `.htcondor_exit_status`, and always exits 0, so a `FAILED` Tapis job means
   "could not run" and the job's own exit code reaches HTCondor exactly.
4. **Status.**

   | Tapis | `JobStatus` |
   |---|---|
   | PENDING, PROCESSING_INPUTS, STAGING_*, SUBMITTING_JOB, QUEUED, BLOCKED, PAUSED | 1 Idle |
   | RUNNING, ARCHIVING | 2 Running |
   | FAILED | 5 Held, with Tapis's last message |
   | CANCELLED | 3 Removed |
   | FINISHED | outputs fetched, then 4 Completed with `ExitCode` |

   On `FINISHED` the GAHP reads the exit code, downloads `Out`, `Err` and
   `TransferOutput` (with remaps; atomic writes; the user's umask), records
   the final status ad in `TAPIS_GAHP_STATE_DIR`, and deletes the remote
   directory. This runs once per job, detached from the request; polls
   meanwhile report Running. A missing output is a hold.

   A provisional id reports by its record: staging is 1 Idle; submitted is
   answered as the uuid (bulk cache and outputs included); failed is 5 Held
   with the reason; cancelled is 3 Removed. With no record, a search for
   the submit-key tag finds the job (and records it); with no job either,
   the job is held, and releasing it submits it again.
5. **Cancel** cancels the Tapis job (a terminal or unknown job counts as
   success) and deletes its directory once it is terminal. For a
   provisional id it also stops the staging, finds a job submitted as it
   stopped, deletes the directory and marks the record cancelled.
6. **Ping** succeeds without a GAHP-wide credential, so configuration and
   credential problems hold the job with a reason instead of leaving it
   idle.

## What a job names, and defaults

Each setting comes from the job, else the administrator's default, else the
job owner's own `htcondor-tapis` files (`TAPIS_GAHP_USER_DIR`, default
`~/.tapis`; the gridmanager sets `HOME` to the owner's home):

| Setting | Job attribute | Administrator default | Owner's default |
|---|---|---|---|
| Credential | `TapisTokenFile`, `TapisCreddService`, `TapisCreddHandle` | `TAPIS_GAHP_CREDENTIAL_FILE`, `_TOKEN_FILE`, `_USE_CREDD` | `credential.json` (`htcondor-tapis login`) |
| Tenant | `TapisBaseUrl` | `TAPIS_GAHP_BASE_URL` | the credential's |
| System | `TapisExecSystemId` | `TAPIS_GAHP_EXEC_SYSTEM` | `setup.json` (`htcondor-tapis setup`) |
| App | `TapisAppId`, `TapisAppVersion` | `TAPIS_GAHP_APP_ID`, `_APP_VERSION` | `setup.json`, else `htcondor-runner-<tapis user>` |
| Staging dir | `TapisStagingDir` | `TAPIS_GAHP_STAGING_DIR` | `htcondor-jobs` (relative to the system's `rootDir`) |

System and app values may contain `{tapis_user}`, the credential's Tapis
username. So a user who has run `htcondor-tapis login` and `setup` on the
access point needs no Tapis attributes in the submit file.

| Submit ad | Tapis |
|---|---|
| `Queue` (`batch_queue`) | `execSystemLogicalQueue` |
| `BatchProject` (`batch_project`) | `--account=` scheduler option |
| `BatchRuntime` (`batch_runtime`, s) | `maxMinutes`, rounded up |
| `RequestMemory` | `memoryMB` |
| `SMPGranularity`, `HostSMPSize`, else `NodeNumber` / `HostNumber`, else `RequestCpus` | `coresPerNode` |
| `HostNumber`, else `NodeNumber` / `coresPerNode` (rounded up) | `nodeCount` |
| `GPUNumber` | `--gpus=` scheduler option |
| `BatchExtraSubmitArgs` | scheduler options, verbatim |

The gridmanager copies `RequestMemory` and `GPUNumber` but not
`RequestCpus`, so a job sets `+remote_RequestCpus`. As in the blahp,
`NodeNumber` counts cores in all (`sbatch -n`), not nodes; an HTCondor-CE
route sets it and `SMPGranularity` to a glidein's `xcount`.

## Identity, restarts and repeated submits

- **Job ids** carry what status and cancel need, since those commands carry
  only the id: `tapis/<uuid>` or `tapis/staging/<hash>`, plus
  `?base=...&file=...` (or `&credd=...&handle=...`) when the job's tenant or
  credential is not the GAHP's default.
- **Restarts.** Everything needed to finish a submitted job is in the Tapis
  job's notes, so a restarted GAHP finishes jobs an earlier one submitted.
  The state directory caches finished results and holds staging records.
  A GAHP that gets a status or submit for a record still staging, with no
  staging of its own under way, resumes it into the same directory, first
  searching for a job whose notes have the same key and directory (the
  earlier GAHP may have stopped between the Tapis submit and the record
  update).
- **Repeated submits.** The gridmanager saves its sandbox id in the schedd
  before submitting, and the submit ad's `JobDirectory` is built from it
  (pool, schedd name, job id, submit time). The job is tagged
  `htcondor-key-<hash>` with the full key in its notes. Before staging, a
  search for a live job with that tag (`tags.contains`, which Tapis maps to
  a Postgres array overlap) finds one whose full key matches, and the submit
  returns it. A staging still under way for the key is returned the same
  way, as its provisional id. The GAHP warns at startup when
  `COLLECTOR_HOST` or `GLOBAL_JOB_ID_WITH_TIME` make the key less than
  unique.

## Load on the tenant

- **Status.** The gridmanager asks about each job separately (it has no
  bulk status command for batch jobs). The GAHP answers from a cache
  (golang-gahp's `BulkStatuser`): every `TAPIS_GAHP_STATUS_CACHE_TTL` (30 s)
  one `GET /v3/jobs/search?uuid.in=...` per credential, 100 ids per query,
  answers queued, running and cancelled jobs. Finished and failed jobs go to
  the per-job path, which fetches outputs or the failure message, and so do
  provisional ids not yet submitted, which are answered locally.
- **Rate limits.** Each tenant's requests pass through golang-gahp's
  `ratelimit` transport (`TAPIS_GAHP_MAX_REQUESTS_PER_SECOND`, 5;
  `_IN_FLIGHT`, 16). A 429 or 503 with `Retry-After` holds every request to
  that tenant until then. Limits are per GAHP, which is per user per schedd.
- **Retries.** Idempotent calls retry on connection errors, 429 and 502-504;
  a 401 refreshes the token once.

## Credentials

- A Tapis access token is a JWT with no scopes: it carries the user's whole
  identity, for a few hours. Long-running use needs a refresh token, which
  needs an OAuth client. `htcondor-tapis create-client` makes one from a
  token copied from the tenant's web page, and `htcondor-tapis login` uses
  the device flow (the user approves in a browser), so no password passes
  through these tools. Logins to the clusters (TMS keys) stay inside Tapis.
- **Stores** (`tapiscred`): a file (JSON, 0600, refreshes serialized with a
  lock file), or the credd (`STORE_CRED` in OAuth mode with
  `NeedRefresh = false`, so no credmon touches it; read back with
  `CREDD_GET_TOKEN`, which returns only the caller's own). The GAHP refreshes
  either in place. A refresh does not invalidate the refresh token used, so
  GAHPs sharing a credential need no coordination.
- **Where tokens go.** A credential bundle is used only with its own
  tenant, and a bare access-token file only with the tenant its `iss`
  claim names; anything else is refused before a request is made. A job
  may name an `https` tenant (or one in `TAPIS_GAHP_ALLOWED_BASE_URLS`,
  which, when set, is the whole list). The client follows redirects only
  within the tenant's scheme and host, and job directories are made
  owner-only before inputs are uploaded.
- **Access tokens only:** `htcondor-tapis refresh --daemon
  --access-token-out F` keeps a token file fresh on another host (e.g. a
  GlideinWMS frontend); the GAHP re-reads it when it changes.
- **GlideinWMS, credentials at the CE.** A factory can't submit `batch
  tapis` (it adds SSH options and `user@host` to every `batch` resource),
  so glideins go through an HTCondor-CE. The route carries the
  `remote_Tapis*` attributes, and the account the frontend's token maps to
  holds the credential. See [docs/glideinwms.md](docs/glideinwms.md).

## htcondor-tapis

`create-client`, `login`, `show`, `refresh`, `revoke` manage the credential
(`--credd` and `--credd-handle` select the credd). `setup` copies a public
system (host, scheduler, queues) into one owned by the user with a `ZIP`
runtime and `TMS_KEYS` login, creates the SSH credential through TACC's key
service, registers the runner app (built into the command), records them in
`setup.json`, and prints a submit file. `verify` checks all of that and the
HTCondor configuration without changing anything. `test` starts
`tapis_gahp` itself, submits a small job over the GAHP protocol, and reports
each step until the outputs are back.

## Tapis behavior that shapes the design

- A BATCH job that exits non-zero ends `FAILED` (`SCHEDULER_TERMINATED`);
  the always-exit-0 wrapper keeps that for "could not run".
- Job submit rejects unknown JSON fields, and `appArgs` reject `& > < | ;`
  and backquotes, so the job's arguments live in the wrapper.
- File listings cap `limit` at 1000; the client pages.
- Cancelling a terminal job returns 409; the client treats it as success.
- New TMS keys are verified with the system's `defaultAuthnMethod`, so a
  system needs `TMS_KEYS` for them to stick.
- The Files API does not evaluate `HOST_EVAL($SCRATCH)`, so staging paths
  are relative to `rootDir`, which `setup` sets to the user's scratch.

## Testing

Real Tapis needs Kubernetes and about 40 containers, so CI runs against
**minitapis**, a mock written from the Tapis Java source and OpenAPI specs
that reproduces its quirks (status codes, envelopes, JSON-in-string fields,
ZIP-runtime execution, search operators, TMS credential checks).

| Layer | What it proves |
|---|---|
| golang-gahp | Wire format against the real blahpd; the real gridmanager reading hostile strings; status cache, rate limiter, submit-key contract. |
| `internal/jobspec` | Ad parsing; the wrapper runs with hostile quoting. |
| `internal/setup` | `setup` and `verify` against a host that needs credentials, including the `PKI_KEYS` failure. |
| `backend` vs minitapis | Submit, status, outputs, cancel, holds, restarts from notes, two tenants, bulk status request counts, a 429 pausing one tenant, repeated submits; background staging (idle then complete, restarts mid-upload and mid-submit, cancel, failures, a lost record). |
| `test/condor` | A real mini pool (golang-htcondor's harness) running the built GAHP: credd and file credentials, a factory-style GAHP with credd handles, the submit file `setup` prints on a pool with only `TAPIS_GAHP` set, `htcondor-tapis test`. |
| `test/e2e` | Stock HTCondor (`htcondor/mini`) in Docker: arguments, directories, holds, `condor_rm`, the GAHP killed mid-job, 20 concurrent jobs. |
| `test/glideinwms` | GlideinWMS 3.10 and HTCondor-CE from OSG 24 in Docker: a user job makes the frontend ask for a glidein, the factory submits it to the CE with a SciToken, the CE's route sends it through `tapis_gahp` to minitapis, and the glidein joins the pool and runs the job. Checks the Tapis job's nodes, cores, memory, time and queue. Opt-in (`make e2e-glideinwms`). |
| `test/live` | One real job at a real tenant (Stampede3); opt-in, costs allocation. |

## Not done

- Hold and release do not map to Tapis pause and resume.
- A held job that is released leaves its old remote directory behind.
- A job without `batch_runtime` gets the app's or Tapis's default run time.
- A signal-killed job reports `ExitCode` 128+N rather than `ExitBySignal`.
- Output is not streamed while the job runs.
- Would need HTCondor changes: a first-class `tapis` grid type
  (`grid_resource = tapis <tenant> <system>`); gridmanager use of a bulk
  status command for batch jobs; passing `request_cpus` to batch GAHPs.
