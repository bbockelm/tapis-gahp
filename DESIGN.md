# tapis-gahp design

`tapis_gahp` lets HTCondor run jobs on HPC systems through a
[Tapis v3](https://tapis.readthedocs.io) tenant. It is a GAHP: a helper process
the gridmanager starts and drives over stdin/stdout.

The goal for the first version is a drop-in replacement: it speaks the blahp
protocol, so a stock HTCondor runs it with configuration only, no code changes.

## Choosing the protocol

HTCondor's gridmanager has a client for each GAHP dialect it knows: blahp
(`batch`), ARC REST (`arc`), EC2, GCE, Azure and the Condor-C GAHP. For Tapis
the blahp dialect is the right one:

- **Its model matches Tapis.** It submits a described job to a batch system,
  polls status by job id, and cancels. Tapis Jobs is a REST facade over Slurm.
- **No C++ change is needed to select it.**
  `INFNBatchJob::INFNBatchJob` reads `<batch-type>_GAHP` before `BATCH_GAHP`,
  so `grid_resource = batch tapis` with `TAPIS_GAHP = /path/to/tapis_gahp`
  routes only Tapis jobs to this binary. Other batch types keep using the
  blahp.
- **It carries per-job extensions with no C++ change.** `buildSubmitAd`
  copies every `REMOTE_<attr>` job attribute into the submit ad as `<attr>`.
  For example, `+remote_TapisExecSystemId = "frontera"` reaches the GAHP as
  `TapisExecSystemId`.
- **HTCondor-CE uses the same path.** A CE route with
  `GridResource = "batch tapis"` should send CE jobs to Tapis. This is not yet
  tested.
- **The ARC dialect does not fit.** ARC's client in the gridmanager is tied to
  ARC's own REST resource model and delegation. The GCE, EC2 and Azure
  dialects manage VMs.

### Local mode, not remote

With a local batch GAHP the gridmanager does no file transfer. It hands the
GAHP the job's `Iwd`, `Cmd`, `TransferInput`, `TransferOutput`, `Out` and
`Err`, and treats `JobStatus = 4` from `BLAH_JOB_STATUS` as "finished, outputs
in place" (`GM_TRANSFER_OUTPUT` skips straight to `GM_DONE_SAVE`). Remote mode
(`batch tapis user@host`) would add `remote_gahp` over ssh and the FT-GAHP,
and Tapis already does that work.

So `tapis_gahp` owns file transfer in both directions:

- **Stage-in** happens in `BLAH_JOB_SUBMIT`. The GAHP uploads the inputs
  through the Tapis Files API.
- **Stage-out** happens in `BLAH_JOB_STATUS`. Once Tapis reports `FINISHED`,
  the GAHP downloads the outputs, and only then reports status 4.

## Architecture

```
schedd -> gridmanager --(blahp GAHP protocol on stdin/stdout)--> tapis_gahp --(HTTPS)--> Tapis tenant --> Slurm
                                                                     |
                                                          golang-gahp/blah (protocol)
                                                          tapis-gahp/backend (Tapis logic)
```

| Repository / package | Role |
|---|---|
| `golang-gahp/wire` | GAHP escaping and line parsing, matching `escapeGahpString` and `read_argv`. |
| `golang-gahp/server` | Generic GAHP server: greeting, `COMMANDS`, `VERSION`, `QUIT`, `RESULTS`, `ASYNC_MODE_*`, the `R` notification, a concurrency limit. |
| `golang-gahp/client` | GAHP client used in tests, and usable by future Go consumers. |
| `golang-gahp/blah` | The blahp dialect: `Backend` interface, exact result-line shapes, job-ad helpers (V1/V2 args and env, remaps). |
| `tapis-gahp/tapis` | Tapis v3 REST client: tokens, systems, apps, files, jobs. |
| `tapis-gahp/internal/jobspec` | Submit ad -> normalized job; renders the job wrapper script. |
| `tapis-gahp/backend` | `blah.Backend` on Tapis: stage-in, submit, status mapping, stage-out. |
| `tapis-gahp/cmd/tapis_gahp` | The binary; configuration. |
| `tapis-gahp/minitapis` | Mock Tapis for CI (see "Testing"). |

### How a job runs

1. **Submit (`BLAH_JOB_SUBMIT`).**
   - Parse the ad. Pick the exec system and app: configuration first, then any
     per-job `REMOTE_Tapis*` override.
   - Create `<TAPIS_GAHP_STAGING_DIR>/<JobDirectory>-<random>` on the exec
     system. `JobDirectory` is the gridmanager's per-job sandbox name. The
     random suffix keeps a resubmission after hold and release out of the old
     directory.
   - Upload the executable, stdin and `TransferInput` files and directories.
     URL inputs become Tapis `fileInputs`, and Tapis fetches them itself.
   - Upload `.htcondor_job.sh`, a generated wrapper script.
   - `POST /v3/jobs/submit` with:
     - exec, input and output dirs all set to that directory, and
       `archiveMode = NEVER`;
     - `appArgs = [.htcondor_job.sh]`;
     - resources mapped from the ad;
     - a `notes.htcondor` record of the system, directory, `Iwd` and output
       list.
   - Return the job id `tapis/<uuid>`.
   - The whole submit, stage-in included, has a deadline
     (`TAPIS_GAHP_SUBMIT_TIMEOUT`, 240 s), shorter than the gridmanager's
     `GRIDMANAGER_GAHP_CALL_TIMEOUT` (300 s). After that the gridmanager
     forgets the request, and a Tapis job submitted afterwards would run
     untracked. Large inputs should be given as URLs, which Tapis fetches.
2. **The wrapper.** It sets the job's environment and runs the executable with
   its arguments, using stdin/stdout/stderr redirection. It writes the exit
   code to `.htcondor_exit_status` and **always exits 0**. As a result:
   - Tapis's own verdict, `FAILED` with `JOB_REMOTE_OUTCOME_ERROR`, means only
     "could not run".
   - The job's real exit code reaches HTCondor exactly. Tapis's
     `remoteResultInfo` is Slurm's `exit:signal` for batch jobs and is not
     needed.
3. **Status (`BLAH_JOB_STATUS`).** `GET /v3/jobs/{uuid}` is mapped onto
   HTCondor states:

   | Tapis | HTCondor `JobStatus` |
   |---|---|
   | PENDING, PROCESSING_INPUTS, STAGING_*, SUBMITTING_JOB, QUEUED, BLOCKED | 1 Idle |
   | RUNNING, ARCHIVING | 2 Running |
   | PAUSED | 1 Idle (a hold would make the gridmanager cancel a job that can resume) |
   | FAILED | 5 Held, with Tapis's `lastMessage` as `HoldReason` |
   | CANCELLED | 3 Removed (the gridmanager holds: "removed from batch queue manually") |
   | FINISHED | stage-out, then 4 Completed with `ExitCode` |

   On `FINISHED`:
   - Read `.htcondor_exit_status`.
   - Download `Out`, `Err` and `TransferOutput` (honoring
     `TransferOutputRemaps`) to the AP. Each file is written to a temp file
     and renamed into place.
   - Record the final status ad under `TAPIS_GAHP_STATE_DIR`, so repeated
     polls do not re-fetch.
   - Delete the remote directory (`TAPIS_GAHP_CLEANUP`).

   Stage-out runs once per job, detached from the request. A poll that
   arrives while a long transfer is still running reports 2 Running. A
   failed attempt is returned as an error to the poll that finds it, so the
   gridmanager counts it (and holds the job after
   `BATCH_GAHP_CHECK_STATUS_ATTEMPTS`); the next poll retries.

   A missing `transfer_output_files` entry, or a missing exit-status file,
   reports 5 Held with a reason.
4. **Cancel (`BLAH_JOB_CANCEL`).** `POST /v3/jobs/{uuid}/cancel`. A job that
   is already terminal, or unknown to Tapis, counts as success. Once the job
   is terminal, its remote directory is deleted. This also covers jobs held
   for missing outputs and then removed.
5. **Ping (`BLAH_PING`).** `GET /v3/systems/{exec system}`, which must be
   enabled.

### Restart safety

`BLAH_JOB_STATUS` carries only the job id, so everything needed to finish a
job lives in the Tapis job's `notes`:

- the exec system;
- the job directory;
- the AP-side `Iwd`;
- the list of outputs.

A restarted GAHP can therefore finish jobs submitted by an earlier one. The
local state directory only caches completed results.

### Configuration

Each knob is resolved in this order: a flag (`--base-url`), then an
environment variable of the knob's name, then the HTCondor config (read with
golang-htcondor's `config` package, subsystem `TAPIS_GAHP`).

| Knob | Meaning |
|---|---|
| `TAPIS_GAHP_BASE_URL` | Tenant URL, e.g. `https://tacc.tapis.io` |
| `TAPIS_GAHP_CREDENTIAL_FILE` | An `htcondor-tapis` credential bundle; the GAHP refreshes it |
| `TAPIS_GAHP_TOKEN_FILE` | JWT file, re-read when it changes (e.g. kept fresh by `htcondor-tapis refresh --daemon`); a bundle here is also accepted |
| `TAPIS_GAHP_USE_CREDD` | Read each user's bundle from the credd (stored by `htcondor-tapis login --credd`) and refresh it there. Needs `TAPIS_GAHP_BASE_URL`; excludes the file and password knobs. |
| `TAPIS_GAHP_CREDD_SERVICE` | credd service name of the bundle (default `tapisgahp`) |
| `TAPIS_GAHP_USERNAME`, `TAPIS_GAHP_PASSWORD_FILE` | Password grant instead; renewed before the 4h expiry |
| `TAPIS_GAHP_EXEC_SYSTEM` | Default exec system |
| `TAPIS_GAHP_APP_ID`, `TAPIS_GAHP_APP_VERSION` | The runner app (`internal/runnerapp`, registered by `htcondor-tapis setup`) |
| `TAPIS_GAHP_STAGING_DIR` | Job dirs on the exec system, relative to its rootDir (default `htcondor-jobs`) |
| `TAPIS_GAHP_STATE_DIR` | Local completion cache (default `~/.tapis_gahp`) |
| `TAPIS_GAHP_CLEANUP` | Delete remote job dirs after stage-out (default true) |
| `TAPIS_GAHP_MAX_TRANSFERS` | Concurrent transfers (default 8) |
| `TAPIS_GAHP_SUBMIT_TIMEOUT` | Seconds a submit, stage-in included, may take (default 240). Keep it below `GRIDMANAGER_GAHP_CALL_TIMEOUT`. |
| `TAPIS_GAHP_LOG`, `TAPIS_GAHP_DEBUG` | Logging. Without a log file, only warnings go to stderr, which the gridmanager copies into its log. |

The gridmanager runs the GAHP as the job owner, one GAHP per owner, so
`$ENV(HOME)` in a token-file path gives per-user Tapis credentials.

### Submit-ad mapping

| Submit ad (from the job) | Tapis |
|---|---|
| `RequestMemory` | `memoryMB` |
| `NodeNumber` / `HostNumber` | `nodeCount` |
| `SMPGranularity` / `HostSMPSize` | `coresPerNode` |
| `BatchRuntime` (s) | `maxMinutes` (rounded up) |
| `Queue` (`batch_queue`) | `execSystemLogicalQueue` |
| `BatchProject` (`batch_project`) | `schedulerOptions: --account=<project>` |
| `GPUNumber` (`request_gpus`) | `schedulerOptions: --gpus=<n>` |
| `BatchExtraSubmitArgs` | `schedulerOptions` verbatim |
| `TapisExecSystemId`, `TapisAppId`, `TapisAppVersion`, `TapisBaseUrl`, `TapisStagingDir` (`+remote_Tapis...`) | per-job overrides |
| `TapisTokenFile` (`+remote_TapisTokenFile`) | the job's own credential (bundle or bare token) |
| `TapisCreddHandle`, `TapisCreddService` | the job's own credential, kept in the credd (e.g. one per GlideinWMS frontend) |

## Credentials

### Tapis identity model (from the authenticator and tokens-service source)

- Every call carries `X-Tapis-Token`, an RS256 JWT. It has no scopes and no
  audience, so it carries the user's whole Tapis identity.
- Cluster logins (e.g. TMS keys) are registered with the Systems service and
  never leave Tapis. The JWT is the only thing to delegate.
- Refresh tokens are issued only to grants that present an OAuth client (id
  and key). Refreshing needs the same client, and each refresh issues a new
  refresh token.
- The device-code grant always yields a refresh token, because Tapis looks up
  the client key itself.
- `/v3/oauth2/tokens/oidc` returns a standard OAuth2 response but drops the
  refresh token. The regular endpoint wraps everything in the Tapis envelope.
  So neither works with generic OAuth2 clients such as HTCondor's OAuth
  credmon.
- Service delegation tokens and `X-Tapis-User` impersonation are reserved for
  Tapis's own services.

### What exists

| Piece | Purpose |
|---|---|
| `tapiscred` package | A credential bundle (`{base_url, client_id, client_key, refresh_token, access_token, expiries}`); password and device-code login; a `Store` interface (`FileStore`: JSON, 0600, refreshes serialized with a lock file; `tapiscred/credd`: the HTCondor credd); a refreshing token source |
| `htcondor-tapis` CLI | `create-client`, `login`, `setup` (system, TMS SSH credential, runner app), `app register`, `refresh [--access-token-out F] [--format raw\|credmon] [--daemon]`, `show`, `revoke`; `--credd` selects the credd instead of a file. Runs anywhere, e.g. a GlideinWMS frontend keeping an access token fresh at a known path. |
| credd credential | `TAPIS_GAHP_USE_CREDD = true`: the GAHP reads the job owner's bundle from the credd, refreshes it in memory, and writes it back. See below. |
| GAHP-wide credential | `TAPIS_GAHP_CREDENTIAL_FILE` (a bundle; the GAHP refreshes it) or `TAPIS_GAHP_TOKEN_FILE` (a bare token, re-read on change; a bundle there also works) |
| Per-job credential | `+remote_TapisTokenFile = "/abs/path"` (a bundle or a bare token) or `+remote_TapisCreddHandle` (a credd credential). Status and cancel carry only the job id, so the id carries the job's context: `tapis/<uuid>?base=<tenant>&file=<path>` or `...&credd=<service>&handle=<h>`; a job on the GAHP's own tenant and credential keeps `tapis/<uuid>`. Ids from before this (`tapis/<uuid>` with a `<state>/<uuid>.cred` record) still work. With no GAHP-wide credential, every job must bring one, and `BLAH_PING` succeeds without checking. |

### Delegation patterns

- **GlideinWMS, credentials at the factory.** The factory operator stores
  each frontend identity's credential in the factory's credd under a handle
  (`htcondor-tapis login --credd --credd-handle <h>`), and the entry sets
  `+remote_TapisCreddHandle` (see docs/admin.md, "GlideinWMS factories").
- **GlideinWMS, credentials at the frontend.** The frontend runs
  `htcondor-tapis refresh --daemon --access-token-out F` and ships `F` (a
  4 h access token) to the factory, which sets `+remote_TapisTokenFile` to
  where it stored the file. The refresh token and client key never leave
  the frontend.
- **A user at an AP (e.g. IceCube).** The user runs `htcondor-tapis login
  --credd` once (with `TAPIS_GAHP_USE_CREDD = true`), or keeps a bundle file
  (`TAPIS_GAHP_CREDENTIAL_FILE = $ENV(HOME)/.tapis/credential.json`, or a
  per-job `+remote_TapisTokenFile`). Either way the GAHP maintains the
  bundle itself.

### credd mode

The bundle lives in the credd, so no refresh token sits on disk owned by the
user.

- `htcondor-tapis login --credd` sends the bundle to the local credd with
  `STORE_CRED` (OAuth mode, service `tapisgahp`, `NeedRefresh = false`). The
  credd writes it as `SEC_CREDENTIAL_DIRECTORY_OAUTH/<user>/tapisgahp.use`:
  root-owned, mode 0600, compact JSON. With `NeedRefresh = false` no
  credmon touches it, and no credmon is needed.
- The GAHP runs as the job owner. It reads the bundle with
  `CREDD_GET_TOKEN`, which returns only the authenticated caller's own
  credentials over an encrypted connection. It refreshes in memory and
  writes the result back with `STORE_CRED`.
- Several GAHPs (one per schedd) may refresh the same bundle at once. There
  is no lock; the last write wins. A Tapis refresh does not invalidate the
  refresh token it was made with, so every copy keeps working.
- A missing bundle does not fail `BLAH_PING` (that would leave jobs idle
  with no reason). It fails the submit, so the job is held with "no Tapis
  credential in the credd (service tapisgahp); store one with `htcondor-tapis
  login --credd`". The user stores one and releases the job.
- The schedd marks a user's OAuth credentials for removal once the user has
  had no jobs for `ABSENT_OWNER_LIFETIME` (5 min), and the credd deletes them
  `SEC_CREDENTIAL_SWEEP_DELAY` (1 h) later. A user who has been idle that
  long must log in again. Raise `SEC_CREDENTIAL_SWEEP_DELAY` to keep
  credentials longer.
- The shadow sends a job only the services named in its
  `use_oauth_services`, so the bundle never reaches an execute node unless a
  job names `tapisgahp`.

Further options, not built: a gridmanager change that hands any credd
service's `.use` file to grid jobs, as it does for X.509 proxies; and an
OAuth-credmon change to unwrap the Tapis token envelope, so the credmon's
web login could serve Tapis directly.

## Load and repeated submits

- **Bulk status.** The backend implements golang-gahp's `BulkStatuser`, so
  BLAH_JOB_STATUS is answered from a cache. Every `TAPIS_GAHP_STATUS_CACHE_TTL`
  (30s) one refresh groups the polled jobs by credential and asks
  `GET /v3/jobs/search?uuid.in=...` (100 per query). Queued, running and
  cancelled jobs are answered from it; FINISHED and FAILED jobs are left out
  and go to the per-job `Status`, which fetches outputs or reads the failure
  message. A failed search leaves its jobs to per-job status.
- **Rate limits.** Each tenant's requests go through golang-gahp's
  `ratelimit` transport: `TAPIS_GAHP_MAX_REQUESTS_PER_SECOND` (5) and
  `TAPIS_GAHP_MAX_REQUESTS_IN_FLIGHT` (16), and a 429/503 `Retry-After`
  holds that tenant's requests. Token refreshes are not limited.
- **Repeated submits.** `blah.SubmitKey` is the gridmanager's
  `JobDirectory` (pool, schedd, job, submit time; saved in the schedd before
  the submit). The job is tagged `htcondor-key-<hash>` and the full key is
  in its notes; before staging, `GET /v3/jobs/search?tags.contains=...&status.nin=FINISHED,CANCELLED,FAILED`
  finds a live job, adopted only when the full key matches. (`tags` is a
  text array; Tapis maps `contains`/`in` on it to Postgres `&&`.)

## Testing

Real Tapis cannot run in CI. Its only supported install targets Kubernetes
and runs about 40 containers: roughly 8 Postgres instances, 3 RabbitMQ
brokers, Vault, and wildcard DNS with TLS. The "docker compose" mode has been
"beta, partial" since deployer 1.3.7. So the CI target is **minitapis**, a Go
mock of the Tapis endpoints the GAHP uses. It is written from the Tapis source
and OpenAPI specs, and reproduces their quirks:

- 200 (not 201) on token and submit;
- 404-with-`"status":"success"` for missing jobs;
- plain-text 401 bodies;
- JSON-in-string job fields;
- 409 when cancelling a terminal job;
- ZIP-runtime execution with `tapisjob_app.sh`.

| Layer | What it proves |
|---|---|
| `golang-gahp/blah` `TestTranscript` | Byte-exact blahp wire output: `\r\n` endings, `S`/`E`/`F` replies, `R` notification, the result-line shapes the gridmanager ASSERTs on. |
| `golang-gahp/test` (blahpd and gridmanager) | The protocol compared with the real blahpd, and the real gridmanager reading hostile strings. |
| `golang-gahp` client/server tests | Concurrency, RESULTS batching, sync and async modes, threads limit. |
| `internal/jobspec` tests | Ad parsing; the generated wrapper actually runs with hostile quoting. |
| backend vs minitapis (Go) | Submit, status, stage-out, cancel, holds, restart from notes. |
| `test/condor` (Go, CI) | A real mini pool started with golang-htcondor's test harness (master, collector, schedd, credd), the gridmanager running the built `tapis_gahp`, minitapis in-process. credd mode: hold with instructions, `htcondor-tapis login --credd`, release, the GAHP refreshing a revoked token and writing it back, no secret on disk outside the credd's directory, `revoke --credd`. File mode: the GAHP refreshing the bundle file. Skips without HTCondor. |
| `test/e2e` (docker compose, CI) | **Stock HTCondor 25.13.2 (`htcondor/mini`)**: schedd -> gridmanager -> `tapis_gahp` -> minitapis, with condor_submit / condor_rm and the job log and history checked. minitapis runs in its own container, so all data moves through the Files API. |
| `internal/setup` tests (Go) | `setup` against a minitapis host that needs credentials: copies a public system, creates the TMS credential, registers the app, changes nothing the second time; refuses an unsuitable system; explains the PKI_KEYS credential failure; `verify` before, after, and with the app archive deleted. |
| `test/live` (Go, opt-in) | One real job through a mini pool and a real tenant (first run: Stampede3 `skx-dev`, 2026-12-01). Runs only with `TAPIS_LIVE_*` set; costs allocation. |

## Status

| Feature | State |
|---|---|
| GAHP wire format, server, client (golang-gahp) | Done, tested |
| blahp dialect: SUBMIT, STATUS, CANCEL, PING; HOLD/RESUME/REFRESH_PROXY hooks | Done (Tapis backend implements the first four) |
| Job-ad helpers: V1/V2 args and env, remaps, lists | Done, tested |
| Tapis REST client: tokens (file, password grant), systems, apps, files (paged listing), jobs (including search) | Done; run against TACC (tacc.tapis.io, Stampede3) |
| Stage-in: executable, stdin, files, directories (`dir/` = contents), URLs via Tapis `fileInputs` | Done |
| Wrapper: args, env, stdin/out/err redirection, exit code capture | Done, tested |
| Stage-out: Out/Err, TransferOutput, remaps, directories; atomic writes; umask-respecting modes | Done |
| `transfer_output_files` undefined -> all new top-level files (inputs and GAHP/Tapis files excluded) | Done |
| Retries: idempotent Tapis calls (GET, DELETE, mkdir, upload, download, cancel) on connection errors, 429, 502-504; a 401 refreshes the token once | Done |
| Error text capped at 1023 bytes on result lines, on a UTF-8 boundary (the gridmanager keeps 1023 bytes of a submit error as HoldReason) | Done (golang-gahp) |
| Environment names that are not shell identifiers (e.g. `BASH_FUNC_module%%`) passed through `env(1)` | Done |
| Status mapping, holds for FAILED/PAUSED/missing outputs | Done |
| Restart safety via job notes; local completion cache | Done |
| Remote cleanup after stage-out | Done |
| minitapis mock + Docker image (`deploy/minitapis/Dockerfile`) | Done |
| Backend integration tests against minitapis (`backend/integration_test.go`) | Done: lifecycle, restart from notes, holds, cancel, injected 502s, 25 concurrent jobs |
| End-to-end with stock HTCondor 25.13.2 (`make e2e`) | Done, passing: basic job, dirs, missing-output hold, condor_rm -> Tapis CANCELLED, GAHP killed mid-job and recovered, 20 concurrent jobs |
| GitHub Actions CI | Both repos; tapis-gahp installs HTCondor to run `test/condor` |
| Real TACC submission | Done: a job on Stampede3 `skx-dev` (Slurm 3783070), outputs back; `test/live` repeats it |
| `htcondor-tapis setup` (system copied from a public one with ZIP + TMS_KEYS, TMS SSH credential, runner app) and `verify` | Done, tested against minitapis (including the PKI_KEYS credential failure seen at TACC); setup's steps were first done by hand at TACC |
| `request_cpus` | `+remote_RequestCpus` (or `RequestCpus` in CERequirements) becomes cores per node; the gridmanager does not pass request_cpus |
| Packaging | RPM and DEB (amd64, arm64) and a minitapis image on each `v*` tag |
| Hold/release mapping to Tapis PAUSE/resume | Not done |
| Cleanup of remote dirs for removed (cancelled) jobs | Done |
| Cleanup of remote dirs for held jobs that are later released (resubmitted) | Not done |
| Large inputs staged within the submit deadline | Partial. Inputs that take longer than `TAPIS_GAHP_SUBMIT_TIMEOUT` fail the submit; asynchronous stage-in (return the id first, stage from status) would lift this. |
| `maxMinutes` when the job sets no `batch_runtime` | Falls back to the app (60) or Tapis (10) default; consider a configurable default |
| Per-job credentials (`+remote_TapisTokenFile`) | Done, tested (including GAHP restart) |
| `tapiscred` + `htcondor-tapis` CLI: login (password, device), refresh, revoke; GAHP-maintained bundles | Done, tested against minitapis; login and refresh verified on tacc.tapis.io |
| Credentials in the credd (`TAPIS_GAHP_USE_CREDD`, `htcondor-tapis --credd`) | Done, tested with a real credd (`test/condor`) |
| Per-job tenant, credential (file or credd handle) and staging dir; GAHP with no tenant of its own (GlideinWMS factory) | Done, tested (two tenants and a restart with no local record; a factory-style pool with credd handles) |
| Bulk status (one search per credential), per-tenant rate limits with Retry-After, idempotent submit by `JobDirectory` | Done, tested against minitapis (request counts, a 429 pausing one tenant only, golang-gahp's `blahtest.SubmitIsIdempotent`); not yet run against TACC |
| `x509UserProxy` / `BLAH_JOB_REFRESH_PROXY` | Not applicable to Tapis; not advertised |
| Signals: ExitBySignal from a signal-killed job | Partial. The wrapper reports the shell's 128+N as ExitCode. |
| Streaming stdout/stderr while running | Not done |
| Staging under `$SCRATCH` | The staging dir is relative to the system's `rootDir`; `setup` sets `rootDir` to the user's scratch, since the Files API does not evaluate `HOST_EVAL` |

## Tapis behavior learned from its source

The mock's author checked these against the Tapis Java source. They matter
for a real tenant:

- **A BATCH job that exits nonzero ends `FAILED`.** Its condition is
  `SCHEDULER_TERMINATED`, not `JOB_REMOTE_OUTCOME_ERROR`. The wrapper's
  always-exit-0 design sidesteps this.
- **Job submit rejects unknown JSON fields** (`additionalProperties: false`).
  The client sends only documented fields.
- **`appArgs` reject `& > < | ;` and backquotes.** The GAHP sends one plain
  file name and puts the job's real arguments in the wrapper.
- **Files listing caps `limit` at 1000.** The client pages with `offset`.
  minitapis caught this.
- **Cancelling a terminal job returns 409.** The client treats it as success.
- **The default `archiveSystemDir` on the exec system is the output dir**, so
  outputs are archived in place. The GAHP sets `archiveMode = NEVER` anyway.

## Possible HTCondor-side extensions (need C++)

- **A `tapis` grid type.** It would allow first-class `grid_resource = tapis
  <tenant> <system>` and per-resource config. Today the GAHP gets only the
  batch type, so tenant and system come from config or `+remote_` attributes.
- **Use `BLAH_JOB_STATUS_ALL`/`_SELECT` for batch jobs.** The gridmanager would
  poll all jobs in one call, which maps onto `POST /v3/jobs/search`.
- **Pass OAuth tokens from the credd to the GAHP.** This would give per-job
  Tapis identity.
