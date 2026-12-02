# minitapis

A small mock of the Tapis v3 REST API, used as the CI backend for the Tapis GAHP. A real Tapis
deployment needs Kubernetes and about 40 containers. minitapis is one Go binary (or an
`http.Handler`) that implements the parts of the Authenticator, Systems, Apps, Files and Jobs
services a job-submission client uses. Where it can, it reproduces what the real services put on
the wire, including their quirks.

It was written from the Tapis service sources (tapis-jobs 26Q4.0, tapis-shared-java, tapis-files,
tapis-apps, tapis-systems, authenticator), not from any client.

## Running it

### Binary

```sh
go run ./cmd/minitapis -config seed.yaml -data /tmp/minitapis -listen :8080
```

| Flag | Environment | Default | Meaning |
|---|---|---|---|
| `-listen` | `MINITAPIS_LISTEN` | `:8080` | listen address |
| `-config` | `MINITAPIS_CONFIG` | none | seed config (JSON or YAML) |
| `-data` | `MINITAPIS_DATA` | `./minitapis-data` | data directory (simulated host filesystems) |
| `-tenant` | `MINITAPIS_TENANT` | the seed's `tenant`, else `dev` | tenant id |
| `-users` | `MINITAPIS_USERS` | none | extra users, `alice:pw,bob:pw` |
| `-secret` | `MINITAPIS_SECRET` | random | HMAC secret that signs tokens |
| `-token-ttl` | `MINITAPIS_TOKEN_TTL` | `4h` | tenant `default_access_token_ttl` |
| `-refresh-ttl` | `MINITAPIS_REFRESH_TTL` | `8760h` | tenant `default_refresh_token_ttl` |
| `-grant-types` | `MINITAPIS_GRANT_TYPES` | the authenticator's | tenant `allowable_grant_types`, comma separated |
| `-clients` | `MINITAPIS_CLIENTS` | none | OAuth2 clients, `owner:client_id:client_key,...` |
| `-device-code-ttl` | `MINITAPIS_DEVICE_CODE_TTL` | `10m` | how long a device code can be entered |
| `-authorize-user` | `MINITAPIS_AUTHORIZE_USER` | none | approve every `/v3/oauth2/authorize` request as this user |
| `-step-delay` | `MINITAPIS_STEP_DELAY` | `200ms` | pause before each job status transition |
| `-minute` | `MINITAPIS_MINUTE` | `1m` | length of one `maxMinutes` minute |
| `-log-level` | `MINITAPIS_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `-log-format` | `MINITAPIS_LOG_FORMAT` | `text` | `text` or `json` (log/slog, to stderr) |

A flag takes precedence over its environment variable. `-token-ttl`, `-refresh-ttl` and
`-grant-types` override the seed's `tenantConfig` only when given explicitly (as a flag or an
environment variable).

### Docker

Build from the repository root:

```sh
docker build -f deploy/minitapis/Dockerfile -t minitapis .
docker run --rm -p 8080:8080 \
    -v $PWD/seed.yaml:/etc/minitapis/seed.yaml:ro \
    -e MINITAPIS_CONFIG=/etc/minitapis/seed.yaml minitapis
```

The image is Debian slim and includes bash, unzip, tar, gzip and tini, because jobs are shell
scripts unpacked from archives. It runs as uid 1000 with its data under `/var/lib/minitapis`, and
its health check calls `GET /v3/jobs/healthcheck`.

### In Go tests

```go
srv, _ := minitapis.New(minitapis.Config{
    DataDir:        t.TempDir(),
    Users:          map[string]string{"alice": "pw"},
    StepDelay:      5 * time.Millisecond,
    MinuteDuration: 200 * time.Millisecond, // maxMinutes: 1 => 200ms
})
hs := httptest.NewServer(srv)
defer func() { hs.Close(); srv.Close() }()
seed, _ := minitapis.ParseSeed(seedYAML)
_ = srv.ApplySeed(seed)
```

The `Server` also has test helpers:

| Helper | What it does |
|---|---|
| `IssueToken(user)`, `IssueTokenTTL(user, ttl)` | mint a token without the password grant (a negative TTL gives an expired token) |
| `RevokeToken(tok)` | make an access or refresh token invalid |
| `AddClient(OAuthClient{Owner, ClientID, ClientKey, CallbackURL, ...})`, `GetClient(id)` | register or look up an OAuth2 client; empty id or key are generated |
| `ApproveDeviceCode(userCode, username, ttlDays)` | enter and approve a device login as `username`; `ttlDays <= 0` keeps 30 days |
| `DenyDeviceCode(userCode)` | refuse a device login (a minitapis stand-in, see below) |
| `TenantConfig()`, `SetTenantConfig(tc)` | read or change grant types and token TTLs at run time |
| `CreateSystemJSON`, `CreateAppJSON`, `PutFile`, `DeleteFile`, `BuildZip`, `AddUser` | seed or change state directly |
| `SubmitJobJSON(user, body)`, `GetJob(uuid)` | submit and inspect jobs without HTTP |
| `SystemRoot(id)`, `HostPath(host, path)`, `DataDir()` | find the real files behind a system or host path |
| `InjectFault(Fault{PathPrefix, Method, Count, Status, Body, Delay, Header})`, `ClearFaults()` | the next `Count` matching requests get `Status`, with the given `Body` or a Java-style error envelope, and `Header` (e.g. `Retry-After` on a 429) |
| `BlockJob(uuid, d)` | at the job's next state transition (or right away while it is RUNNING), move it to `BLOCKED` for `d`, then resume the status it was in |

`Config.Now` replaces the clock for token, device-code and authorization-code issue and expiry, so a
test can expire tokens by moving its clock forward. `Config.TokenTTL`, `RefreshTTL`,
`AllowableGrantTypes`, `DeviceCodeTTL`, `DeviceTokenTTL`, `AuthorizationCodeTTL` and `AuthorizeUser`
set the OAuth2 behavior below.

`Config.RequireCredentials` makes the Files API refuse a system (`401 SSH_POOL_MISSING_CREDENTIALS`)
until the user has a credential for it. `POST /v3/systems/credential/{id}/user/{user}?createTmsKeys=true`
creates one, as `CredUtils.createCredentialForUser` does: the system must be `LINUX` with
`effectiveUserId: ${apiUserId}`, and the new keys are checked with the system's
`defaultAuthnMethod`, so only a `TMS_KEYS` system keeps them (a `PKI_KEYS` one gets
`SYSAPI_CRED_VALID_FAIL`, as at TACC). Only `createTmsKeys=true` credentials are supported.
`Config.NoAccount` lists users (`user`, or `user@host`) with no account on a host, whose TMS keys
cannot be made there.

## Seed config

The seed config can be JSON or YAML. A document that starts with `{` is read as JSON; anything else
is read as YAML. YAML support is a subset that needs no extra dependencies: block maps and lists,
quoted and plain scalars, `|` and `|-` blocks, flow `[...]` and `{...}`, and comments. Anchors,
tags and `>` folded blocks are not supported.

```yaml
tenant: dev                      # optional
users:                           # password-grant credentials
  testuser: testpass
systems:                         # ReqPostSystem bodies, as for POST /v3/systems
  - id: hpc
    systemType: LINUX
    host: hpc                    # systems with the same host share a filesystem
    defaultAuthnMethod: PKI_KEYS
    rootDir: /
    canExec: true
    jobWorkingDir: workdir       # relative to rootDir; HOST_EVAL($VAR) allowed
    jobRuntimes: [{runtimeType: ZIP}]
    canRunBatch: true
    batchScheduler: SLURM
    batchLogicalQueues: [{name: normal, hpcQueueName: debug, maxMinutes: 60}]
  - id: storage
    systemType: LINUX
    host: storage
    defaultAuthnMethod: PKI_KEYS
    rootDir: /data
    canExec: false
apps:                            # ReqPostApp bodies, as for POST /v3/apps
  - id: runner
    version: "1.0"
    runtime: ZIP
    jobType: BATCH
    containerImage: tapis://storage/apps/runner.zip
    jobAttributes:
      execSystemId: hpc
clients:                         # OAuth2 clients, as for POST /v3/oauth2/clients
  - client_id: gahp              # generated when omitted
    client_key: gahp-secret      # generated when omitted
    owner: testuser              # default: the first user
    callback_url: https://app.example/callback   # needed only for authorization_code
tenantConfig:                    # the authenticator's TenantConfig; TTLs in seconds
  allowable_grant_types: [password, refresh_token, device_code]
  default_access_token_ttl: 14400
  default_refresh_token_ttl: 31536000
  max_access_token_ttl: 31536000     # caps a device login's chosen lifetime
  max_refresh_token_ttl: 63072000
files:                           # written after the systems exist
  - system: storage
    path: apps/runner.zip
    zip:                         # build a zip; *.sh entries are mode 0755
      tapisjob_app.sh: |
        #!/bin/bash
        cd "$_tapisExecSystemInputDir" && exec bash "$@"
  - system: storage
    path: inputs/hello.txt
    content: "hello\n"           # or contentBase64:, or fromFile: /host/path
    mode: "0644"
```

Each system, app and client is owned by its `owner` field if it has one, otherwise by the
alphabetically first user. Unknown top-level keys are an error.

## OAuth2 (Authenticator)

minitapis implements the OAuth2 endpoints of the Authenticator from `authenticator/service`
(`controllers.py`, `models.py`) and `tokens-api`. All responses use the Python envelope: keys sorted,
`metadata: {}`, no `commit` or `build`. Every error is HTTP **400** with `"status": "error"` and
`"result": null`, unless noted. Successes are HTTP **200**, including those the spec lists as 201.

| Endpoint | Auth |
|---|---|
| `POST /v3/oauth2/tokens` | none; client credentials by HTTP Basic or in the body |
| `POST /v3/oauth2/tokens/oidc` | as above |
| `POST /v3/oauth2/tokens/revoke` | none; the token is in the body |
| `GET`/`POST /v3/oauth2/clients`, `GET`/`PUT`/`DELETE /v3/oauth2/clients/{client_id}` | `X-Tapis-Token` |
| `POST /v3/oauth2/device/code` | none |
| `GET`/`POST /v3/oauth2/device` | stand-in page, see below |
| `GET`/`POST /v3/oauth2/authorize` | stand-in page, see below |

### Token requests

`POST /v3/oauth2/tokens` takes `application/json` or `application/x-www-form-urlencoded`. Fields:
`grant_type`, `username`, `password`, `client_id`, `client_key` (or `client_secret`), `refresh_token`,
`code`, `redirect_uri`, `device_code`.

- No `Content-Type` header gives HTTP 500 (`'NoneType' object has no attribute 'startswith'`). Other
  types (including multipart) fail OpenAPI validation.
- A form body has no `device_code` field, so the device_code grant works only with JSON.
- An HTTP Basic header replaces the body's `client_id` and `client_key` entirely.
- `grant_type` must be in the tenant's `allowable_grant_types`, else
  `Invalid grant_type (X); this grant type is not allowed for this tenant. Allowable grant types: ['password', ...]`.
- Client credentials are optional only for the password grant with neither `client_id` nor
  `client_key`. Otherwise both must match a registered client, else
  `Invalid client credentials: <id>, <key>. session: <SecureCookieSession {}>` (a missing value prints as `None`).
  Deleted (inactive) clients still pass this check.
- A refresh token is issued whenever a client was checked. For device_code that is always.

The result is:

```json
{"access_token": {"access_token": "<jwt>", "id_token": "<same jwt>", "expires_at": "2026-12-01T16:00:00.123456+00:00", "expires_in": 14400, "jti": "<uuid>"},
 "refresh_token": {"refresh_token": "<jwt>", "expires_at": "...", "expires_in": 31536000, "jti": "<uuid>"}}
```

with message `Token created successfully.`. `refresh_token` is absent (not null) when none is issued.
`expires_at` is Python `isoformat()`, so the fraction is missing when the microseconds are zero.

Access-token claims: `jti`, `iss`, `sub` (`user@tenant`), `exp`, `tapis/tenant_id`,
`tapis/token_type` (`access`), `tapis/delegation`, `tapis/delegation_sub`, `tapis/username`,
`tapis/account_type`, `tapis/client_id` (null without a client), `tapis/grant_type`, and
`tapis/refresh_count` when a refresh token is issued. Authorization-code tokens add
`tapis/redirect_uri`. Refresh-token claims: `jti`, `iss`, `sub`, `exp`, `tapis/initial_ttl`,
`tapis/tenant_id`, `tapis/token_type` (`refresh`) and `tapis/access_token`, which holds the access
token's claims without `exp` and with `ttl`. A refresh token has no `tapis/username`, so the services
reject it.

**password.** Errors: `Missing required payload data; username and password are required for the password grant type.`,
`Invalid username/password combination.`.

**refresh_token.** Needs `refresh_token` and the client credentials of the client in its claims.
The new access token has the tenant's default TTL (even when the original came from device_code),
`tapis/grant_type: refresh_token` and `tapis/refresh_count` one more than before; `tapis/client_id`
and `tapis/redirect_uri` carry over. A new refresh token with a fresh full TTL is always issued.
The old refresh token is not rotated out: refreshing it again counts from its own `refresh_count`. Errors:

| Condition | Message |
|---|---|
| no `refresh_token` | `Required refresh_token parameter missing.` |
| bad signature, expired, unparseable, or revoked | `Invalid refresh_token.` |
| an access token | `Invalid token type. The refresh_token grant type required a token of type refresh. Instead a token of type access was passed.` |
| different client | `client_id from header (<id>) does not match the client_id in the token claim (<claim>).` |

**device_code.** See below. **authorization_code.** Needs `code`, `redirect_uri` equal to the client's
`callback_url`, and the client credentials. Codes live 600 s (plus 6 s of clock-skew allowance) and
are single use. Errors: `Required redirect_uri parameter missing.`,
`Invalid redirect_uri parameter: does not match callback URL registered with client.`,
`Required authorization_code parameter missing.`, `authorization code not valid.`,
`authorization code has expired.`.

### Device code flow

1. `POST /v3/oauth2/device/code` with JSON `{"client_id": "<id>"}` (no client key; form bodies are
   rejected):

   ```json
   {"message": "Token created successfully.", "metadata": {}, "status": "success", "version": "26Q4.0",
    "result": {"client_id": "gahp", "device_code": "<40 letters and digits>", "user_code": "<8 letters, mixed case>",
               "verification_uri": "http://host:port/v3/oauth2/device?client_id=gahp",
               "expires_in": "Tue, 01 Dec 2026 16:10:00 GMT"}}
   ```

   `expires_in` is **the expiry time as an HTTP date**, not seconds. An unknown client gives
   `Invalid client: <id>`.
2. Poll `POST /v3/oauth2/tokens` with JSON
   `{"grant_type": "device_code", "device_code": "...", "client_id": "gahp"}`. HTTP Basic is ignored
   for `client_id`; no `client_key` is needed. Errors, in the order they are checked:

   | Message | When |
   |---|---|
   | `Required client_id parameter missing.` / `Required device_code parameter missing.` | |
   | `device code not valid.` | unknown, already used, expired and deleted, or denied (minitapis) |
   | `device code not ready.` | the user has not entered the code; **this never changes to an expiry error**, so stop polling at `expires_in` |
   | `device code has expired and is now deleted.` | entered but past expiry; the next poll gets `not valid` |
   | `Client IDs do not match between device code and passed in client_id` | the code is not consumed |

3. Once the code is entered, the next poll returns the token result with a refresh token, consuming the
   code. The access token lives the user's chosen number of days (default 30, at most
   `max_access_token_ttl`); refreshes get the tenant's default TTL.

There is no "slow down" error and no "denied" state in Tapis.

**Approval stand-in.** In Tapis the user logs in, enters the user code at the verification URI, then
approves on `/v3/oauth2/authorize`, choosing a TTL in days. Tokens are issued as soon as the code is
entered, before approval. minitapis does both steps in one:

- `GET` the verification URI for an HTML form with `user_code`, `username`, `password` and `ttl`.
- `POST` it (urlencoded or multipart) to approve:

  ```sh
  curl -sf -d user_code="$UC" -d username=alice -d password=pw -d ttl=1 "$VERIFICATION_URI"
  ```

  It returns 200 with an HTML success page. A wrong password, a non-integer `ttl` or a code that was
  already entered give 400 with an HTML error page; an unknown code gives the 400 envelope
  `Invalid code.`. An empty or non-positive `ttl` keeps 30 days.
- Adding `-d deny=true` refuses the login: the code is deleted and polls get `device code not valid.`.
  This is a minitapis invention.
- From Go: `ApproveDeviceCode` and `DenyDeviceCode`.

### OIDC token endpoint

`POST /v3/oauth2/tokens/oidc` runs the same grant code and answers with a bare object, without the
envelope and without a refresh token:

```json
{"access_token": "<jwt>", "expires_in": 14400, "id_token": "<same jwt>", "token_type": "Bearer"}
```

Its access tokens also carry `aud` (the client id), `iat`, `email` and `extravar` (the username) and
`nonce` (from `/authorize`, else `""`). Python services reject tokens with `aud`, so they do not work
on the clients API. Errors use the envelope. In Tapis only authorization_code works here, and
minitapis reproduces why:

- The path is not in the OpenAPI spec, so JSON bodies fail with `Invalid POST data: [PathNotFound(url='...')].`.
- Form bodies cannot carry `device_code`.
- password and refresh_token reach an unassigned `passthrough_nonce` and return HTTP 500,
  `Unrecognized exception type: <class 'UnboundLocalError'>. Exception: local variable 'passthrough_nonce' referenced before assignment`.

### Authorize stand-in

`GET /v3/oauth2/authorize?client_id=..&redirect_uri=..&response_type=code|token[&state=..][&nonce=..]`
checks the client as Tapis does (`Required query parameter client_id missing.`, `Invalid client.`,
`Required query parameter response_type missing or not supported.`,
`Required query parameter redirect_uri missing.`,
`redirect_uri query parameter does not match the registered callback_url for the client.`, and the
grant-type check). Then it approves as `Config.AuthorizeUser` (`-authorize-user`), or as the
`username` and `password` parameters, or it shows a login form that posts back. It answers 302 to
`<callback_url>?code=<code>&state=<state>` (`code`), or
`<callback_url>?access_token=..&state=..&expires_in=..&token_type=Bearer` (`token`, the implicit
grant). A missing state is sent as `None`.

### Clients

`POST /v3/oauth2/clients` takes JSON with optional `client_id`, `client_key`, `callback_url`,
`display_name` and `description`; missing ids and keys are generated, `display_name` defaults to the
client id and the other strings to `""`. The client belongs to the token's user. A Client is:

```json
{"active": true, "callback_url": "", "client_id": "Xy12...", "client_key": "Ab34...",
 "create_time": "Tue, 01 Dec 2026 16:00:00 GMT", "description": "", "display_name": "Xy12...",
 "last_update_time": "Tue, 01 Dec 2026 16:00:00 GMT", "owner": "alice", "tenant_id": "dev"}
```

- `GET /v3/oauth2/clients` lists the user's active clients; `show_inactive` with any non-empty value
  (even `false`) adds inactive ones.
- `GET`, `PUT` (`callback_url`, `display_name` only) and `DELETE` on `/v3/oauth2/clients/{id}` give
  `No client found with id <id>.` or `Not authorized for this client.` (both 400).
- `DELETE` only sets `active: false`. The client can still be fetched and still works for token
  grants.
- A duplicate id gives
  `Invalid POST data; This change would violate uniqueness constraints. Details: Key (client_id)=(<id>) already exists.`.
- Token errors are 400 envelopes, not the Java services' bare 401: `No access token found in the request.`,
  `Could not parse the Tapis access token.`, `Invalid Tapis token.` (bad signature, expired, revoked,
  has `aud`, or not an access token).

### Revocation

`POST /v3/oauth2/tokens/revoke` with JSON `{"token": "<jwt>"}` returns `result: ""` and
`Token <jti> has been revoked.`. It revokes exactly that token: an access token's refresh token, and
tokens minted from a refresh token, stay valid. A revoked access token gets the services' 401
(`TAPIS_SECURITY_JWT_REVOKED ...`); a revoked refresh token fails the refresh grant. Errors:
`Unable to parse message payload; is it JSON?` (not JSON), `No Tapis access token found in the request.`
(empty), `Invalid POST data; could not validate the token: debug data: <reason>.` (invalid or expired;
note the doubled period after the reason).

### Expiry

Access tokens past `exp` get the bare-string 401 `TAPIS_SECURITY_JWT_EXPIRED ...` from every service.
Refresh tokens past `exp` fail the refresh grant. Use `Config.Now`, or short `TokenTTL`/`RefreshTTL`,
to test this.

## Filesystem model

Each system `host` has a simulated filesystem rooted at `<data>/hosts/<host>/`. A system's `rootDir`
is a path inside that filesystem, and Files and Jobs paths are relative to `rootDir`. A leading `/`
is still relative to `rootDir`. Two systems with the same `host` see the same files, as two Tapis
systems on one machine would.

Files operations, input staging, archiving and output download all go through `os.Root`. Paths
cannot escape `rootDir`, including through symlinks: such requests get HTTP 400. Leading `..`
segments are clamped at `rootDir`, as `PathUtils.getRelativePath` does in the Files service. The
mkdir body still rejects `..`, as the bean validation on `MkdirRequest` does.

## What is faithful

The items below follow the service sources; the class or method is named.

- **Envelopes.**
  - Java services return `status`, `message`, `result`, `version`, `commit`, `build` and `metadata`, with nulls serialized (Gson `serializeNulls`).
  - Messages start with the real key, for example `JOBS_CREATED Job <uuid> created.` or `SYSAPI_CREATED ...`.
  - The authenticator uses the Python shape, with `metadata: {}` and no `commit` or `build`.
- **Tokens.** See [OAuth2 (Authenticator)](#oauth2-authenticator).
- **401s are bare strings.**
  - The body is the `JWTValidateRequestFilter` message, for example `TAPIS_SECURITY_MISSING_JWT_INFO ...`, `..._JWT_EXPIRED ...` or `..._JWT_VERIFY_FAIL ...`. It is not a JSON envelope.
  - Every endpoint except the health checks requires `X-Tapis-Token`.
- **Not-found bodies.**
  - Jobs: HTTP 404 with `"status":"success"`, `TAPIS_NOT_FOUND Job not found: <uuid>` and `result: {"name": "<uuid>"}`. This covers GET job, status, cancel, history and output.
  - Systems, Apps and Files: HTTP 404 or 400 through `ApiExceptionMapper`, whose `"status"` is the HTTP reason phrase, for example `"Not Found"`.
- **Job object.**
  - Field order and names follow `Job.java`. `fileInputs`, `parameterSet` and `subscriptions` are **JSON-encoded strings**. `notes` is an object and `tags` is a sorted array.
  - `_fileInputsSpec` and `_parameterSetModel` are present as `null`.
  - `parameterSet.envVariables` holds every macro as `_tapis<Name>`, sorted case-insensitively.
  - Instants are formatted like Java `Instant.toString()`.
- **Submit (`SubmitContext`).**
  - The response is HTTP **200** with the full Job in `PENDING`.
  - Unknown fields are rejected (the JSON schema has `additionalProperties: false`).
  - Values come from the request, then the app, then the system. Defaults are nodeCount 1, coresPerNode 1, memoryMB 100, maxMinutes 10, archiveMode ALWAYS and archiveOnAppError true.
  - jobType comes from the request, then the app, then the system's `canRunBatch`. BATCH needs a logical queue (request, then app, then the system default); `remoteQueue` is the HPC queue.
  - Directory defaults are `/${JobWorkingDir}/jobs/${JobUUID}` and `.../output`. The archive dir defaults to the exec output dir when the archive system is the exec system, and to `/jobs/${JobUUID}/archive` otherwise.
  - Macros resolve with HOST_EVAL (`MacroResolver`), and paths are canonicalized (`enforceSlashPolicy`).
  - `appArgs`, `containerArgs`, `schedulerOptions`, `archiveFilter` and `logConfig` get simple macro substitution.
  - `appArgs` merge as in `JobParmSetMarshaller`: FIXED, REQUIRED, INCLUDE_BY_DEFAULT and INCLUDE_ON_DEMAND, with named overrides and unnamed args appended. App args containing `& > < | ; `` ` `` or control characters are rejected.
  - Env vars merge request, app and system values. File inputs are merged with the app's inputs (`strictFileInputs`, OPTIONAL/REQUIRED/FIXED). `targetPath` defaults to the URL's file name, and `envKey` becomes an env var.
  - Job UUIDs end in `-007`.
- **Status sequence.**
  - The sequence is `PENDING → PROCESSING_INPUTS → STAGING_INPUTS → STAGING_JOB → SUBMITTING_JOB → QUEUED → RUNNING → ARCHIVING → FINISHED|FAILED`. FORK jobs also pass through QUEUED.
  - `remoteSubmitted` is set at the move to QUEUED and `remoteStarted` at the move to RUNNING. `ended` and the default condition are set on the terminal move. `condition` is set only once (`Job.setCondition`).
  - `lastMessage` is `Setting job status to X.` unless a final message replaces it.
- **ZIP runtime (`ZipStager`, `ZipRunCmd`).**
  - `containerImage` is an absolute path *on the exec host* (not relative to `rootDir`), or a `tapis://`, `http://` or `https://` URL, which is staged into the exec dir and deleted afterwards unless `--tapis-zip-save` is set.
  - The archive is unpacked with `cd <execDir>; unzip <zip>` (or `tar -xf`). The real `tapisjob_setexec.sh` picks `tapisjob_app.sh` or the `tapisjob.manifest` entry.
  - `tapisjob.sh` and `tapisjob.env` are written. `tapisjob.env` uses `export K=v` with conditional quoting.
  - The app runs as `. ./tapisjob.env; ./'tapisjob_app.sh' <appArgs joined unquoted> > '<outputDir>/tapisjob.out' 2>&1` in the exec dir under `/bin/bash`.
- **Exit codes.**
  - BATCH (Slurm):
    - `remoteResultInfo` is `exit:signal`, for example `0:0` or `3:0`.
    - A nonzero exit is Slurm state FAILED: condition `SCHEDULER_TERMINATED`, and lastMessage `JOBS_USER_APP_FAILURE The user application (<pid>) ended with remote status "FAILED" and returned exit code: 3:0.`
  - FORK (`ZipNativeMonitor`):
    - `remoteResultInfo` is the content of `<outputDir>/tapisjob.exitcode`, or `"0"` when that file is missing. The shell's exit status is ignored.
    - A failure gets condition `JOB_REMOTE_OUTCOME_ERROR`.
- **Archiving.**
  - `remoteOutcome` is `FAILED` when `archiveOnAppError || archiveMode == ALWAYS`, otherwise `FAILED_SKIP_ARCHIVE`. So `SKIP_ON_FAIL` alone still archives, because archiveOnAppError defaults to true.
  - With NEVER or FAILED_SKIP_ARCHIVE, nothing is copied.
  - When `includeLaunchFiles` is set, `tapisjob.sh` and `tapisjob.env` are copied.
  - The output dir is copied to `archiveSystemId:archiveSystemDir`, with include and exclude filters (glob or `REGEX:`) applied to output-relative paths. The copy is skipped when the archive dir is the output dir.
- **Timeouts (maxMinutes).**
  - BATCH: Slurm TIMEOUT gives `SCHEDULER_TIMEOUT` and still goes through ARCHIVING.
  - FORK: the monitor's TIME_EXPIRED gives `JOB_EXECUTION_MONITORING_TIMEOUT` and lastMessage `JOBS_EARLY_TERMINATION Job terminated by Tapis because: TIME_EXPIRED`. The job fails directly from RUNNING.
- **Cancel.**
  - Cancel kills the process group (SIGTERM, then SIGKILL). The job ends `CANCELLED` / `CANCELLED_BY_USER` with lastMessage `JOBS_CMD_MSG_RECEIVED ...`.
  - Cancelling a terminal job returns **409** `JOBSAPI_IN_TERM_STATE`.
- **Failures before launch.**
  - DOCKER+BATCH, or BATCH on a non-SLURM scheduler, fails from PENDING with `JOB_INVALID_DEFINITION` and `JOBS_UNSUPPORTED_APP_RUNTIME`.
  - Input-staging and app-staging errors give `JOB_UNABLE_TO_STAGE_INPUTS` or `JOB_UNABLE_TO_STAGE_JOB`, with a `JOBS_WORKER_PROCESSING_ERROR ...` lastMessage.
- **Output endpoints (`DataLocator`).**
  - Output is read from the archive dir for FINISHED jobs and for FAILED jobs whose outcome is not FAILED_SKIP_ARCHIVE. Otherwise it is read from the exec output dir.
  - A non-terminal job returns 400 `JOBS_JOB_NOT_TERMINATED`, unless `allowIfRunning=true`.
  - Downloading a single file returns its raw bytes. A directory, or `compress=true`, returns a zip.
- **Files.**
  - `FileInfo` has fields `lastModified`, `name`, `path`, `size` (bytes), `mimeType`, `type` (`file`, `dir`, `symbolic_link` or `other`), `owner` and `group` (uid and gid), `nativePermissions` (`rwxr-x---`), and `url` (`tapis://<system>/<path>`).
  - Listing a file returns that single entry. Directory listings are sorted case-insensitively.
  - Listing supports `limit` (default and maximum 1000), `offset`, `recurse` and `pattern`.
  - Upload uses the multipart field `file`, creates parent directories and ignores the client's filename.
  - mkdir is idempotent. Delete is recursive.

## Deviations from real Tapis

- **Tenancy and permissions.**
  - There is a single tenant and no Security Kernel. Any authenticated user can read and use every system and app.
  - Jobs are visible only to their owner; other users get the not-found response. There is no sharing.
- **Tokens** are HS256-signed with the server secret; real Tapis uses RS256 with the tenant's key. There is no `/v3/tokens` (Tokens API), no JWKS or `.well-known` endpoint, no userinfo or profiles, and no v2 token exchange.
- **OAuth2.**
  - The browser steps are stand-ins: the device verification page, `/v3/oauth2/authorize` and the deny action (see above). There are no sessions, MFA or external identity providers.
  - `verification_uri` keeps the request's scheme. Tapis rewrites `http://` to `https://` unless the host contains `localhost`.
  - Revocation in Tapis goes to the site router, which is not in the sources. minitapis rejects revoked refresh tokens, and on the clients API answers a revoked access token with `Invalid Tapis token.`.
  - The clients API does not accept HTTP Basic username/password.
  - The texts of OpenAPI validation errors (`PathNotFound`, `MediaTypeNotFound`, missing or mistyped fields) and of the HTTP 500s are reconstructed from the source (openapi-core 0.16, Python 3.8) and unverified.
  - Generated client ids are 12 random letters and digits, not Hashids of a uuid1.
- **Systems.**
  - Only `LINUX` systems are supported.
  - There are no credential endpoints and no SSH. `effectiveUserId` is reported but has no effect.
  - GET returns a subset of the `TapisSystem` fields. `GET /v3/systems` lists every system.
- **Job processes are not sandboxed.**
  - They run as the minitapis user, with the server's environment plus `tapisjob.env`.
  - Only the Files API, input staging and archiving are confined to `rootDir`.
- **Container runtimes are not executed.**
  - Only ZIP runs. DOCKER on BATCH fails exactly as real Tapis does.
  - DOCKER on FORK, and SINGULARITY, are accepted at submit, then fail in STAGING_JOB with `JOB_UNABLE_TO_STAGE_JOB` and `MINITAPIS_UNSUPPORTED_RUNTIME`.
- **The scheduler is the mock.**
  - BATCH jobs run `bash tapisjob.sh` immediately, with the `#SBATCH` lines as comments and `--output` going to stdout. Nothing waits in a queue.
  - Only `maxMinutes` and `maxNodeCount` queue limits are checked.
  - The time limit counts from process start. Slurm's ExitCode for TIMEOUT (here `0:0`) is unverified. The kill grace period is 1 s instead of Slurm's KillWait.
  - `remoteJobId` is the PID of the job's bash process for both BATCH and FORK.
- **FORK runs in the foreground.**
  - `tapisjob.sh` is written exactly as real Tapis writes it (`nohup ... &`), but the mock runs the equivalent foreground command so it can wait on the process.
- **Directory variables in `tapisjob.env`.**
  - `_tapisJobWorkingDir` and `_tapisExecSystem{Exec,Input,Output}Dir` in `tapisjob.env` are the real paths under the data dir, so scripts can `cd` into them.
  - Real Tapis exports the rootDir-relative value, which is a real path only when `rootDir` is `/`. The Job's `parameterSet` keeps the Tapis values.
- **`HOST_EVAL($VAR)`** is evaluated against the minitapis process environment, not by `echo $VAR` over SSH as the job user.
- **Timing.** Every status transition is delayed by `StepDelay`, and the process starts during SUBMITTING_JOB.
- **Not implemented:**
  - Jobs: `POST /v3/jobs/search` (GET is supported: `<field>.<op>=` on uuid, name, status, appId, execSystemId and tags), `resubmit`, `hide`/`unhide`, `annotations`, `sendEvent`, subscriptions and notifications (subscriptions are only stored), sharing, DTN, `dynamicExecSystem`, tapis profiles and module loads.
  - Job list: `startAfter`, and `orderBy` beyond `created`, `lastUpdated`, `name`, `status`, `uuid` and `appId`.
  - Files: move and copy, `/v3/files/transfers`, `utils/linux` (chmod), and the `range` and `more` download headers.
  - Apps and Systems: update, delete and permissions.
  - `fileInputArrays` are expanded simply, as one input per URL under `targetDir`.
  - `history` descriptions approximate the real `JobEventData` JSON.
- **Persistence.** All metadata is in memory; files on disk survive a restart, but systems, apps, jobs, OAuth2 clients, codes and revocations do not.
- **Paths with `..`.** Go's ServeMux redirects (301) request paths that contain unencoded `..` segments to the cleaned path before any handler runs. Encoded slashes (`..%2F..`) reach the handler and are clamped.
- **Unverified details.** The Content-Type of the bare-string 401s is not confirmed against a live server; minitapis sends `text/plain`.
