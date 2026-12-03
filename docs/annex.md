# TACC annex

The TACC Annex site app lets a user of an access point (AP) add nodes of
TACC's Stampede3 or Vista to that AP for their own jobs, from a browser,
paid from their own TACC allocation. No operator work per user.

| Cluster | Tapis system copied | Nodes | Queues offered |
|---|---|---|---|
| Stampede3 | `stampede3-tapis` | x86_64 | skx, skx-dev, icx, spr, pvc |
| Vista | `vista-tapis` | Arm (`aarch64`); gh nodes have an NVIDIA GPU | gh, gh-dev, gg |

Queue limits (hours, nodes at once, cores asked of Slurm) are those of the
Tapis system, which Tapis enforces. Each glidein asks Slurm for 1 MB of
memory and takes the whole node: Vista's Slurm records its nodes' memory
as 1 MB and refuses any more.

## How it works

1. The user connects their TACC account to the HTTP API server (the
   `site:tacc` connector, TACC's OAuth page). The server stores a Tapis
   access token in the user's credd entry `webapi-site-tacc` and keeps it
   fresh.
2. **Launch** submits one grid-universe job per node, as the user:
   `grid_resource = batch tapis`, `+remote_TapisCreddService =
   "webapi-site-tacc"`, `+remote_TapisSetupFrom = "<cluster>-tapis"`,
   `+TapisAnnex = true`, `+TapisAnnexCluster = "<cluster>"`. The executable is `glidein.sh`, from the app's bundle. The input
   upload asks the server to mint an HTCondor IDTOKEN for the user into the
   job's sandbox (`htcondor_idtoken`).
3. On the first job, `tapis_gahp` makes the user's Tapis execution system
   on that cluster (`<cluster>-<tapis user>`), their TMS SSH key, and the runner app
   ([admin.md, Setup at submit](admin.md#setup-at-submit)). It then
   submits the Slurm job through Tapis.
4. On the compute node, `glidein.sh` downloads an HTCondor tarball and starts
   a `condor_master` and `condor_startd` that offer the whole node directly
   to the user's schedd (`STARTD_DIRECT_ATTACH_SCHEDD_NAME`), reachable
   through the AP's collector as CCB, authenticated with the IDTOKEN. The
   schedd restricts slots from a user-authenticated startd to that user's
   jobs (`RestrictToAuthenticatedIdentity`); the startd's `START` also
   requires the user's `Owner`.
5. The glidein exits after `--idle` seconds with no claim, five minutes
   before the Slurm job's end, or when the glidein job is removed (Tapis
   cancels the Slurm job).

The glidein is `annex/glidein.sh`, based on HTCondor's annex glideins
(`src/condor_scripts/annex`), with their knobs (`ANNEX_GLIDEIN_*`,
`AnnexName`, `IsAnnex`, `hpc_annex_request_id`, `STARTD_NOCLAIM_SHUTDOWN`,
`MASTER.DAEMON_SHUTDOWN_FAST`). `glidein.sh --help` lists its options;
`--dry-run DIR` writes the configuration and starts nothing.

## Operators

### Requirements

- `tapis-gahp` on the AP (`TAPIS_GAHP` set; nothing else is needed).
- A `condor_credd` with `SEC_CREDENTIAL_DIRECTORY_OAUTH`.
- The HTCondor HTTP API server with site apps (`HTTP_API_SITE_APPS_DIR`),
  not in multi-AP mode.
- A Tapis OAuth client in the TACC tenant, with the callback
  `<server>/api/v1/connect/site:tacc/callback`: in TapisUI
  (`https://tacc.tapis.io/#/authenticator`), **Create Client**. Its
  details show the client key.

### Install the site app

Each `tapis-gahp` release carries `tapis-annex.zip` and
`tapis-annex.zip.sha256`. Either:

- with `HTTP_API_SITE_APPS_UPLOAD = true`: **Site Apps** in the admin
  pages, **From a GitHub release**, repository `bbockelm/tapis-gahp`; or
- copy both files into `HTTP_API_SITE_APPS_DIR`.

Then name who may use it (`condor_reconfig -daemon htcondor-api`):

```
HTTP_API_SITE_APP_TAPIS_ANNEX_GROUPS = *
```

`make annex-bundle` builds the same files into `dist/` from source.

### The TACC connector

```
HTTP_API_CONNECTORS = $(HTTP_API_CONNECTORS) site:tacc
HTTP_API_CONNECTOR_SITE_TACC_KIND = oauth2
HTTP_API_CONNECTOR_SITE_TACC_CLIENT_ID = <client id>
HTTP_API_CONNECTOR_SITE_TACC_CLIENT_SECRET_FILE = /etc/condor/connectors/tacc.secret
HTTP_API_CONNECTOR_SITE_TACC_AUTHORIZATION_URL = https://tacc.tapis.io/v3/oauth2/authorize
HTTP_API_CONNECTOR_SITE_TACC_TOKEN_URL = https://tacc.tapis.io/v3/oauth2/tokens
HTTP_API_CONNECTOR_SITE_TACC_TOKEN_FORMAT = tapis
HTTP_API_CONNECTOR_SITE_TACC_CREDD = true
HTTP_API_CONNECTOR_SITE_TACC_GROUPS = *
```

Or in the server's admin pages, **Connectors**: **Site-defined**, name
`tacc`, the two endpoints under **Set the endpoints myself**, **Token
responses: Tapis v3**, and **Users may keep their token in the credd**.

- `CREDD = true` lets users store the access token (only) in the credd,
  under `webapi-site-tacc`; `tapis_gahp` reads it from there.
- The server keeps the token fresh until `HTTP_API_CONNECTOR_CREDD_KEEPALIVE`
  (default 7 days) after the user last stored it. Each **Launch** stores
  it again. Raise the keepalive if glideins wait in Slurm's queue longer.
- The credd drops a user's credentials `ABSENT_OWNER_LIFETIME` +
  `SEC_CREDENTIAL_SWEEP_DELAY` after their last job leaves; the next
  launch stores the token again.
- To keep the token off execute points (a vanilla job could ask for it
  with `use_oauth_services`):

  ```
  SUBMIT_REQUIREMENT_NAMES = $(SUBMIT_REQUIREMENT_NAMES) NoTapisToken
  SUBMIT_REQUIREMENT_NoTapisToken = ! stringListMember("webapi-site-tacc", OAuthServicesNeeded ?: "")
  SUBMIT_REQUIREMENT_NoTapisToken_REASON = "The TACC token cannot be sent to jobs."
  ```

### The glidein's IDTOKEN

```
HTTP_API_JOB_IDTOKEN_SCOPES = READ, WRITE, ADVERTISE_STARTD
HTTP_API_JOB_IDTOKEN_GROUPS = annex-users
# HTTP_API_JOB_IDTOKEN_MAX_LIFETIME = 604800
```

`HTTP_API_JOB_IDTOKEN_GROUPS` names who may launch glideins (`*` for every
signed-in user); unset, nobody may.

The app asks for a token valid for the glidein's hours plus three days of
queue wait, at most seven days; a server with a lower
`HTTP_API_JOB_IDTOKEN_MAX_LIFETIME` gets its limit, if that still covers
the run. The token's identity is `<user>@UID_DOMAIN`, signed with
`HTTP_API_SIGNING_KEY`, which the AP's daemons already trust.

| Level | Where | For |
|---|---|---|
| `READ` | collector | the startd looks up the schedd (`STARTD_DIRECT_ATTACH_SCHEDD_POOL`) |
| `WRITE` | schedd | `DIRECT_ATTACH` |
| `ADVERTISE_STARTD` | collector | the startd's ads, and `CCB_REGISTER` |

`ADVERTISE_MASTER` is not needed: the glidein's master does not advertise
(`MASTER.COLLECTOR_HOST` is empty).

### Authorization at the AP

- The collector admits the users' identities for `ADVERTISE_STARTD` and
  `READ`, e.g.
  `COLLECTOR.ALLOW_ADVERTISE_STARTD = $(ALLOW_ADVERTISE_STARTD) *@$(UID_DOMAIN)`.
- The schedd admits them for `WRITE` (it usually does), and **not** for
  `DAEMON`: a startd authorized at `DAEMON` gets slots any user's jobs may
  use.
- A user's token can advertise any startd ad to that collector. If a
  negotiator reads it, keep users' slots from it, e.g.
  `NEGOTIATOR_SLOT_CONSTRAINT = AuthenticatedIdentity =?= undefined || regexp("^condor@", AuthenticatedIdentity)`
  (adapt to the pool's daemon identities), or give the glideins a separate
  annex collector for CCB and ads.
- With `use feature:HPC_ANNEX`, the AP runs an annex collector, and its
  schedd lists it in `CollectorHost` with `?sock=ap_collector`. The app
  uses that collector for the glidein's `--pool` and `--ccb`, and only that
  one. Without the feature, the app uses all of the schedd's collectors.
  A user can give another collector under Advanced (**CCB / annex
  collector**).
- Network: TACC compute nodes connect out to the collector (CCB) and
  the schedd, so those ports (9618 with shared port) must be open to
  TACC's address ranges. The schedd reaches the startd through CCB.
- `IDTOKENS` authenticates both sides: the glidein sends its claim ids only
  to a daemon that holds the signing key.

### tapis_gahp

Nothing beyond `TAPIS_GAHP`. Optional:

```
TAPIS_GAHP_ALLOWED_BASE_URLS = https://tacc.tapis.io
```

The app sends the setup attributes itself; `TAPIS_GAHP_SETUP_FROM` and
`TAPIS_GAHP_SETUP_ROOT` are for other submitters. With an HTCondor that
has the `tapis` grid type, the app's **Use HTCondor's tapis grid type**
submits `grid_resource = tapis https://tacc.tapis.io` instead.

## Users

1. **Log in to each cluster you use over SSH once** (with MFA). TACC's key
   service can make the key Tapis uses only for an account that exists
   there.
2. In the app, **Connect TACC** opens TACC's page in a new window; approve
   it, then come back. **Store token** puts a short-lived token in the
   AP's credential store; **Launch** does it too.
3. Choose the **Cluster**. The app looks up your account there, in about a
   minute: a job on a login node (a Tapis FORK job, outside Slurm, so nothing is
   charged) reports your `$SCRATCH` and, from `taccinfo`, your
   allocations with their balances. **Look up my allocations again**
   repeats it. Each cluster has its own lookup, and its own remembered
   values.
4. Choose the allocation, queue, nodes and hours, and **Launch**. Each
   node is one glidein job. The form is remembered in this browser.

The glideins join the access point this server submits to. Only a server
that does not report it (`/api/v1/whoami` without `schedd`) has the user
choose one, under **Advanced**.

What follows:

- The lookup makes your Tapis system on the cluster (`stampede3-<you>`,
  `vista-<you>`) and its SSH key, under `$SCRATCH`, and the runner app
  if you have none; later launches reuse them. It also makes
  `<cluster>-<you>-root`, rooted at `/`, which Tapis uses to find
  `$SCRATCH` before your system exists.
- If the lookup fails, it says why under **Connect TACC**; the scratch and
  allocation fields can then be filled in by hand (`echo $SCRATCH` and
  `/usr/local/etc/taccinfo` on a login node).
- Without `taccinfo`, the lookup reads Slurm's account list, which spells
  project names in lowercase. TACC's `sbatch` refuses those, so the app
  does not offer them. With one allocation, leave the field blank and
  TACC charges it. With several, type the project name as `taccinfo`
  spells it.
- The glidein waits in the cluster's queue, then joins this AP. Your idle jobs
  that fit run on it, one node's cores and memory shared among them. Only
  your jobs run there.
- Vista's nodes are Arm: a job runs there only with Arm programs and
  `requirements = (Arch == "aarch64")`. Without an `Arch` in its
  requirements, submit asks for the AP's own architecture (`X86_64`), so
  a job stays off the other cluster's nodes.
- On a node with NVIDIA GPUs (Vista's gh queues) the glidein offers them:
  `request_gpus = 1`.
- **Run a test job** submits a one-core job that only your annex, on the
  chosen cluster, can run. When a glidein takes it, the app shows where it ran and the slot
  it had, then removes it. Click again to cancel it.
- A job can name the annex: `+TargetAnnexName = "tacc-<you>"`. With
  **Run only jobs that name this annex**, only such jobs run there.
- Your allocation is charged for whole nodes from start until the glidein
  exits: after the idle time with no job, or five minutes before its hours
  are up. **Remove** stops it; **Clear** takes a finished glidein off the
  list.
- The glidein's output is `glidein.out` and `glidein.err`; HTCondor's logs come
  back as `glidein-logs.tar.gz`. A failed glidein's row shows the last
  error from `glidein.err`.

| Status | Meaning |
|---|---|
| Setting up TACC and submitting | `tapis_gahp` is preparing your Tapis account or uploading the glidein |
| In <cluster>'s queue | waiting in Slurm |
| Running on <cluster> | the node is up; **Run a test job** checks that it takes jobs |
| Glidein failed (exit N): ... | the glidein stopped before or while running HTCondor; the message says why |
| Stopped: `setting up Tapis for ... log in once over SSH ...` | your account does not exist on that cluster yet: log in over SSH once, remove the glidein, launch again |
| Stopped: `no Tapis credential in the credd ...` | **Store token** (or **Connect TACC** again), then launch again |
| Stopped: `Tapis job failed: ...` | Slurm or Tapis refused the job: check the allocation and queue |
