# GlideinWMS glideins at TACC

This sets up a GlideinWMS factory entry and a frontend whose glideins run on
a TACC machine through Tapis. Every piece is HTCondor and GlideinWMS as
released, plus `tapis_gahp`.

**What was tested.** `make e2e-glideinwms` (`test/glideinwms`) runs this
design end to end with GlideinWMS 3.10.19, HTCondor 24.0 and HTCondor-CE
24.0 from OSG 24. A user job in the VO pool makes the frontend ask for a
glidein. The factory submits a glidein to the CE, and the CE's route hands it
to `tapis_gahp`. minitapis runs it as a local process. The glidein joins the
pool, runs the user job, and the output comes back. The configuration
blocks below are copied from that test's files, with the values to change
for TACC named after each one. **None of it has run at TACC yet.** What
remains to check there is listed in [Untested at TACC](#untested-at-tacc).

## Why an HTCondor-CE

A factory entry can't send glideins straight to `grid_resource = batch
tapis`. For every `batch` grid type, GlideinWMS 3.10 builds the resource as
`<gridtype> $ENV(GRID_RESOURCE_OPTIONS) <user>@<gatekeeper>`
(`creation/lib/cgWCreate.py`, lines 198–214). It also sets
`GRID_RESOURCE_OPTIONS = --rgahp-key <key> --rgahp-nopass` from the
entry's SSH key and proxy (`factory/glideFactoryLib.py`, lines 2328–2346).
That is the BOSCO form. The gridmanager reads anything after the batch type
as `remote_gahp` over SSH (HTCondor's `INFNBatchJob` constructor,
`src/condor_gridmanager/infnbatchjob.cpp`) and never starts the local
`tapis_gahp`. Without a key pair and a proxy on the entry, the factory
can't build the submit environment and doesn't submit at all. Getting
around this would take a fake key and proxy, plus a transform on the
factory's schedd that rewrites `GridResource`, so this guide doesn't do
it.

An HTCondor-CE avoids the problem. It is the same arrangement as an OSG
Hosted CE:

```
user job -> VO schedd <- frontend --request--> factory
                                                  |  condor-C, SciToken
                                                  v
                                   HTCondor-CE (any host you run)
                                     route: GridResource = "batch tapis"
                                     gridmanager -> tapis_gahp, as the mapped user
                                                  |  HTTPS
                                                  v
                                   Tapis -> Slurm on Stampede3 -> glidein
                                                                     |
                                   VO collector <--------------------+
```

The factory entry is an ordinary `condor` entry with nothing about Tapis in
it. The CE's route carries every Tapis attribute, and the CE's mapped user
holds the Tapis credential. The CE can run anywhere that reaches
`tacc.tapis.io` over HTTPS and that the factory can reach on port 9619. It
does not need to be at TACC.

## Who does what

| Owner | Configures |
|---|---|
| **CE operator** | the HTCondor-CE: `TAPIS_GAHP`, the route, the mapfile |
| **TACC-side identity** (a local account on the CE host) | `htcondor-tapis login`, `setup`, `verify`, `test` |
| **Factory operator** | the factory host's HTCondor configuration and the entry XML |
| **Frontend operator** | `frontend.xml`, the pool's tokens |
| **VO user** | an ordinary vanilla job |

The CE operator and the TACC-side identity are usually the same person,
using two accounts: root, and the account the mapfile maps glideins to. The
TACC account behind it owns the allocation that glideins are charged to.

## 1. The CE

### Install (CE operator)

Install `htcondor-ce` and the `tapis-gahp` package. The package sets
`TAPIS_GAHP` in `/etc/condor/config.d`, but HTCondor-CE reads only
`/etc/condor-ce`, so set it there as well. The CE needs a host certificate
that the factory trusts (`/etc/grid-security/hostcert.pem`), as for any CE.

### The local account and its Tapis identity (TACC-side identity)

Create a local user for the glideins (`tapisuser` below). As that user, follow
[tacc.md](tacc.md) steps 1 and 2 with the TACC account that holds the
allocation:

```
htcondor-tapis create-client --base-url https://tacc.tapis.io
htcondor-tapis login
htcondor-tapis setup --from stampede3-tapis --root <that account's $SCRATCH> --project <charge code> > /dev/null
CONDOR_CONFIG=/etc/condor-ce/condor_config htcondor-tapis verify
CONDOR_CONFIG=/etc/condor-ce/condor_config htcondor-tapis test --queue skx-dev --cpus 48
```

`CONDOR_CONFIG` points `verify` and `test` at the CE's configuration, which
is where its gridmanager finds `TAPIS_GAHP`. `setup` prints a submit file
for that account; the route below takes its place, so the output is
discarded. The credential is the file `~/.tapis/credential.json`. The GAHP
refreshes it in place, and the refresh token lasts a year.

The test runs `login`, `setup` and `verify` against minitapis, with
`--password-file` in place of the browser login (see `run.sh`).

### Map the frontend's token (CE operator)

The frontend presents a SciToken. The CE maps its issuer and subject to the
local account. From `test/glideinwms/roles/ce/50-frontend-token.map`,
installed as `/etc/condor-ce/mapfiles.d/50-frontend-token.conf`:

```
SCITOKENS /^https:\/\/issuer,vofrontend$/ tapisuser
```

For TACC, use your VO's token issuer and the subject of the frontend's
glidein token. The token's audience must be the CE, `<ce host>:9619`.

### The route (CE operator)

From `test/glideinwms/roles/ce/90-tapis.conf`, installed as
`/etc/condor-ce/config.d/90-tapis.conf`:

```
TAPIS_GAHP = /usr/libexec/condor/tapis_gahp

# The only tenant a routed job may name.
TAPIS_GAHP_ALLOWED_BASE_URLS = http://minitapis:8080

JOB_ROUTER_ROUTE_NAMES = Tapis
JOB_ROUTER_ROUTE_Tapis @=jrt
  GridResource = "batch tapis"
  # Tapis logical queue (becomes BatchQueue, then the Tapis job's queue).
  default_queue = normal
  SET remote_TapisBaseUrl "http://minitapis:8080"
  SET remote_TapisTokenFile "/home/tapisuser/.tapis/credential.json"
  SET remote_TapisExecSystemId "hpc"
  SET remote_TapisAppId "htcondor-runner-testuser"
  SET remote_TapisAppVersion "1.0"
  SET remote_TapisStagingDir "htcondor-jobs"
  SET BatchProject "test-allocation"
@jrt

# tapis_gahp runs as the mapped user: its log goes in the CE's
# world-writable per-user log directory.
TAPIS_GAHP_LOG = /var/log/condor-ce/user/TapisGahpLog.tapisuser
TAPIS_GAHP_DEBUG = true
```

For Stampede3, change these values (the `verify` output names the system
and app):

| Line | At TACC |
|---|---|
| `default_queue` | `skx` (or `skx-dev` for a first try) |
| `remote_TapisBaseUrl`, `TAPIS_GAHP_ALLOWED_BASE_URLS` | `https://tacc.tapis.io` |
| `remote_TapisExecSystemId` | `"stampede3-<TACC user>"` |
| `remote_TapisAppId` | `"htcondor-runner-<TACC user>"` |
| `BatchProject` | `"<charge code>"` |

The test file also sets `GRIDMANAGER_JOB_PROBE_INTERVAL` and
`TAPIS_GAHP_STATUS_CACHE_TTL` low to keep the test short. Leave the
defaults in production.

The CE's standard transforms pass the factory's resource requests through
to `tapis_gahp`:

- `xcount` sets the cores per node, on one node.
- `maxMemory` (MB) sets the memory.
- `maxWallTime` (minutes) sets the Tapis `maxMinutes`.

The test checks this: an entry asking for `xcount = 2` becomes a Tapis job
with one node of two cores, 1024 MB and 30 minutes, in the route's queue.

**Several frontends.** Map each frontend's token to its own local account,
each with its own `~/.tapis` and allocation, and give each one a route
that matches its jobs (in the route, `REQUIREMENTS Owner == "<account>"`). The credd with
`--credd-handle` is an alternative for keeping several credentials under
one account, but it has not been tried on a CE.

## 2. The factory

### Host configuration (factory operator)

The factory's HTCondor needs nothing for Tapis. It must present SciTokens to
CEs and trust the CE's host certificate. From
`test/glideinwms/roles/factory/condor.conf`:

```
SCHEDD_NAME = glideins
SEC_CLIENT_AUTHENTICATION_METHODS = FS, IDTOKENS, SCITOKENS, SSL
AUTH_SSL_CLIENT_CAFILE = /etc/test-ca/ca.pem
```

In production the CE's certificate comes from a CA in the system bundle,
so drop `AUTH_SSL_CLIENT_CAFILE`. Give the schedd a name with an `@`
(`glideins@<factory host>` in the XML): `condor_submit -name` has to
resolve a name without `@` as a host, and a short name fails.

### The entry (factory operator)

From `test/glideinwms/roles/factory/glideinWMS.xml`:

```xml
<entry name="TAPIS_SITE" auth_method="scitoken" enabled="True" gatekeeper="ce.gwms.test ce.gwms.test:9619" gridtype="condor" trust_domain="grid" verbosity="std" work_dir="." schedd_name="glideins@factory">
   <config>
      <max_jobs>
         <default_per_frontend glideins="5" held="5" idle="2"/>
         <per_entry glideins="5" held="5" idle="2"/>
         ...
      </max_jobs>
      ...
      <submit cluster_size="1" max_per_cycle="5" sleep="0.2" slots_layout="fixed">
         <submit_attrs>
            <!-- What the CE's router reads: cores, memory (MB), walltime (min). -->
            <submit_attr name="+xcount" value="2"/>
            <submit_attr name="+maxMemory" value="1024"/>
            <submit_attr name="+maxWallTime" value="30"/>
         </submit_attrs>
      </submit>
   </config>
   <attrs>
      <attr name="GLIDEIN_CPUS" ... value="2"/>
      <attr name="GLIDEIN_MaxMemMBs" ... type="int" value="1024"/>
      <attr name="GLIDEIN_Max_Walltime" ... type="int" value="1800"/>
      <attr name="GLIDEIN_Site" ... value="TapisSite"/>
      <attr name="GLIDEIN_Supported_VOs" ... value="TestVO"/>
      ...
   </attrs>
</entry>
```

The `gatekeeper` is the CE's fully qualified host name, twice. The factory
looks up the CE's schedd by that name, so a short name fails.

For Stampede3 `skx` (48 cores per node):

| Setting | At TACC |
|---|---|
| `gatekeeper` | `"<ce host> <ce host>:9619"` |
| `+xcount`, `GLIDEIN_CPUS` | `48` |
| `+maxMemory`, `GLIDEIN_MaxMemMBs` | a little under the node's memory (see TACC's Stampede3 guide) |
| `+maxWallTime` (minutes), `GLIDEIN_Max_Walltime` (seconds) | within the queue's limit, e.g. `720` and `43200` |
| `USE_CCB` (global attr) | `True`: inbound connections to compute nodes are not expected to work |
| `max_jobs` | the most nodes you will pay for at once |

## 3. The frontend

### frontend.xml (frontend operator)

From `test/glideinwms/roles/vo/frontend.xml`, the parts that matter:

```xml
<factory query_expr='stringListMember("TestVO", GLIDEIN_Supported_VOs)'>
   <collectors>
      <collector DN="/CN=factory" node="factory:9618" factory_identity="gfactory@factory" my_identity="vofrontend@factory" comment="The factory's collector"/>
   </collectors>
</factory>
...
<security proxy_selection_plugin="ProxyAll" security_name="vo_frontend" sym_key="aes_256_cbc">
   <credentials>
      <credential absfname="/shared/frontend.scitoken" security_class="frontend" trust_domain="grid" type="scitoken"/>
   </credentials>
</security>
...
<collectors>
   <collector DN="/CN=vo" node="vo:9618" secondary="False"/>
</collectors>
```

- **The SciToken** (`absfname`) is the token the CE maps. Its audience is
  `<ce host>:9619`. Keep it fresh with your issuer's usual tooling.
- **`DN` attributes.** `reconfig_frontend` requires a DN on every collector
  and schedd, even with tokens. It goes into the glidein's SSL map, and any
  value works when the pool uses IDTOKENs.
- **The glideins' tokens.** The frontend signs each glidein's IDTOKEN with
  `~frontend/passwords.d/FRONTEND`. The pool's collector verifies it with
  the same key in `/etc/condor/passwords.d/FRONTEND`. In the test it is a
  copy of the pool's `POOL` key.
- **The frontend's own tokens.** The frontend's client configuration allows
  only IDTOKENS and SSL, so it needs an IDTOKEN for its own pool
  (`condor_token_create -identity frontend@<pool>`). It also needs one
  issued by the factory's collector whose identity matches `my_identity`.
  Both go in `~frontend/.condor/tokens.d/`. See `entrypoint.sh`, role `vo`.

### The user's job (VO user)

An ordinary job; nothing in it is about Tapis
(`test/glideinwms/job/job.sub`):

```
universe = vanilla
executable = job.sh
transfer_input_files = input.txt
transfer_output_files = result.txt
should_transfer_files = YES
output = job.out
error = job.err
log = job.log
request_cpus = 1
request_memory = 128
queue
```

## Network reachability from TACC

A glidein on a compute node makes only outbound connections:

| To | Why | Known |
|---|---|---|
| the factory's and frontend's web servers (HTTP) | `glidein_startup.sh` downloads its scripts and the HTCondor tarball | to check |
| the VO collector (9618) | the startd advertises; with `USE_CCB`, the schedd reaches the startd back through this connection | to check |
| the VO schedd's port | the starter talks to the shadow | to check |
| the CE (9619) | the glidein also reports to the CE's collector (`CONDORCE_COLLECTOR_HOST`); a failure here is harmless | to check |
| `tacc.tapis.io` (from the CE, not the node) | `tapis_gahp` | known to work |

Inbound connections to compute nodes are not expected to work, so set
`USE_CCB = True`. To check outbound access before running a frontend, run a
job as the TACC-side identity that tries each address. The account's
defaults from `setup` supply the system and app, so this submit file needs
only `TAPIS_GAHP`:

```
universe      = grid
grid_resource = batch tapis
executable    = probe.sh
arguments     = <factory host> <frontend host> <collector host>
output = probe.out
error  = probe.err
log    = probe.log
batch_queue   = skx-dev
batch_project = <charge code>
batch_runtime = 300
queue
```

with `probe.sh`:

```
#!/bin/sh
for h in "$1" "$2"; do curl -sS -o /dev/null -w "$h http %{http_code}\n" --max-time 10 "http://$h/" || echo "$h http failed"; done
timeout 10 bash -c "</dev/tcp/$3/9618" && echo "$3:9618 open" || echo "$3:9618 failed"
```

Submit it with `condor_submit` on any host that has HTCondor and the
`tapis-gahp` package. This probe has not been run at TACC.

## Whole-node cost

Stampede3 charges whole nodes, so each glidein costs node-hours from its
start until it exits, whether or not it runs jobs.

- **Ask for the whole node:** `+xcount` and `GLIDEIN_CPUS` equal to the
  node's cores (48 on `skx`, 80 on `icx`, 112 on `spr`). Otherwise the
  glidein gets part of the node and still pays for all of it.
- **Idle glideins cost the same as busy ones.** Lower `GLIDEIN_Max_Idle`
  (seconds; an entry or frontend attr) so a glidein with no work exits
  soon.
- **The frontend's limits are the budget.** `running_glideins_per_entry`,
  `idle_glideins_per_entry` and the entry's `max_jobs` cap how many nodes
  are paid for at once. Each Slurm queue has its own job limits
  (`skx-dev`: three at a time).
- **Walltime:** `+maxWallTime` becomes the Slurm time limit. Set
  `GLIDEIN_Max_Walltime` to match so the glidein stops taking jobs it can't
  finish.

## Troubleshooting

Follow the glidein along the path and stop at the first link that is broken.

| Symptom | Look at | Cause seen in the test |
|---|---|---|
| The frontend's group log shows `Sent 0 of 1 ad` to its own pool | `/var/log/gwms-frontend/group_*/*.err.log` | no IDTOKEN for its own pool |
| `reconfig_frontend` says `DN not defined` | its output | a collector or schedd without `DN` |
| The entry log shows `condor_submit: unknown host <name>` | `/var/log/gwms-factory/server/entry_*/*.err.log` | the factory schedd's name has no `@` |
| The glidein stays idle at the factory, and the CGAHP log shows `Error locating schedd` | `/tmp/CGAHPWorkerLog.<factory user>` | `gatekeeper` is not the CE's full host name |
| The routed job is held | `condor_ce_q -af HoldReason`; `/var/log/condor-ce/GridmanagerLog.<user>` | The hold reason; with `GRIDMANAGER_DEBUG = D_FULLDEBUG`, the gridmanager log also has the GAHP's warnings (an unwritable `TAPIS_GAHP_LOG` among them) |
| Tapis rejects the job | `TapisGahpLog`; run `htcondor-tapis verify` as the mapped user | credential, system, app or queue |
| The glidein runs but never joins: `security policy is invalid` in its StartdLog | the glidein's logs, returned to `/var/log/gwms-factory/client/.../job.*.err` | the token was readable by others (fixed in `tapis_gahp`: private inputs stay private) |

`./test/glideinwms/run.sh logs` prints every one of these logs from the
test's containers. `KEEP=1 ./test/glideinwms/run.sh` leaves the containers
running.

## Untested at TACC

- None of this has run at TACC. The Tapis side alone (system, app, a job on
  `skx-dev`) has: see [tacc.md](tacc.md).
- Outbound access from Stampede3 compute nodes to the factory, the frontend
  and the VO pool. The table above lists the connections a glidein makes;
  the probe tests them.
- TACC's policy on glidein jobs and on one account running jobs for a VO.
  Ask TACC before you begin.
- Whole-node requests from a CE route (`xcount = 48`). Only two cores were
  tried, against minitapis.
- A real token issuer, a CE certificate from a public CA, and
  `USE_CCB = True`. The test uses its own issuer and CA, and puts all hosts
  on one network.
- Several frontends on one CE, and the credd on a CE.
