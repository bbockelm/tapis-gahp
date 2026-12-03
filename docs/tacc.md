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

## 2. The tenant, and your submit file

```
htcondor-tapis setup --from stampede3-tapis --project <charge code> > hello.sub
```

`--project` is needed only with more than one allocation. `setup` does
three things, each left alone if already done, so it can be run again:

1. **An execution system.** TACC's public systems run only container jobs
   (`jobRuntimes: SINGULARITY`); tapis_gahp's runner app is a plain `ZIP`
   app. So `setup` creates `stampede3-<you>`, a copy of the public system
   (host, port, scheduler, queues) with a `ZIP` runtime, no scheduler
   profile, `rootDir` = your scratch, and `defaultAuthnMethod: TMS_KEYS`.
   Without `--root`, `setup` finds your `$SCRATCH` first: it makes a
   helper system, `stampede3-<you>-root` (rootDir `/`), and submits a job
   to it whose directory, `HOST_EVAL($SCRATCH)/...`, Tapis resolves on
   submit. The job is cancelled at once and never runs. (Tapis does not
   allow `HOST_EVAL` in the `rootDir` of a system with TMS keys.)
2. **Your SSH credential.** If Tapis cannot list the root directory, it asks
   TACC's key service for your keys
   (`POST /v3/systems/credential/<system>/user/<you>?createTmsKeys=true`).
   Tapis checks new keys with the system's default login method, so the
   system must use `TMS_KEYS`: with `PKI_KEYS` the check finds no key and
   the new keys are discarded.
3. **The runner app.** It uploads the app (built into `htcondor-tapis`) to
   `$SCRATCH/apps/` and creates `htcondor-runner-<you>`, private to you.
   App ids are unique across the tenant, hence your name in it.

It then prints a complete submit file (its progress goes to the terminal,
the file to `hello.sub`). On this access point `tapis_gahp` finds your
credential (`~/.tapis/credential.json`) and the system and app `setup` made
(`~/.tapis/setup.json`) by itself, so the file names none of them. It needs
nothing from the access point's HTCondor configuration but `TAPIS_GAHP`,
which the `tapis-gahp` package sets:

```
universe      = grid
grid_resource = batch tapis

executable          = /bin/hostname
transfer_executable = false
output = hello.out
error  = hello.err
log    = hello.log

# The system's queues: icx, skx, skx-dev, pvc, spr.
batch_queue   = skx
batch_project = <charge code>
# Seconds.
batch_runtime = 600
# Cores per node; without it the job gets one core of a node charged in full.
+remote_RequestCpus = 48

# On this access point, tapis_gahp finds your credential and the system and
# app setup made (in ~/.tapis) by itself. To submit from elsewhere, or to
# use another system, name them:
#   +remote_TapisTokenFile    = "$ENV(HOME)/.tapis/credential.json"
#   +remote_TapisExecSystemId = "stampede3-<you>"
#   +remote_TapisAppId        = "htcondor-runner-<you>"
queue
```

- `batch_queue` is one of the system's logical queues. `skx-dev` (two hours,
  three jobs at a time) is the quickest for a first try.
- `batch_project` becomes `sbatch --account`; with a single allocation it
  can be left out. Slurm shows it in lower case.
- `batch_runtime` (seconds) becomes the Tapis job's `maxMinutes`, rounded
  up.
- `+remote_RequestCpus` becomes cores per node; Stampede3 charges the whole
  node regardless (48 cores on `skx`, 80 on `icx`, 112 on `spr`). HTCondor
  does not pass `request_cpus` to the GAHP, and has no first-class submit
  command for these attributes: `+remote_X` (or `MY.remote_X`) is the way to
  set them.
- For your own work, replace the executable with your script (it is sent
  with the job) and add `transfer_input_files` and `transfer_output_files`.
- Submit files allow comments only on lines of their own.

## 3. Check, test, submit

```
htcondor-tapis verify
htcondor-tapis test --fork
htcondor-tapis test --queue skx-dev --cpus 48
condor_submit hello.sub
```

- `verify` checks, changing nothing, your credential, the system, Tapis's
  login to it, the app and its archive, and that the access point has
  `TAPIS_GAHP`; each failure says how to fix it.
- `test` starts `tapis_gahp` itself, submits a small job through it (as
  HTCondor would, without HTCondor), and reports each step: queued,
  running, completed, the node it ran on, the CPUs and memory Slurm gave
  it, and whether its output file came back. It uses a few node-minutes;
  Ctrl-C removes the job. With `--fork` it runs as a Tapis FORK job on a
  login node instead, outside Slurm, and charges nothing.

## Optional: administrator defaults

An administrator can set defaults for jobs that name nothing and whose
owners have not run `setup`, for example a site where everyone uses one
machine:

```
TAPIS_GAHP_EXEC_SYSTEM = stampede3-{tapis_user}
TAPIS_GAHP_APP_ID = htcondor-runner-{tapis_user}
```

`{tapis_user}` is each job owner's Tapis username. See [admin.md](admin.md).

## On Stampede3

- **Cores.** With `+remote_RequestCpus = 48` the job has all 48 cores of
  an `skx` node, but TACC sets `OMP_NUM_THREADS=1`, so `nproc` and OpenMP
  programs see one. Set `environment = "OMP_NUM_THREADS=48"` for OpenMP.
- **Memory.** Without `request_memory`, Tapis asks Slurm for 100 MB
  (`--mem=100M`). Stampede3 does not enforce it (nodes are whole), but
  other systems may; set `request_memory` to what the job needs.
- **Permissions.** TACC accounts create files and directories readable by
  the owner only; `tapis_gahp` also makes each job directory owner-only.
- A non-zero exit code has not been tried at TACC yet.

## Calling the API yourself

For `curl`, write a fresh access token to a file:

```
htcondor-tapis refresh --access-token-out ~/.tapis/token
curl -H "X-Tapis-Token: $(cat ~/.tapis/token)" https://tacc.tapis.io/v3/systems/stampede3-<you>
```
