package setup

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/bbockelm/tapis-gahp/tapis"
)

// Finding the user's $SCRATCH for a system that does not exist yet.
//
// A system's rootDir is fixed when it is made, and Tapis refuses HOST_EVAL
// there for a system whose keys come from TACC's key service: it needs a
// static effective user and credentials in the create request. Jobs
// resolve HOST_EVAL in the job working directory at submit, though. So a
// helper system rooted at / has jobWorkingDir HOST_EVAL($SCRATCH)/..., a
// FORK job submitted to it comes back with its directory already
// resolved, and the job is cancelled at once: its app has no archive, so
// it could not run anyway.

const (
	probeDirName    = "htcondor-root-probe"
	probeAppVersion = "1.0"
)

// HelperSystem is the id of the system DiscoverRoot uses: System with
// "-root" appended.
func (o *Options) HelperSystem() string { return o.System + "-root" }

func (o *Options) probeApp() string { return "htcondor-root-probe-" + o.User }

// DiscoverRoot finds the user's $SCRATCH on From's (or Host's) host. It
// makes, or reuses, the helper system, its SSH credential, and an app
// with no archive, and submits and cancels one FORK job.
func DiscoverRoot(ctx context.Context, c *tapis.Client, o *Options) (string, error) {
	o.Defaults()
	helper := o.HelperSystem()
	if err := ensureHelper(ctx, c, o, helper); err != nil {
		return "", err
	}
	ho := *o
	ho.System, ho.RootDir = helper, "/"
	if err := ensureAccess(ctx, c, &ho); err != nil {
		return "", err
	}
	app := o.probeApp()
	if err := ensureProbeApp(ctx, c, o, app, helper); err != nil {
		return "", err
	}
	job, err := c.SubmitJob(ctx, &tapis.SubmitRequest{
		Name:         probeDirName,
		AppID:        app,
		AppVersion:   probeAppVersion,
		Description:  "Finds $SCRATCH for htcondor-tapis setup; cancelled at once",
		ExecSystemID: helper,
		JobType:      "FORK",
		ArchiveMode:  "NEVER",
		MaxMinutes:   1,
	})
	if err != nil {
		return "", fmt.Errorf("asking Tapis for your $SCRATCH with a job on %s (or give it: TapisSetupRoot, --root): %w", helper, err)
	}
	if err := c.CancelJob(ctx, job.UUID); err != nil {
		o.logf("cancelling probe job %s: %v", job.UUID, err)
	}
	root, ok := rootFromExecDir(job.ExecSystemExecDir, job.UUID)
	if !ok {
		return "", fmt.Errorf("Tapis put the probe job in %q, which does not name your $SCRATCH; give it (TapisSetupRoot, --root)", job.ExecSystemExecDir)
	}
	o.logf("found $SCRATCH %s with a job on %s", root, helper)
	return root, nil
}

// rootFromExecDir takes $SCRATCH out of a probe job's directory,
// $SCRATCH/htcondor-root-probe/<uuid>/jobs/<uuid>.
func rootFromExecDir(dir, uuid string) (string, bool) {
	if dir == "" || uuid == "" {
		return "", false
	}
	clean := path.Clean(dir)
	suffix := "/" + probeDirName + "/" + uuid + "/jobs/" + uuid
	if !strings.HasSuffix(clean, suffix) {
		return "", false
	}
	root := strings.TrimSuffix(clean, suffix)
	if root == "" || root == "/" || !path.IsAbs(root) {
		return "", false
	}
	return root, true
}

func ensureHelper(ctx context.Context, c *tapis.Client, o *Options, helper string) error {
	var have map[string]any
	err := c.Call(ctx, http.MethodGet, "/v3/systems/"+url.PathEscape(helper), nil, &have)
	switch {
	case err == nil:
		if have["rootDir"] != "/" {
			return fmt.Errorf("system %s exists with rootDir %v, not /; remove it or give your $SCRATCH (TapisSetupRoot, --root)", helper, have["rootDir"])
		}
		return nil
	case !tapis.IsNotFound(err):
		return fmt.Errorf("reading system %s: %w", helper, err)
	}
	def := map[string]any{
		"id":                 helper,
		"description":        "Finds $SCRATCH for htcondor-tapis setup (rootDir /)",
		"systemType":         "LINUX",
		"defaultAuthnMethod": "TMS_KEYS",
		"effectiveUserId":    "${apiUserId}",
		"rootDir":            "/",
		"canExec":            true,
		"canRunBatch":        false,
		"jobRuntimes":        []map[string]any{{"runtimeType": "ZIP"}},
		"jobWorkingDir":      "HOST_EVAL($SCRATCH)/" + probeDirName + "/${JobUUID}",
	}
	if o.From == "" {
		if o.Host == "" {
			return fmt.Errorf("give --from (a system to copy) or --host")
		}
		def["host"] = o.Host
	} else {
		var from map[string]any
		if err := c.Call(ctx, http.MethodGet, "/v3/systems/"+url.PathEscape(o.From), nil, &from); err != nil {
			return fmt.Errorf("reading system %s to copy: %w", o.From, err)
		}
		for _, k := range []string{"host", "port"} {
			if v, ok := from[k]; ok && v != nil {
				def[k] = v
			}
		}
	}
	if err := c.Call(ctx, http.MethodPost, "/v3/systems?skipCredentialCheck=true", def, nil); err != nil {
		return fmt.Errorf("creating system %s: %w", helper, err)
	}
	o.logf("created system %s (host %v, rootDir /) to find $SCRATCH", helper, def["host"])
	return nil
}

func ensureProbeApp(ctx context.Context, c *tapis.Client, o *Options, app, helper string) error {
	if _, err := c.GetApp(ctx, app, probeAppVersion); err == nil {
		return nil
	} else if !tapis.IsNotFound(err) {
		return fmt.Errorf("reading app %s: %w", app, err)
	}
	def := map[string]any{
		"id":          app,
		"version":     probeAppVersion,
		"description": "Finds $SCRATCH for htcondor-tapis setup; never runs (it has no archive)",
		"runtime":     "ZIP",
		"jobType":     "FORK",
		// Nothing is at this path: the job is cancelled before it would
		// be fetched.
		"containerImage": "tapis://" + helper + "/" + probeDirName + "/no-archive.tgz",
		"jobAttributes":  map[string]any{"execSystemId": helper},
	}
	if err := c.Call(ctx, http.MethodPost, "/v3/apps", def, nil); err != nil {
		return fmt.Errorf("creating app %s: %w", app, err)
	}
	o.logf("registered app %s %s to find $SCRATCH", app, probeAppVersion)
	return nil
}
