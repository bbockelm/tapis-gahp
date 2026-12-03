// Package setup prepares a Tapis tenant for tapis_gahp, for one user:
// an execution system that runs plain (ZIP) jobs, the user's SSH
// credential on it, and the runner app. Every step checks first and
// changes nothing that is already right, so it can be run again.
package setup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/bbockelm/tapis-gahp/internal/runnerapp"
	"github.com/bbockelm/tapis-gahp/tapis"
)

// Options say what to set up.
type Options struct {
	// User is the Tapis username.
	User string
	// System is the execution system's id (default <From without
	// "-tapis">-<User>).
	System string
	// From is a system to copy the host, scheduler and queues from (e.g.
	// TACC's stampede3-tapis). Host is used instead for a new system on a
	// host with no such record (test tenants).
	From string
	Host string
	// RootDir is the system's rootDir: the user's scratch, so job and app
	// paths stay inside it. Empty takes an existing system's, or, for a
	// new system, the $SCRATCH DiscoverRoot finds.
	RootDir string
	// Queue is the default logical queue (default: From's).
	Queue string
	// App is the runner app's id (default htcondor-runner-<User>).
	App string
	// Log receives one line per step.
	Log io.Writer
}

// Result is what a job names to run on the system.
type Result struct {
	BaseURL, System, App, AppVersion string
	// Queues are the system's logical queues; DefaultQueue is its default.
	Queues       []Queue
	DefaultQueue string
}

// Queue is a logical queue of the system.
type Queue struct {
	Name            string
	MaxCoresPerNode int
	MaxMinutes      int
}

func (o *Options) logf(format string, args ...any) {
	if o.Log != nil {
		fmt.Fprintf(o.Log, format+"\n", args...)
	}
}

// Defaults fills in System and App.
func (o *Options) Defaults() {
	if o.System == "" && o.From != "" {
		o.System = strings.TrimSuffix(o.From, "-tapis") + "-" + o.User
	}
	if o.App == "" {
		o.App = "htcondor-runner-" + o.User
	}
}

// Run does every step: system, credential, access check, app.
func Run(ctx context.Context, c *tapis.Client, o Options) (*Result, error) {
	o.Defaults()
	if o.User == "" || o.System == "" {
		return nil, errors.New("setup needs the user and a system (or --from)")
	}
	if err := ensureSystem(ctx, c, &o); err != nil {
		return nil, err
	}
	if err := ensureAccess(ctx, c, &o); err != nil {
		return nil, err
	}
	if err := RegisterApp(ctx, c, &o); err != nil {
		return nil, err
	}
	res := &Result{BaseURL: c.BaseURL, System: o.System, App: o.App, AppVersion: runnerapp.Version}
	var sys map[string]any
	if err := c.Call(ctx, http.MethodGet, "/v3/systems/"+url.PathEscape(o.System), nil, &sys); err == nil {
		res.DefaultQueue, _ = sys["batchDefaultLogicalQueue"].(string)
		qs, _ := sys["batchLogicalQueues"].([]any)
		for _, q := range qs {
			m, _ := q.(map[string]any)
			name, _ := m["name"].(string)
			if name == "" {
				continue
			}
			cores, _ := m["maxCoresPerNode"].(float64)
			mins, _ := m["maxMinutes"].(float64)
			res.Queues = append(res.Queues, Queue{Name: name, MaxCoresPerNode: int(cores), MaxMinutes: int(mins)})
		}
	}
	return res, nil
}

func ensureSystem(ctx context.Context, c *tapis.Client, o *Options) error {
	var have map[string]any
	err := c.Call(ctx, http.MethodGet, "/v3/systems/"+url.PathEscape(o.System), nil, &have)
	switch {
	case err == nil:
		return checkSystem(have, o)
	case !tapis.IsNotFound(err):
		return fmt.Errorf("reading system %s: %w", o.System, err)
	}
	if o.RootDir == "" {
		root, err := DiscoverRoot(ctx, c, o)
		if err != nil {
			return err
		}
		o.RootDir = root
	}
	def, err := systemDefinition(ctx, c, o)
	if err != nil {
		return err
	}
	if err := c.Call(ctx, http.MethodPost, "/v3/systems?skipCredentialCheck=true", def, nil); err != nil {
		return fmt.Errorf("creating system %s: %w", o.System, err)
	}
	o.logf("created system %s (host %v, rootDir %s)", o.System, def["host"], o.RootDir)
	return nil
}

// systemDefinition copies From's host, port, scheduler and queues, and sets
// what tapis_gahp needs: plain ZIP jobs, no scheduler profile, and TMS keys
// for a login with no password.
func systemDefinition(ctx context.Context, c *tapis.Client, o *Options) (map[string]any, error) {
	def := map[string]any{
		"id":                 o.System,
		"description":        "HTCondor tapis_gahp jobs (plain, non-container)",
		"systemType":         "LINUX",
		"defaultAuthnMethod": "TMS_KEYS",
		"effectiveUserId":    "${apiUserId}",
		"rootDir":            o.RootDir,
		"canExec":            true,
		"canRunBatch":        true,
		"jobRuntimes":        []map[string]any{{"runtimeType": "ZIP"}},
		"batchScheduler":     "SLURM",
	}
	if o.From == "" {
		if o.Host == "" {
			return nil, errors.New("give --from (a system to copy) or --host")
		}
		def["host"] = o.Host
		def["jobWorkingDir"] = "workdir"
		q := o.Queue
		if q == "" {
			q = "normal"
		}
		def["batchLogicalQueues"] = []map[string]any{{"name": q, "hpcQueueName": q}}
		def["batchDefaultLogicalQueue"] = q
		return def, nil
	}
	var from map[string]any
	if err := c.Call(ctx, http.MethodGet, "/v3/systems/"+url.PathEscape(o.From), nil, &from); err != nil {
		return nil, fmt.Errorf("reading system %s to copy: %w", o.From, err)
	}
	for _, k := range []string{"host", "port", "batchScheduler", "batchLogicalQueues", "batchDefaultLogicalQueue", "jobWorkingDir"} {
		if v, ok := from[k]; ok && v != nil {
			def[k] = v
		}
	}
	if o.Queue != "" {
		def["batchDefaultLogicalQueue"] = o.Queue
	}
	return def, nil
}

// checkSystem refuses an existing system that cannot run tapis_gahp's
// jobs, naming what to change, rather than changing someone's system.
func checkSystem(sys map[string]any, o *Options) error {
	var problems []string
	zip := false
	if rts, ok := sys["jobRuntimes"].([]any); ok {
		for _, rt := range rts {
			if m, ok := rt.(map[string]any); ok && m["runtimeType"] == "ZIP" {
				zip = true
			}
		}
	}
	if !zip {
		problems = append(problems, "it has no ZIP job runtime")
	}
	if sys["canRunBatch"] != true {
		problems = append(problems, "canRunBatch is not true")
	}
	root, _ := sys["rootDir"].(string)
	if o.RootDir == "" {
		o.RootDir = root
	} else if root != o.RootDir && strings.TrimRight(root, "/") != strings.TrimRight(o.RootDir, "/") {
		problems = append(problems, fmt.Sprintf("its rootDir is %v, not %s", sys["rootDir"], o.RootDir))
	}
	if len(problems) > 0 {
		return fmt.Errorf("system %s exists but %s; fix it or choose another --system", o.System, strings.Join(problems, "; "))
	}
	o.logf("system %s exists", o.System)
	return nil
}

// noSession is Tapis failing to open an SSH session to the host.
func noSession(err error) bool {
	var ae *tapis.APIError
	return errors.As(err, &ae) && strings.Contains(ae.Message, "UNABLE_TO_ESTABLISH_SESSION")
}

func missingCredential(err error) bool {
	var ae *tapis.APIError
	return errors.As(err, &ae) && (strings.Contains(ae.Message, "MISSING_CREDENTIALS") || strings.Contains(ae.Message, "CRED_NOT_FOUND"))
}

// ensureAccess lists the root directory, creating the user's TMS
// credential first if the system has none.
// How long ensureAccess waits, doubling, for a new credential to be
// used: about two minutes in all.
var (
	credentialWait    = 2 * time.Second
	credentialWaitMax = 64 * time.Second
)

func ensureAccess(ctx context.Context, c *tapis.Client, o *Options) error {
	_, err := c.ListFiles(ctx, o.System, "")
	if err == nil {
		o.logf("Tapis can reach %s as %s", o.System, o.User)
		return nil
	}
	if !missingCredential(err) {
		return fmt.Errorf("listing %s on %s: %w", o.RootDir, o.System, err)
	}
	p := "/v3/systems/credential/" + url.PathEscape(o.System) + "/user/" + url.PathEscape(o.User) + "?createTmsKeys=true"
	if err := c.Call(ctx, http.MethodPost, p, map[string]any{}, nil); err != nil {
		return fmt.Errorf("creating your SSH credential on %s with TACC's key service (the system's defaultAuthnMethod must be TMS_KEYS, and your account on the host must exist: log in once over SSH): %w", o.System, err)
	}
	o.logf("created an SSH credential for %s on %s", o.User, o.System)
	// Tapis can go on failing for a minute or two after one is made:
	// "missing credentials", having just failed without it, then no SSH
	// session until TACC's key service has put the key on the host.
	for wait := credentialWait; ; wait *= 2 {
		_, err = c.ListFiles(ctx, o.System, "")
		if err == nil || !missingCredential(err) && !noSession(err) || wait > credentialWaitMax {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	if err != nil {
		return fmt.Errorf("listing %s on %s with the new credential: %w", o.RootDir, o.System, err)
	}
	o.logf("Tapis can reach %s as %s", o.System, o.User)
	return nil
}

// createApp creates an app version, or undeletes it: Tapis keeps a
// deleted app, which it does not show but will not create again.
func createApp(ctx context.Context, c *tapis.Client, def map[string]any) error {
	err := c.Call(ctx, http.MethodPost, "/v3/apps", def, nil)
	var ae *tapis.APIError
	if !errors.As(err, &ae) || ae.StatusCode != http.StatusConflict || !strings.Contains(ae.Message, "APP_EXISTS") {
		return err
	}
	id, _ := def["id"].(string)
	if uerr := c.Call(ctx, http.MethodPost, "/v3/apps/"+url.PathEscape(id)+"/undelete", nil, nil); uerr != nil {
		return fmt.Errorf("%w; undeleting it: %v", err, uerr)
	}
	return nil
}

// RegisterApp uploads the runner app's archive to apps/ on the system and
// creates the app, unless this version already exists.
func RegisterApp(ctx context.Context, c *tapis.Client, o *Options) error {
	o.Defaults()
	if _, err := c.GetApp(ctx, o.App, runnerapp.Version); err == nil {
		o.logf("app %s %s exists", o.App, runnerapp.Version)
		return nil
	} else if !tapis.IsNotFound(err) {
		return fmt.Errorf("reading app %s: %w", o.App, err)
	}
	archive := path.Join("apps", o.App+"-"+runnerapp.Version+".tgz")
	if err := c.UploadBytes(ctx, o.System, archive, runnerapp.Archive()); err != nil {
		return fmt.Errorf("uploading the app archive to %s: %w", o.System, err)
	}
	if err := createApp(ctx, c, runnerapp.Definition(o.App, o.System, archive)); err != nil {
		return fmt.Errorf("creating app %s: %w", o.App, err)
	}
	o.logf("registered app %s %s (archive %s on %s)", o.App, runnerapp.Version, archive, o.System)
	return nil
}
