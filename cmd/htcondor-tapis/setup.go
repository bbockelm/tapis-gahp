package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/bbockelm/tapis-gahp/internal/runnerapp"
	"github.com/bbockelm/tapis-gahp/internal/setup"
	"github.com/bbockelm/tapis-gahp/tapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
	"github.com/bbockelm/tapis-gahp/tapiscred/credd"
)

// setupClient is a Tapis client authenticated with the stored credential,
// or (test tenants only) a password from a file.
type setupClient struct {
	where         *storeFlags
	baseURL, user *string
	passwordFile  *string
}

func addSetupClientFlags(fs *flag.FlagSet) *setupClient {
	return &setupClient{
		where:        addStoreFlags(fs),
		baseURL:      fs.String("base-url", "", "tenant URL (default: the stored credential's)"),
		user:         fs.String("username", "", "test tenants: password grant user, with --password-file"),
		passwordFile: fs.String("password-file", "", "test tenants: file holding the password"),
	}
}

// jobCredential is how a job names the credential this command used.
type jobCredential struct {
	// Submit are the submit-file lines naming it.
	Submit []string
	// Config are the HTCondor configuration lines making it the default.
	Config []string
}

// homeRelative writes p as $ENV(HOME)/... when it is under the home
// directory, so a submit file works for whoever submits it.
func homeRelative(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return p
	}
	if home, err := os.UserHomeDir(); err == nil {
		if rel, err := filepath.Rel(home, abs); err == nil && !strings.HasPrefix(rel, "..") {
			return "$ENV(HOME)/" + filepath.ToSlash(rel)
		}
	}
	return abs
}

// client returns the client, the tenant URL, the Tapis username, and how a
// job names this credential.
func (s *setupClient) client(ctx context.Context) (*tapis.Client, string, string, *jobCredential, error) {
	if *s.passwordFile != "" {
		if *s.baseURL == "" || *s.user == "" {
			return nil, "", "", nil, errors.New("--password-file needs --base-url and --username")
		}
		pw, err := os.ReadFile(*s.passwordFile)
		if err != nil {
			return nil, "", "", nil, err
		}
		c := tapis.New(*s.baseURL, nil)
		c.Tokens = &tapis.PasswordTokenSource{Client: tapis.New(*s.baseURL, nil), Username: *s.user, Password: strings.TrimSpace(string(pw))}
		return c, c.BaseURL, *s.user, &jobCredential{
			Submit: []string{"# (test tenants: the password grant is configured by the administrator)"},
			Config: []string{"TAPIS_GAHP_USERNAME = " + *s.user, "TAPIS_GAHP_PASSWORD_FILE = " + *s.passwordFile},
		}, nil
	}
	st, err := s.where.store()
	if err != nil {
		return nil, "", "", nil, err
	}
	b, err := st.Load(ctx)
	if err != nil {
		return nil, "", "", nil, fmt.Errorf("%w (run `htcondor-tapis login` first)", err)
	}
	base := b.BaseURL
	if *s.baseURL != "" && strings.TrimRight(*s.baseURL, "/") != strings.TrimRight(base, "/") {
		return nil, "", "", nil, fmt.Errorf("the stored credential is for %s, not %s", base, *s.baseURL)
	}
	user := b.Username
	if user == "" {
		user = tapiscred.JWTUsername(b.AccessToken)
	}
	c := tapis.New(base, &tapiscred.Source{Store: st, BaseURL: base})
	jc := &jobCredential{}
	if *s.where.credd {
		service := ""
		if cs, ok := st.(*credd.Store); ok {
			service = cs.Service
		}
		if service == "" {
			service = credd.DefaultService
		}
		if service != credd.DefaultService {
			jc.Submit = append(jc.Submit, fmt.Sprintf("+remote_TapisCreddService = %q", service))
		}
		if *s.where.handle != "" {
			jc.Submit = append(jc.Submit, fmt.Sprintf("+remote_TapisCreddHandle  = %q", *s.where.handle))
		} else {
			jc.Submit = append(jc.Submit, fmt.Sprintf("+remote_TapisCreddService = %q", service))
		}
		jc.Config = []string{"TAPIS_GAHP_USE_CREDD = true"}
	} else {
		jc.Submit = []string{fmt.Sprintf("+remote_TapisTokenFile    = %q", homeRelative(*s.where.path))}
		jc.Config = []string{"TAPIS_GAHP_CREDENTIAL_FILE = " + homeRelative(*s.where.path)}
	}
	return c, base, user, jc, nil
}

// setupRecord is what setup made, for verify to check by default.
type setupRecord struct {
	BaseURL    string `json:"base_url"`
	System     string `json:"system"`
	App        string `json:"app"`
	AppVersion string `json:"app_version"`
}

func setupRecordPath() string {
	return filepath.Join(filepath.Dir(defaultBundlePath()), "setup.json")
}

func saveSetupRecord(r setupRecord) error {
	p := setupRecordPath()
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return tapiscred.WriteFileAtomic(p, append(b, '\n'), 0o644)
}

func loadSetupRecord() (*setupRecord, bool) {
	b, err := os.ReadFile(setupRecordPath())
	if err != nil {
		return nil, false
	}
	var r setupRecord
	if json.Unmarshal(b, &r) != nil || r.System == "" {
		return nil, false
	}
	return &r, true
}

func setupCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("setup", flag.ExitOnError)
	sc := addSetupClientFlags(fs)
	from := fs.String("from", "", "system to copy host, scheduler and queues from (e.g. stampede3-tapis)")
	host := fs.String("host", "", "host for a new system with no record to copy (test tenants)")
	system := fs.String("system", "", "execution system id (default: <from without -tapis>-<you>)")
	root := fs.String("root", "", "the system's rootDir: your scratch directory ($SCRATCH)")
	queue := fs.String("queue", "", "default logical queue (default: the copied system's)")
	app := fs.String("app", "", "runner app id (default htcondor-runner-<you>)")
	project := fs.String("project", "", "allocation charge code for the example submit file (batch_project)")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, `usage: htcondor-tapis setup --from SYSTEM --root DIR [flags]

Prepares a Tapis tenant for tapis_gahp, for you: an execution system that
runs plain (non-container) jobs, copied from SYSTEM; your SSH credential on
it, from TACC's key service; and the runner app. Steps already done are
left alone, so it can be run again. Log in once first (htcondor-tapis login),
and log in to the host once over SSH so your account exists.

It prints a complete submit file using what it made (progress goes to
stderr), so you can save it and submit it:

  htcondor-tapis setup --from stampede3-tapis --root $SCRATCH --project <charge code> > hello.sub
  condor_submit hello.sub

flags:`)
		fs.PrintDefaults()
	}
	_ = fs.Parse(args)
	if (*from == "") == (*host == "") || *root == "" {
		fs.Usage()
		return errors.New("give --root and one of --from or --host")
	}
	c, base, user, cred, err := sc.client(ctx)
	if err != nil {
		return err
	}
	res, err := setup.Run(ctx, c, setup.Options{
		User: user, System: *system, From: *from, Host: *host, RootDir: *root, Queue: *queue, App: *app, Log: os.Stderr,
	})
	if err != nil {
		return err
	}
	if err := saveSetupRecord(setupRecord{BaseURL: base, System: res.System, App: res.App, AppVersion: res.AppVersion}); err != nil {
		fmt.Fprintln(os.Stderr, "warning: recording the setup for verify:", err)
	}
	writeSubmitFile(os.Stdout, base, cred, res, *project)
	fmt.Fprintln(os.Stderr, "\nCheck it all with: htcondor-tapis verify")
	return nil
}

// writeSubmitFile prints a complete submit file for res. It assumes nothing
// of the HTCondor configuration but TAPIS_GAHP.
func writeSubmitFile(w io.Writer, base string, cred *jobCredential, res *setup.Result, project string) {
	queue := res.DefaultQueue
	cores := 0
	var names []string
	for _, q := range res.Queues {
		names = append(names, q.Name)
		if q.Name == queue {
			cores = q.MaxCoresPerNode
		}
	}
	if project == "" {
		project = "<your allocation's charge code>"
	}
	fmt.Fprintf(w, `# A job on %s through Tapis (%s), made by htcondor-tapis setup.
# It needs nothing from the HTCondor configuration but TAPIS_GAHP, which
# the tapis-gahp package sets. Replace the executable with your own script
# (it is sent with the job) and add transfer_input_files and
# transfer_output_files as usual.
universe      = grid
grid_resource = batch tapis

executable          = /bin/hostname
transfer_executable = false
output = hello.out
error  = hello.err
log    = hello.log

# Where and as whom: the tenant, your credential, your system and app.
+remote_TapisBaseUrl      = %q
`, res.System, base, base)
	for _, l := range cred.Submit {
		fmt.Fprintln(w, l)
	}
	fmt.Fprintf(w, `+remote_TapisExecSystemId = %q
+remote_TapisAppId        = %q

# The batch job.
`, res.System, res.App)
	// Submit files allow comments only on lines of their own.
	if len(names) > 0 {
		fmt.Fprintf(w, "# The system's queues: %s.\nbatch_queue   = %s\n", strings.Join(names, ", "), queue)
	}
	fmt.Fprintf(w, "batch_project = %s\n", project)
	fmt.Fprintln(w, "# Seconds.\nbatch_runtime = 600")
	if cores > 1 {
		fmt.Fprintf(w, "# Cores per node; without it the job gets one core of a node charged in full.\n+remote_RequestCpus = %d\n", cores)
	}
	fmt.Fprintln(w, "queue")
	fmt.Fprintf(w, `
# Optional, for an administrator: the same values as defaults in the
# HTCondor configuration let jobs leave out the +remote_Tapis lines above.
#   TAPIS_GAHP_BASE_URL = %s
`, base)
	for _, l := range cred.Config {
		fmt.Fprintf(w, "#   %s\n", l)
	}
	fmt.Fprintf(w, "#   TAPIS_GAHP_EXEC_SYSTEM = %s\n#   TAPIS_GAHP_APP_ID = %s\n", res.System, res.App)
}

func appCmd(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] != "register" {
		return errors.New("usage: htcondor-tapis app register --system SYSTEM [--app ID]")
	}
	fs := flag.NewFlagSet("app register", flag.ExitOnError)
	sc := addSetupClientFlags(fs)
	system := fs.String("system", "", "execution system to register the app on")
	app := fs.String("app", "", "app id (default htcondor-runner-<you>)")
	_ = fs.Parse(args[1:])
	if *system == "" {
		return errors.New("--system is required")
	}
	c, _, user, _, err := sc.client(ctx)
	if err != nil {
		return err
	}
	o := setup.Options{User: user, System: *system, App: *app, Log: os.Stderr}
	if err := setup.RegisterApp(ctx, c, &o); err != nil {
		return err
	}
	fmt.Printf("+remote_TapisAppId = %q    # app version %s\n", o.App, runnerapp.Version)
	return nil
}
