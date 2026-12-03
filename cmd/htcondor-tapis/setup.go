package main

import (
	"context"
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
	// Default is set when the GAHP finds this credential by itself: the
	// owner's ~/.tapis/credential.json.
	Default bool
	// Attrs are the job attributes naming it (without "+remote_").
	Attrs map[string]string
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
	jc := &jobCredential{Attrs: map[string]string{}}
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
			jc.Attrs["TapisCreddHandle"] = *s.where.handle
		} else {
			jc.Submit = append(jc.Submit, fmt.Sprintf("+remote_TapisCreddService = %q", service))
		}
		jc.Attrs["TapisCreddService"] = service
		jc.Config = []string{"TAPIS_GAHP_USE_CREDD = true"}
	} else {
		jc.Submit = []string{fmt.Sprintf("+remote_TapisTokenFile    = %q", homeRelative(*s.where.path))}
		jc.Default = homeRelative(*s.where.path) == "$ENV(HOME)/.tapis/credential.json"
		if abs, err := filepath.Abs(*s.where.path); err == nil {
			jc.Attrs["TapisTokenFile"] = abs
		}
		jc.Config = []string{"TAPIS_GAHP_CREDENTIAL_FILE = " + homeRelative(*s.where.path)}
	}
	return c, base, user, jc, nil
}

func setupCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("setup", flag.ExitOnError)
	sc := addSetupClientFlags(fs)
	from := fs.String("from", "", "system to copy host, scheduler and queues from (e.g. stampede3-tapis)")
	host := fs.String("host", "", "host for a new system with no record to copy (test tenants)")
	system := fs.String("system", "", "execution system id (default: <from without -tapis>-<you>)")
	root := fs.String("root", "", "the system's rootDir: your scratch directory (default: an existing system's, else your $SCRATCH, found with a job on SYSTEM's host)")
	queue := fs.String("queue", "", "default logical queue (default: the copied system's)")
	app := fs.String("app", "", "runner app id (default htcondor-runner-<you>)")
	project := fs.String("project", "", "allocation charge code for the example submit file (batch_project)")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, `usage: htcondor-tapis setup --from SYSTEM [--root DIR] [flags]

Prepares a Tapis tenant for tapis_gahp, for you: an execution system that
runs plain (non-container) jobs, copied from SYSTEM; your SSH credential on
it, from TACC's key service; and the runner app. Steps already done are
left alone, so it can be run again. Log in once first (htcondor-tapis login),
and log in to the host once over SSH so your account exists.

Without --root, a new system is rooted at your $SCRATCH, which Tapis
resolves for a job on a helper system, SYSTEM-<you>-root, rooted at /.

It prints a complete submit file using what it made (progress goes to
stderr), so you can save it and submit it:

  htcondor-tapis setup --from stampede3-tapis --project <charge code> > hello.sub
  condor_submit hello.sub

flags:`)
		fs.PrintDefaults()
	}
	_ = fs.Parse(args)
	if (*from == "") == (*host == "") {
		fs.Usage()
		return errors.New("give one of --from or --host")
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
	if err := setup.SaveRecord(setup.RecordPath(), setup.Record{BaseURL: base, System: res.System, App: res.App, AppVersion: res.AppVersion}); err != nil {
		fmt.Fprintln(os.Stderr, "warning: recording the setup for verify:", err)
	}
	writeSubmitFile(os.Stdout, base, cred, res, *project)
	fmt.Fprintln(os.Stderr, "\nCheck it all with: htcondor-tapis verify")
	return nil
}

// writeSubmitFile prints a complete submit file for res. It assumes nothing
// of the HTCondor configuration but TAPIS_GAHP: on this access point the
// GAHP finds the owner's credential (~/.tapis/credential.json) and the system
// and app setup recorded (~/.tapis/setup.json) by itself.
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
	fmt.Fprintf(w, `# A job on %s through Tapis (%s), made by htcondor-tapis setup.
# Replace the executable with your own script (it is sent with the job) and
# add transfer_input_files and transfer_output_files as usual.
universe      = grid
grid_resource = batch tapis

executable          = /bin/hostname
transfer_executable = false
output = hello.out
error  = hello.err
log    = hello.log

`, res.System, base)
	// Submit files allow comments only on lines of their own.
	if len(names) > 0 {
		fmt.Fprintf(w, "# The system's queues: %s.\nbatch_queue   = %s\n", strings.Join(names, ", "), queue)
	}
	if project != "" {
		fmt.Fprintf(w, "batch_project = %s\n", project)
	} else {
		fmt.Fprintln(w, "# Your allocation's charge code (sbatch --account); needed if you have more than one.\n# batch_project = <charge code>")
	}
	fmt.Fprintln(w, "# Seconds.\nbatch_runtime = 600")
	if cores > 1 {
		fmt.Fprintf(w, "# Cores per node; without it the job gets one core of a node charged in full.\n+remote_RequestCpus = %d\n", cores)
	}
	if !cred.Default {
		fmt.Fprintf(w, "\n# Your credential.\n+remote_TapisBaseUrl      = %q\n", base)
		for _, l := range cred.Submit {
			fmt.Fprintln(w, l)
		}
	}
	fmt.Fprintf(w, `
# On this access point, tapis_gahp finds your credential and the system and
# app setup made (in ~/.tapis) by itself. To submit from elsewhere, or to
# use another system, name them:
#   +remote_TapisTokenFile    = "$ENV(HOME)/.tapis/credential.json"
#   +remote_TapisExecSystemId = %q
#   +remote_TapisAppId        = %q
queue
`, res.System, res.App)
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
