package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/bbockelm/tapis-gahp/internal/runnerapp"
	"github.com/bbockelm/tapis-gahp/internal/setup"
	"github.com/bbockelm/tapis-gahp/tapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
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

// client returns the client, the tenant URL and the Tapis username, and
// describes how tapis_gahp should find this credential.
func (s *setupClient) client(ctx context.Context) (*tapis.Client, string, string, string, error) {
	if *s.passwordFile != "" {
		if *s.baseURL == "" || *s.user == "" {
			return nil, "", "", "", errors.New("--password-file needs --base-url and --username")
		}
		pw, err := os.ReadFile(*s.passwordFile)
		if err != nil {
			return nil, "", "", "", err
		}
		c := tapis.New(*s.baseURL, nil)
		c.Tokens = &tapis.PasswordTokenSource{Client: tapis.New(*s.baseURL, nil), Username: *s.user, Password: strings.TrimSpace(string(pw))}
		return c, c.BaseURL, *s.user, "TAPIS_GAHP_USERNAME = " + *s.user + "\nTAPIS_GAHP_PASSWORD_FILE = " + *s.passwordFile, nil
	}
	st, err := s.where.store()
	if err != nil {
		return nil, "", "", "", err
	}
	b, err := st.Load(ctx)
	if err != nil {
		return nil, "", "", "", fmt.Errorf("%w (run `htcondor-tapis login` first)", err)
	}
	base := b.BaseURL
	if *s.baseURL != "" && strings.TrimRight(*s.baseURL, "/") != strings.TrimRight(base, "/") {
		return nil, "", "", "", fmt.Errorf("the stored credential is for %s, not %s", base, *s.baseURL)
	}
	user := b.Username
	if user == "" {
		user = tapiscred.JWTUsername(b.AccessToken)
	}
	c := tapis.New(base, &tapiscred.Source{Store: st, BaseURL: base})
	gahpCred := "TAPIS_GAHP_CREDENTIAL_FILE = " + *s.where.path
	if *s.where.credd {
		gahpCred = "TAPIS_GAHP_USE_CREDD = true"
		if *s.where.handle != "" {
			gahpCred = "# per job: +remote_TapisCreddHandle = \"" + *s.where.handle + "\""
		}
	}
	return c, base, user, gahpCred, nil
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
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, `usage: htcondor-tapis setup --from SYSTEM --root DIR [flags]

Prepares a Tapis tenant for tapis_gahp, for you: an execution system that
runs plain (non-container) jobs, copied from SYSTEM; your SSH credential on
it, from TACC's key service; and the runner app. Steps already done are
left alone, so it can be run again. Log in once first (htcondor-tapis login),
and log in to the host once over SSH so your account exists.

  htcondor-tapis setup --from stampede3-tapis --root $SCRATCH

flags:`)
		fs.PrintDefaults()
	}
	_ = fs.Parse(args)
	if (*from == "") == (*host == "") || *root == "" {
		fs.Usage()
		return errors.New("give --root and one of --from or --host")
	}
	c, base, user, gahpCred, err := sc.client(ctx)
	if err != nil {
		return err
	}
	res, err := setup.Run(ctx, c, setup.Options{
		User: user, System: *system, From: *from, Host: *host, RootDir: *root, Queue: *queue, App: *app, Log: os.Stderr,
	})
	if err != nil {
		return err
	}
	fmt.Printf(`
# HTCondor configuration for tapis_gahp:
TAPIS_GAHP = /usr/libexec/condor/tapis_gahp
TAPIS_GAHP_BASE_URL = %s
%s
TAPIS_GAHP_EXEC_SYSTEM = %s
TAPIS_GAHP_APP_ID = %s
TAPIS_GAHP_APP_VERSION = %s
TAPIS_GAHP_STAGING_DIR = htcondor-jobs

# or per job (+remote_ attributes), e.g. on a GlideinWMS factory entry:
#   +remote_TapisBaseUrl = "%s"
#   +remote_TapisExecSystemId = "%s"
#   +remote_TapisAppId = "%s"
`, base, gahpCred, res.System, res.App, res.AppVersion, base, res.System, res.App)
	return nil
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
	fmt.Printf("TAPIS_GAHP_APP_ID = %s\nTAPIS_GAHP_APP_VERSION = %s\n", o.App, runnerapp.Version)
	return nil
}
