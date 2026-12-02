// Command htcondor-tapis is the user's tool for tapis_gahp: it keeps a
// refreshable Tapis credential, and prepares a tenant for tapis_gahp.
//
//	htcondor-tapis create-client --base-url URL   # once: paste a token from URL/v3/oauth2/webapp
//	htcondor-tapis login                          # device flow with the saved client
//	htcondor-tapis login --credd [--credd-handle H]  # keep the credential in the HTCondor credd
//	htcondor-tapis setup --from stampede3-tapis --root $SCRATCH   # system, SSH credential, app
//	htcondor-tapis app register --system ID       # just the runner app
//	htcondor-tapis verify                         # check it all, change nothing
//	htcondor-tapis test [--project P]             # run a small job through tapis_gahp
//	htcondor-tapis refresh --access-token-out /path/token [--daemon]
//	htcondor-tapis show
//	htcondor-tapis revoke
//
// The credential bundle (client, refresh token, access token) defaults to
// ~/.tapis/credential.json, mode 0600. tapis_gahp (the GAHP itself, in
// /usr/libexec/condor) uses the bundle (TAPIS_GAHP_CREDENTIAL_FILE, or
// +remote_TapisTokenFile), the credd copy (TAPIS_GAHP_USE_CREDD), or the
// access-token file refresh writes (TAPIS_GAHP_TOKEN_FILE).
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/term"

	"github.com/htcondor/golang-htcondor/config"

	"github.com/bbockelm/tapis-gahp/tapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
	"github.com/bbockelm/tapis-gahp/tapiscred/credd"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: htcondor-tapis <command> [flags]

commands:
  create-client  create an OAuth client, using an access token from the
                 tenant's login page (<base-url>/v3/oauth2/webapp)
  login          obtain a refreshable credential: device flow (approve in a
                 browser), or the password grant with --password-file;
                 --credd stores it in the HTCondor credd instead of a file
  setup          prepare the tenant: an execution system for plain jobs,
                 your SSH credential on it, and the runner app
  app register   register the runner app on a system
  verify         check, changing nothing, that tapis_gahp can run your jobs
  test           run one small job through tapis_gahp and report each step
  refresh        refresh the credential and write the access token
  show           show the credential's identity and expiry (no secrets)
  revoke         revoke the credential's tokens and delete it

Run "htcondor-tapis <command> -h" for flags.`)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	// The credd client's CEDAR stack logs through the default logger.
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var err error
	switch os.Args[1] {
	case "create-client":
		err = createClient(ctx, os.Args[2:])
	case "login":
		err = login(ctx, os.Args[2:])
	case "refresh":
		err = refresh(ctx, os.Args[2:])
	case "show":
		err = show(ctx, os.Args[2:])
	case "revoke":
		err = revoke(ctx, os.Args[2:])
	case "setup":
		err = setupCmd(ctx, os.Args[2:])
	case "app":
		err = appCmd(ctx, os.Args[2:])
	case "verify":
		err = verifyCmd(ctx, os.Args[2:])
	case "test":
		err = testCmd(ctx, os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "htcondor-tapis:", err)
		os.Exit(1)
	}
}

func defaultBundlePath() string {
	if p := os.Getenv("TAPIS_CREDENTIAL_FILE"); p != "" {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "tapis-credential.json"
	}
	return filepath.Join(home, ".tapis", "credential.json")
}

func readSecret(prompt, file string) (string, error) {
	if file != "" {
		b, err := os.ReadFile(file)
		return strings.TrimSpace(string(b)), err
	}
	fmt.Fprint(os.Stderr, prompt)
	if term.IsTerminal(int(os.Stdin.Fd())) {
		b, err := term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Fprintln(os.Stderr)
		return string(b), err
	}
	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	return strings.TrimSpace(line), err
}

// storeFlags select where the bundle lives: a file, or the credd.
type storeFlags struct {
	path    *string
	credd   *bool
	service *string
	handle  *string
}

func addStoreFlags(fs *flag.FlagSet) *storeFlags {
	return &storeFlags{
		path:    fs.String("credential", defaultBundlePath(), "credential bundle file (0600)"),
		credd:   fs.Bool("credd", false, "keep the credential in the HTCondor credd instead of a file"),
		service: fs.String("credd-service", "", "credd service name (default: TAPIS_GAHP_CREDD_SERVICE from the HTCondor configuration, else "+credd.DefaultService+")"),
		handle:  fs.String("credd-handle", "", "credd handle, to keep several credentials (e.g. one per GlideinWMS frontend); jobs name it with +remote_TapisCreddHandle"),
	}
}

func (f *storeFlags) store() (tapiscred.Store, error) {
	if !*f.credd {
		return tapiscred.FileStore{Path: *f.path}, nil
	}
	cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "TOOL"})
	if err != nil {
		return nil, fmt.Errorf("reading the HTCondor configuration to find the credd: %w", err)
	}
	service := *f.service
	if service == "" {
		if v, ok := cfg.Get("TAPIS_GAHP_CREDD_SERVICE"); ok {
			service = strings.TrimSpace(v)
		}
	}
	return &credd.Store{Service: service, Handle: *f.handle, Config: cfg}, nil
}

// savedClient is the OAuth client create-client stores for login to use.
type savedClient struct {
	BaseURL   string `json:"base_url"`
	ClientID  string `json:"client_id"`
	ClientKey string `json:"client_key"`
}

func defaultClientPath() string {
	return filepath.Join(filepath.Dir(defaultBundlePath()), "client.json")
}

// createClient registers an OAuth client with an access token the user got
// from the tenant's own login page (the Tapis Token Web App,
// <tenant>/v3/oauth2/webapp), so no password ever passes through this tool.
func createClient(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("create-client", flag.ExitOnError)
	base := fs.String("base-url", os.Getenv("TAPIS_BASE_URL"), "Tapis tenant URL")
	out := fs.String("client-file", defaultClientPath(), "where to save the client id and key (0600)")
	tokFile := fs.String("access-token-file", "", "file holding an access token from <base-url>/v3/oauth2/webapp (default: prompt)")
	_ = fs.Parse(args)
	if *base == "" {
		return errors.New("--base-url is required")
	}
	if *tokFile == "" {
		fmt.Fprintf(os.Stderr, "Log in at %s/v3/oauth2/webapp in your browser and copy the access token it shows.\n", strings.TrimRight(*base, "/"))
	}
	tok, err := readSecret("Access token (input hidden): ", *tokFile)
	if err != nil {
		return err
	}
	if tok == "" {
		return errors.New("no access token given")
	}
	cl, err := tapis.New(*base, tapis.StaticToken(tok)).CreateClient(ctx, tapis.OAuthClient{
		DisplayName: "htcondor-tapis", Description: "Created by htcondor-tapis for HTCondor",
	})
	if err != nil {
		return err
	}
	raw, err := json.MarshalIndent(savedClient{BaseURL: *base, ClientID: cl.ClientID, ClientKey: cl.ClientKey}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o700); err != nil {
		return err
	}
	if err := tapiscred.WriteFileAtomic(*out, append(raw, '\n'), 0o600); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "Created OAuth client %s; saved it to %s.\n", cl.ClientID, *out)
	return nil
}

func login(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("login", flag.ExitOnError)
	base := fs.String("base-url", os.Getenv("TAPIS_BASE_URL"), "Tapis tenant URL")
	where := addStoreFlags(fs)
	user := fs.String("username", os.Getenv("USER"), "Tapis username (password flow)")
	pwFile := fs.String("password-file", "", "use the password grant with the password in this file (service accounts and CI only; personal accounts should use the default device flow)")
	clientID := fs.String("client-id", os.Getenv("TAPIS_CLIENT_ID"), "OAuth client id (password flow creates one if empty)")
	clientKeyFile := fs.String("client-key-file", "", "file holding the OAuth client key (or TAPIS_CLIENT_KEY)")
	clientFile := fs.String("client-file", defaultClientPath(), "client saved by create-client, used when --client-id is not given")
	interval := fs.Duration("poll-interval", 5*time.Second, "device flow polling interval")
	_ = fs.Parse(args)
	clientKey := os.Getenv("TAPIS_CLIENT_KEY")
	if *clientID == "" {
		if raw, err := os.ReadFile(*clientFile); err == nil {
			var sc savedClient
			if err := json.Unmarshal(raw, &sc); err != nil {
				return fmt.Errorf("%s: %w", *clientFile, err)
			}
			*clientID, clientKey = sc.ClientID, sc.ClientKey
			if *base == "" {
				*base = sc.BaseURL
			}
		}
	}
	if *clientKeyFile != "" {
		b, err := os.ReadFile(*clientKeyFile)
		if err != nil {
			return err
		}
		clientKey = strings.TrimSpace(string(b))
	}
	if *base == "" {
		return errors.New("--base-url is required")
	}
	var b *tapiscred.Bundle
	var err error
	if *pwFile == "" {
		b, err = tapiscred.DeviceLogin(ctx, *base, *clientID, clientKey, func(dc *tapis.DeviceCodeResponse) {
			fmt.Fprintf(os.Stderr, "Open %s and enter the code %s to approve this login.\n", dc.VerificationURI, dc.UserCode)
		}, *interval)
	} else {
		var pw string
		if pw, err = readSecret("", *pwFile); err != nil {
			return err
		}
		b, err = tapiscred.PasswordLogin(ctx, *base, *user, pw, *clientID, clientKey)
	}
	if err != nil {
		return err
	}
	st, err := where.store()
	if err != nil {
		return err
	}
	if fst, ok := st.(tapiscred.FileStore); ok {
		if err := os.MkdirAll(filepath.Dir(fst.Path), 0o700); err != nil {
			return err
		}
	}
	if err := st.Save(ctx, b); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "Saved credential to %s (refresh token valid until %s).\n", st, fmtTime(b.RefreshExpiresAt))
	return nil
}

func refresh(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("refresh", flag.ExitOnError)
	where := addStoreFlags(fs)
	out := fs.String("access-token-out", "", "write the access token here")
	format := fs.String("format", tapiscred.FormatRaw, "access-token file format: raw or credmon")
	margin := fs.Duration("min-lifetime", 30*time.Minute, "refresh when the access token has less than this left")
	daemon := fs.Bool("daemon", false, "keep running, refreshing as needed")
	interval := fs.Duration("interval", 5*time.Minute, "daemon check interval")
	force := fs.Bool("force", false, "refresh even if the access token is still fresh")
	_ = fs.Parse(args)
	st, err := where.store()
	if err != nil {
		return err
	}

	src := &tapiscred.Source{Store: st, Margin: *margin}
	once := func() error {
		if *force {
			b, err := st.Load(ctx)
			if err != nil {
				return err
			}
			src.Invalidate(b.AccessToken)
		}
		if _, err := src.Token(ctx); err != nil {
			return err
		}
		if *out == "" {
			return nil
		}
		b, err := st.Load(ctx)
		if err != nil {
			return err
		}
		return tapiscred.WriteAccessToken(*out, b, *format, 0o600)
	}
	if !*daemon {
		return once()
	}
	for {
		if err := once(); err != nil {
			fmt.Fprintln(os.Stderr, "htcondor-tapis:", time.Now().Format(time.RFC3339), err)
			if errors.Is(err, tapiscred.ErrRefreshExpired) {
				return err
			}
		}
		*force = false
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(*interval):
		}
	}
}

func fmtTime(t time.Time) string {
	if t.IsZero() {
		return "unknown"
	}
	return t.Local().Format(time.RFC3339) + " (in " + time.Until(t).Round(time.Minute).String() + ")"
}

func show(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("show", flag.ExitOnError)
	where := addStoreFlags(fs)
	_ = fs.Parse(args)
	st, err := where.store()
	if err != nil {
		return err
	}
	b, err := st.Load(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("stored in:       %s\ntenant:          %s\nusername:        %s\nclient_id:       %s\naccess token:    expires %s\nrefresh token:   expires %s\n",
		st, b.BaseURL, b.Username, b.ClientID, fmtTime(b.AccessExpiresAt), fmtTime(b.RefreshExpiresAt))
	return nil
}

func revoke(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("revoke", flag.ExitOnError)
	where := addStoreFlags(fs)
	_ = fs.Parse(args)
	st, err := where.store()
	if err != nil {
		return err
	}
	b, err := st.Load(ctx)
	if err != nil {
		return err
	}
	c := tapis.New(b.BaseURL, nil)
	var errs []error
	for _, t := range []string{b.AccessToken, b.RefreshToken} {
		if t != "" {
			errs = append(errs, c.RevokeToken(ctx, t))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	switch st := st.(type) {
	case tapiscred.FileStore:
		return os.Remove(st.Path)
	case *credd.Store:
		return st.Delete(ctx)
	}
	return nil
}
