// Command tapis_gahp is a batch GAHP that runs HTCondor jobs through Tapis.
// It speaks the blahp's protocol on stdin/stdout, so HTCondor uses it with
// no code changes:
//
//	# condor_config
//	TAPIS_GAHP = /usr/libexec/condor/tapis_gahp
//	TAPIS_GAHP_BASE_URL = https://tacc.tapis.io
//	TAPIS_GAHP_EXEC_SYSTEM = frontera
//	TAPIS_GAHP_APP_ID = htcondor-runner
//	TAPIS_GAHP_CREDENTIAL_FILE = $ENV(HOME)/.tapis/credential.json  # from htcondor-tapis login
//	# or, to keep each user's credential in the credd rather than in a file:
//	TAPIS_GAHP_USE_CREDD = true                                     # from htcondor-tapis login --credd
//
//	# submit file
//	universe = grid
//	grid_resource = batch tapis
//	# or, with an HTCondor that has the tapis grid type, which passes the
//	# tenant and system to tapis_gahp as arguments:
//	grid_resource = tapis https://tacc.tapis.io stampede3-{tapis_user}
//
// Each setting is read, in order of precedence, from a command-line flag,
// an environment variable of the same name, or the HTCondor configuration.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/bbockelm/golang-gahp/blah"
	"github.com/bbockelm/golang-gahp/ratelimit"
	"github.com/bbockelm/golang-gahp/server"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/bbockelm/tapis-gahp/backend"
	"github.com/bbockelm/tapis-gahp/tapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
	"github.com/bbockelm/tapis-gahp/tapiscred/credd"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

// settings resolves a knob from flags, the environment, then HTCondor config.
type settings struct {
	flags  map[string]*string
	condor *config.Config
}

func (s *settings) get(name string) string {
	if p, ok := s.flags[name]; ok && *p != "" {
		return *p
	}
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	if s.condor != nil {
		if v, ok := s.condor.Get(name); ok {
			return v
		}
	}
	return ""
}

func (s *settings) boolean(name string, def bool) bool {
	v := strings.ToLower(strings.TrimSpace(s.get(name)))
	switch v {
	case "true", "yes", "1", "on":
		return true
	case "false", "no", "0", "off":
		return false
	}
	return def
}

func (s *settings) integer(name string, def int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(s.get(name))); err == nil {
		return n
	}
	return def
}

var knobs = []struct{ name, help string }{
	{"TAPIS_GAHP_BASE_URL", "Tapis tenant URL, e.g. https://tacc.tapis.io"},
	{"TAPIS_GAHP_ALLOWED_BASE_URLS", "the only tenant URLs jobs may name (TapisBaseUrl), comma- or space-separated; without it, any https URL"},
	{"TAPIS_GAHP_CREDENTIAL_FILE", "htcondor-tapis credential bundle; the GAHP refreshes it"},
	{"TAPIS_GAHP_TOKEN_FILE", "file holding a Tapis JWT; re-read when it changes"},
	{"TAPIS_GAHP_USE_CREDD", "read each user's credential from the HTCondor credd (stored there by htcondor-tapis login --credd); the GAHP refreshes it in place"},
	{"TAPIS_GAHP_CREDD_SERVICE", "credd service name of the credential (default " + credd.DefaultService + ")"},
	{"TAPIS_GAHP_USERNAME", "Tapis username, for the password grant"},
	{"TAPIS_GAHP_PASSWORD_FILE", "file holding the Tapis password"},
	{"TAPIS_GAHP_EXEC_SYSTEM", "default Tapis execution system"},
	{"TAPIS_GAHP_APP_ID", "Tapis app that runs the job wrapper"},
	{"TAPIS_GAHP_APP_VERSION", "version of TAPIS_GAHP_APP_ID (default: latest)"},
	{"TAPIS_GAHP_SETUP_FROM", "system to copy (e.g. stampede3-tapis) when a job's owner has no execution system or runner app: tapis_gahp makes them at submit, as htcondor-tapis setup does (jobs: +remote_TapisSetupFrom)"},
	{"TAPIS_GAHP_SETUP_ROOT", "rootDir of a system TAPIS_GAHP_SETUP_FROM makes; {tapis_user} is replaced (jobs: +remote_TapisSetupRoot)"},
	{"TAPIS_GAHP_STAGING_DIR", "job directories on the exec system, relative to its rootDir (default htcondor-jobs)"},
	{"TAPIS_GAHP_STATE_DIR", "local record of delivered jobs and of stage-ins under way (default ~/.tapis_gahp)"},
	{"TAPIS_GAHP_CLEANUP", "delete remote job directories after outputs arrive (default true)"},
	{"TAPIS_GAHP_MAX_TRANSFERS", "concurrent file transfers, and concurrent job stage-ins (default 8)"},
	{"TAPIS_GAHP_USER_DIR", "where the job owner's htcondor-tapis login and setup files are (default ~/.tapis): the credential and system/app defaults for jobs that name none"},
	{"TAPIS_GAHP_STATUS_CACHE_TTL", "seconds a job's status is reused before one bulk query refreshes every job's (default 30; negative: query each job)"},
	{"TAPIS_GAHP_MAX_REQUESTS_PER_SECOND", "requests per second to each Tapis tenant (default 5; 0: unlimited)"},
	{"TAPIS_GAHP_MAX_REQUESTS_IN_FLIGHT", "concurrent requests to each Tapis tenant (default 16; 0: unlimited)"},
	{"TAPIS_GAHP_SUBMIT_TIMEOUT", "seconds a submit may wait for stage-in before returning and letting it continue in the background; keep below GRIDMANAGER_GAHP_CALL_TIMEOUT (default 240)"},
	{"TAPIS_GAHP_STAGING_TIMEOUT", "seconds a job's stage-in may take before the job is held (default 21600)"},
	{"TAPIS_GAHP_LOG", "log file (default: stderr, which the gridmanager logs)"},
	{"TAPIS_GAHP_DEBUG", "log at debug level"},
}

func main() {
	if err := run(); err != nil && !errors.Is(err, server.ErrQuit) && !errors.Is(err, io.EOF) {
		fmt.Fprintln(os.Stderr, "tapis_gahp:", err)
		os.Exit(1)
	}
}

func run() error {
	s := &settings{flags: map[string]*string{}}
	fs := flag.NewFlagSet("tapis_gahp", flag.ContinueOnError)
	for _, k := range knobs {
		flagName := strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(k.name, "TAPIS_GAHP_"), "_", "-"))
		s.flags[k.name] = fs.String(flagName, "", k.help+" ("+k.name+")")
	}
	noCondor := fs.Bool("no-condor-config", false, "do not read the HTCondor configuration")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}
	if *showVersion {
		fmt.Println("tapis_gahp", version)
		return nil
	}
	if err := applyGridResource(s, fs.Args()); err != nil {
		return err
	}
	if !*noCondor {
		if cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "TAPIS_GAHP"}); err == nil {
			s.condor = cfg
		} else {
			// A GAHP must start even without condor_config, e.g. in tests.
			fmt.Fprintln(os.Stderr, "tapis_gahp: reading HTCondor configuration:", err)
		}
	}

	log, closeLog, err := newLogger(s)
	if err != nil {
		return err
	}
	defer closeLog()

	// The GAHP-wide credential is optional: jobs may each bring their own
	// with +remote_TapisTokenFile.
	baseURL := s.get("TAPIS_GAHP_BASE_URL")
	var tokens tapis.TokenSource
	credFile := s.get("TAPIS_GAHP_CREDENTIAL_FILE")
	if credFile == "" {
		credFile = s.get("TAPIS_GAHP_TOKEN_FILE")
	}
	useCredd := s.boolean("TAPIS_GAHP_USE_CREDD", false)
	if useCredd && (credFile != "" || s.get("TAPIS_GAHP_USERNAME") != "") {
		return errors.New("TAPIS_GAHP_USE_CREDD cannot be combined with TAPIS_GAHP_CREDENTIAL_FILE, TAPIS_GAHP_TOKEN_FILE or TAPIS_GAHP_USERNAME")
	}
	switch {
	case useCredd:
		// The GAHP runs as the job owner, so the credd hands it that
		// user's credential and no one else's.
		if s.condor == nil {
			return errors.New("TAPIS_GAHP_USE_CREDD needs the HTCondor configuration to find the credd")
		}
		if baseURL == "" {
			return errors.New("TAPIS_GAHP_USE_CREDD needs TAPIS_GAHP_BASE_URL")
		}
		st := &credd.Store{Service: s.get("TAPIS_GAHP_CREDD_SERVICE"), Config: s.condor}
		tokens = &tapiscred.Source{Store: st, BaseURL: baseURL}
		log.Info("using the Tapis credential in " + st.String())
	case credFile != "":
		src, bundleURL, err := tapiscred.SourceForFile(expandHome(credFile))
		if err != nil {
			return fmt.Errorf("Tapis credential: %w", err)
		}
		tokens = src
		if baseURL == "" {
			baseURL = bundleURL
		}
	case s.get("TAPIS_GAHP_USERNAME") != "":
		pw, err := os.ReadFile(expandHome(s.get("TAPIS_GAHP_PASSWORD_FILE")))
		if err != nil {
			return fmt.Errorf("TAPIS_GAHP_PASSWORD_FILE: %w", err)
		}
		tokens = &tapis.PasswordTokenSource{
			Client:   tapis.New(baseURL, nil),
			Username: s.get("TAPIS_GAHP_USERNAME"),
			Password: strings.TrimSpace(string(pw)),
		}
	default:
		log.Info("no GAHP-wide Tapis credential; jobs must set +remote_TapisTokenFile or +remote_TapisCreddHandle")
	}
	if baseURL == "" && tokens != nil {
		return errors.New("TAPIS_GAHP_BASE_URL is not set")
	}
	if baseURL == "" {
		log.Info("no GAHP-wide Tapis tenant; jobs must set +remote_TapisBaseUrl or use a credential bundle")
	}
	client := tapis.New(baseURL, tokens)
	var creddSource func(service, handle, base string) tapis.TokenSource
	if s.condor != nil {
		defService := s.get("TAPIS_GAHP_CREDD_SERVICE")
		creddSource = func(service, handle, base string) tapis.TokenSource {
			if service == "" {
				service = defService
			}
			return &credd.Source{Store: &credd.Store{Service: service, Handle: handle, Config: s.condor}, BaseURL: base}
		}
	}

	stateDir := s.get("TAPIS_GAHP_STATE_DIR")
	if stateDir == "" {
		if home, err := os.UserHomeDir(); err == nil {
			stateDir = filepath.Join(home, ".tapis_gahp")
		}
	}
	// Where htcondor-tapis login and setup keep the job owner's files. The
	// gridmanager sets HOME to the owner's home directory.
	userDir := expandHome(s.get("TAPIS_GAHP_USER_DIR"))
	if userDir == "" {
		userDir = filepath.Join(homeDir(), ".tapis")
	}
	be := backend.New(client, backend.Config{
		ExecSystemID:        s.get("TAPIS_GAHP_EXEC_SYSTEM"),
		AllowedBaseURLs:     strings.FieldsFunc(s.get("TAPIS_GAHP_ALLOWED_BASE_URLS"), func(r rune) bool { return r == ',' || r == ' ' || r == '\t' }),
		AppID:               s.get("TAPIS_GAHP_APP_ID"),
		AppVersion:          s.get("TAPIS_GAHP_APP_VERSION"),
		StagingDir:          s.get("TAPIS_GAHP_STAGING_DIR"),
		StateDir:            expandHome(stateDir),
		Cleanup:             s.boolean("TAPIS_GAHP_CLEANUP", true),
		MaxTransfers:        s.integer("TAPIS_GAHP_MAX_TRANSFERS", 8),
		NoDefaultCredential: tokens == nil,
		CreddSource:         creddSource,
		// The job owner's own login and setup, for jobs that name neither.
		DefaultCredentialFile: filepath.Join(userDir, "credential.json"),
		SetupRecord:           filepath.Join(userDir, "setup.json"),
		SetupFrom:             s.get("TAPIS_GAHP_SETUP_FROM"),
		SetupRoot:             s.get("TAPIS_GAHP_SETUP_ROOT"),
		RateLimit: &ratelimit.Options{
			RequestsPerSecond: float64(s.integer("TAPIS_GAHP_MAX_REQUESTS_PER_SECOND", 5)),
			MaxInFlight:       s.integer("TAPIS_GAHP_MAX_REQUESTS_IN_FLIGHT", 16),
		},
		FileMode:       0o666 &^ currentUmask(),
		SubmitTimeout:  time.Duration(s.integer("TAPIS_GAHP_SUBMIT_TIMEOUT", 240)) * time.Second,
		StagingTimeout: time.Duration(s.integer("TAPIS_GAHP_STAGING_TIMEOUT", 6*3600)) * time.Second,
		Logger:         log,
	})
	defer be.Close()
	be.PruneState(30 * 24 * time.Hour)

	if s.condor != nil {
		for _, w := range blah.IdentityWarnings(s.condor.Get) {
			log.Warn(w)
		}
	}
	srv := blah.NewServer(be, blah.Options{Logger: log,
		StatusCacheTTL: time.Duration(s.integer("TAPIS_GAHP_STATUS_CACHE_TTL", 30)) * time.Second})
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	log.Info("tapis_gahp starting", "version", version, "base_url", baseURL, "pid", os.Getpid())
	err = srv.Serve(ctx, os.Stdin, os.Stdout)
	log.Info("tapis_gahp exiting", "reason", err)
	return err
}

// applyGridResource takes the words after the grid type of
// `grid_resource = tapis <tenant URL> [<system>]`, which the gridmanager
// passes as arguments, as the tenant and execution system. They override
// the configuration; a job's own attributes override them.
func applyGridResource(s *settings, args []string) error {
	if len(args) > 2 {
		return fmt.Errorf("usage: tapis_gahp [flags] [<tenant URL> [<execution system>]]; got %q", args)
	}
	if len(args) >= 1 {
		u, err := url.Parse(args[0])
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			return fmt.Errorf("tenant %q (from grid_resource) is not an http(s) URL", args[0])
		}
		if *s.flags["TAPIS_GAHP_BASE_URL"] == "" {
			*s.flags["TAPIS_GAHP_BASE_URL"] = strings.TrimRight(args[0], "/")
		}
	}
	if len(args) == 2 && *s.flags["TAPIS_GAHP_EXEC_SYSTEM"] == "" {
		*s.flags["TAPIS_GAHP_EXEC_SYSTEM"] = args[1]
	}
	return nil
}

// currentUmask reads the process umask. Umask can only be read by setting
// it, so this runs once at startup, before any other goroutine creates files.
func currentUmask() os.FileMode {
	old := syscall.Umask(0o022)
	syscall.Umask(old)
	return os.FileMode(old)
}

// homeDir is the job owner's home directory; the gridmanager may start the
// GAHP without HOME.
func homeDir() string {
	if h, err := os.UserHomeDir(); err == nil && h != "" {
		return h
	}
	if u, err := user.Current(); err == nil {
		return u.HomeDir
	}
	return ""
}

func expandHome(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[1:])
		}
	}
	return p
}

func newLogger(s *settings) (*slog.Logger, func(), error) {
	level := slog.LevelInfo
	if s.boolean("TAPIS_GAHP_DEBUG", false) {
		level = slog.LevelDebug
	}
	var w io.Writer = os.Stderr
	closer := func() {}
	if p := s.get("TAPIS_GAHP_LOG"); p != "" {
		f, err := os.OpenFile(expandHome(p), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err == nil {
			w = f
			closer = func() { f.Close() }
		} else {
			// A log the job owner cannot write must not stop every job:
			// say so on stderr, and log there instead.
			fmt.Fprintf(os.Stderr, "tapis_gahp: TAPIS_GAHP_LOG: %v; logging warnings to stderr\n", err)
			if level == slog.LevelInfo {
				level = slog.LevelWarn
			}
		}
	} else if level == slog.LevelInfo {
		// The gridmanager copies every stderr line into its log (at
		// D_FULLDEBUG); keep that to warnings unless asked.
		level = slog.LevelWarn
	}
	// Libraries (the credd client's CEDAR stack) log through the default
	// logger; send them to the same place, warnings only.
	slog.SetDefault(slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelWarn})))
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level})), closer, nil
}
