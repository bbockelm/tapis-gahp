// Command minitapis serves a mock of the Tapis v3 REST API for CI.
//
// Every flag can also be set by an environment variable (shown in
// parentheses); flags win over the environment.
//
//	-listen      (MINITAPIS_LISTEN)       listen address, default ":8080"
//	-config      (MINITAPIS_CONFIG)       seed config file (JSON or YAML)
//	-data        (MINITAPIS_DATA)         data directory, default "./minitapis-data"
//	-tenant      (MINITAPIS_TENANT)       tenant id (default: seed's tenant, else "dev")
//	-users       (MINITAPIS_USERS)        extra users, "alice:pw,bob:pw"
//	-secret      (MINITAPIS_SECRET)       token signing secret (default random)
//	-token-ttl   (MINITAPIS_TOKEN_TTL)    default access token lifetime, default 4h
//	-refresh-ttl (MINITAPIS_REFRESH_TTL)  default refresh token lifetime, default 8760h
//	-grant-types (MINITAPIS_GRANT_TYPES)  allowable grant types, comma separated
//	                                      (default password,implicit,authorization_code,refresh_token,device_code)
//	-clients     (MINITAPIS_CLIENTS)      OAuth2 clients, "owner:client_id:client_key,..."
//	-device-code-ttl (MINITAPIS_DEVICE_CODE_TTL) device code lifetime, default 10m
//	-authorize-user  (MINITAPIS_AUTHORIZE_USER)  auto-approve /v3/oauth2/authorize as this user
//	-step-delay  (MINITAPIS_STEP_DELAY)   pause between job states, default 200ms
//	-minute      (MINITAPIS_MINUTE)       length of a maxMinutes minute, default 1m
//	-log-level   (MINITAPIS_LOG_LEVEL)    debug|info|warn|error, default info
//	-log-format  (MINITAPIS_LOG_FORMAT)   text|json, default text
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/bbockelm/tapis-gahp/minitapis"
)

func envOr(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
		fmt.Fprintf(os.Stderr, "minitapis: ignoring invalid %s=%q\n", key, v)
	}
	return def
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "minitapis:", err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", envOr("MINITAPIS_LISTEN", ":8080"), "listen address")
	config := flag.String("config", envOr("MINITAPIS_CONFIG", ""), "seed config file (JSON or YAML)")
	data := flag.String("data", envOr("MINITAPIS_DATA", "./minitapis-data"), "data directory")
	tenant := flag.String("tenant", envOr("MINITAPIS_TENANT", ""), "tenant id")
	users := flag.String("users", envOr("MINITAPIS_USERS", ""), "extra users as user:password[,user:password]")
	secret := flag.String("secret", envOr("MINITAPIS_SECRET", ""), "token signing secret (default random)")
	tokenTTL := flag.Duration("token-ttl", envDuration("MINITAPIS_TOKEN_TTL", 4*time.Hour), "default access token lifetime")
	refreshTTL := flag.Duration("refresh-ttl", envDuration("MINITAPIS_REFRESH_TTL", 365*24*time.Hour), "default refresh token lifetime")
	grantTypes := flag.String("grant-types", envOr("MINITAPIS_GRANT_TYPES", ""), "allowable grant types, comma separated (default: the authenticator's)")
	clients := flag.String("clients", envOr("MINITAPIS_CLIENTS", ""), "OAuth2 clients as owner:client_id:client_key[,...]")
	deviceCodeTTL := flag.Duration("device-code-ttl", envDuration("MINITAPIS_DEVICE_CODE_TTL", 10*time.Minute), "device code lifetime")
	authorizeUser := flag.String("authorize-user", envOr("MINITAPIS_AUTHORIZE_USER", ""), "auto-approve /v3/oauth2/authorize as this user")
	stepDelay := flag.Duration("step-delay", envDuration("MINITAPIS_STEP_DELAY", 200*time.Millisecond), "pause before each job status transition")
	minute := flag.Duration("minute", envDuration("MINITAPIS_MINUTE", time.Minute), "duration of one maxMinutes minute")
	logLevel := flag.String("log-level", envOr("MINITAPIS_LOG_LEVEL", "info"), "log level")
	logFormat := flag.String("log-format", envOr("MINITAPIS_LOG_FORMAT", "text"), "log format: text or json")
	flag.Parse()

	// A flag given on the command line or through its environment variable
	// overrides the seed's tenantConfig; a defaulted one does not.
	explicit := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	for name, env := range map[string]string{"token-ttl": "MINITAPIS_TOKEN_TTL",
		"refresh-ttl": "MINITAPIS_REFRESH_TTL", "grant-types": "MINITAPIS_GRANT_TYPES"} {
		if os.Getenv(env) != "" {
			explicit[name] = true
		}
	}
	var grants []string
	if *grantTypes != "" {
		grants = []string{}
		for _, g := range strings.Split(*grantTypes, ",") {
			if g = strings.TrimSpace(g); g != "" {
				grants = append(grants, g)
			}
		}
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("bad -log-level: %w", err)
	}
	opts := &slog.HandlerOptions{Level: level}
	var logger *slog.Logger
	if *logFormat == "json" {
		logger = slog.New(slog.NewJSONHandler(os.Stderr, opts))
	} else {
		logger = slog.New(slog.NewTextHandler(os.Stderr, opts))
	}

	var seed *minitapis.Seed
	if *config != "" {
		var err error
		if seed, err = minitapis.LoadSeedFile(*config); err != nil {
			return err
		}
	}
	cfg := minitapis.Config{
		DataDir:             *data,
		TenantID:            *tenant,
		TokenTTL:            *tokenTTL,
		RefreshTTL:          *refreshTTL,
		AllowableGrantTypes: grants,
		DeviceCodeTTL:       *deviceCodeTTL,
		AuthorizeUser:       *authorizeUser,
		StepDelay:           *stepDelay,
		MinuteDuration:      *minute,
		Logger:              logger,
		Users:               map[string]string{},
	}
	if cfg.TenantID == "" && seed != nil {
		cfg.TenantID = seed.Tenant
	}
	if *secret != "" {
		cfg.Secret = []byte(*secret)
	}
	for _, up := range strings.Split(*users, ",") {
		if up = strings.TrimSpace(up); up == "" {
			continue
		}
		u, p, ok := strings.Cut(up, ":")
		if !ok || u == "" {
			return fmt.Errorf("bad -users entry %q (want user:password)", up)
		}
		cfg.Users[u] = p
	}

	srv, err := minitapis.New(cfg)
	if err != nil {
		return err
	}
	defer srv.Close()
	if seed != nil {
		if err := srv.ApplySeed(seed); err != nil {
			return err
		}
		var tc minitapis.TenantConfig
		if explicit["token-ttl"] {
			tc.DefaultAccessTokenTTL = *tokenTTL
		}
		if explicit["refresh-ttl"] {
			tc.DefaultRefreshTokenTTL = *refreshTTL
		}
		if explicit["grant-types"] {
			tc.AllowableGrantTypes = grants
		}
		srv.SetTenantConfig(tc)
	}
	for _, c := range strings.Split(*clients, ",") {
		if c = strings.TrimSpace(c); c == "" {
			continue
		}
		parts := strings.SplitN(c, ":", 3)
		if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
			return fmt.Errorf("bad -clients entry %q (want owner:client_id:client_key)", c)
		}
		if _, err := srv.AddClient(minitapis.OAuthClient{Owner: parts[0], ClientID: parts[1], ClientKey: parts[2]}); err != nil {
			return fmt.Errorf("-clients: %w", err)
		}
	}

	hs := &http.Server{Addr: *listen, Handler: srv, ReadHeaderTimeout: 30 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errc := make(chan error, 1)
	go func() { errc <- hs.ListenAndServe() }()
	logger.Info("minitapis listening", "addr", *listen, "tenant", srv.TenantID(), "data", srv.DataDir())

	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		logger.Info("shutting down")
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx)
	}
	return nil
}
