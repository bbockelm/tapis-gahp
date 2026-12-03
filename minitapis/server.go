// Package minitapis is a small, faithful mock of the Tapis v3 REST API.
//
// It implements the subset of the Authenticator, Systems, Apps, Files and Jobs
// services that a job-submission client needs, and reproduces the wire-level
// quirks of the real services (see README.md). Jobs run as local processes:
// the mock plays the role of both the Tapis job workers and the remote host's
// batch scheduler.
//
// The package depends only on the Go standard library so it can be built in
// isolation (see deploy/minitapis/Dockerfile).
package minitapis

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// DefaultVersion is reported in the "version" field of every response envelope.
const DefaultVersion = "26Q4.0"

// Config configures a Server. The zero value is usable except for DataDir,
// which is required.
type Config struct {
	// DataDir holds the simulated host filesystems. Each system host H gets
	// its own filesystem rooted at <DataDir>/hosts/<H>; a system's rootDir
	// is a path inside that filesystem.
	DataDir string

	// TenantID is the single tenant served (default "dev").
	TenantID string

	// Issuer is the JWT "iss" claim. By default it is <the URL the request
	// came to>/v3/tokens, as a real tenant's tokens name the tenant; tokens
	// minted without a request (IssueToken) use SetIssuer's value, else
	// "https://<tenant>.tapis.io/v3/tokens".
	Issuer string

	// TokenTTL is the tenant's default_access_token_ttl: the access-token
	// lifetime for every grant except device_code (default 4h).
	TokenTTL time.Duration

	// RefreshTTL is the tenant's default_refresh_token_ttl (default 1 year).
	RefreshTTL time.Duration

	// MaxAccessTokenTTL and MaxRefreshTokenTTL are the tenant's
	// max_access_token_ttl (default 1 year) and max_refresh_token_ttl
	// (default 2 years). The authenticator stores them but no grant
	// enforces them, so minitapis only reports them (TenantConfig).
	MaxAccessTokenTTL  time.Duration
	MaxRefreshTokenTTL time.Duration

	// AllowableGrantTypes is the tenant's allowable_grant_types (default
	// password, implicit, authorization_code, refresh_token, device_code).
	AllowableGrantTypes []string

	// DeviceCodeTTL is how long a device code can be entered (default 10m,
	// DeviceCode.CODE_TTL).
	DeviceCodeTTL time.Duration

	// DeviceTokenTTL is the access-token lifetime of the device_code grant
	// when the user does not choose one (default 30 days).
	DeviceTokenTTL time.Duration

	// AuthorizationCodeTTL is the lifetime of an authorization code
	// (default 10m, AuthorizationCode.CODE_TTL).
	AuthorizationCodeTTL time.Duration

	// AuthorizeUser, if set, makes GET /v3/oauth2/authorize approve every
	// request as this user without showing a login form.
	AuthorizeUser string

	// Now is the clock used for token, device-code and authorization-code
	// issue and expiry (default time.Now). Tests move it forward to expire
	// tokens without waiting.
	Now func() time.Time

	// Secret signs tokens with HMAC-SHA256. A random secret is used if empty.
	Secret []byte

	// Users maps username to password for the password grant.
	Users map[string]string

	// StepDelay is the pause before each job status transition (default
	// 20ms). Small enough for fast tests, large enough to observe states.
	StepDelay time.Duration

	// MinuteDuration is how long one "minute" of a job's maxMinutes lasts
	// (default time.Minute). Tests shrink it to exercise timeouts quickly.
	MinuteDuration time.Duration

	// RevokedTokenHTML makes the proxy answer a revoked token with an
	// HTML error page rather than the JSON envelope.
	RevokedTokenHTML bool

	// RequireCredentials makes Files operations on a system fail with
	// SSH_POOL_MISSING_CREDENTIALS until the user has a credential for it
	// (POST /v3/systems/credential/{id}/user/{user}), as on a real host.
	RequireCredentials bool

	// NewKeySessionFailures is how many Files operations on a system
	// fail with SSH_POOL_UNABLE_TO_ESTABLISH_SESSION after a user's
	// credential for it is made, as at TACC while the key service puts a
	// new key on the host (about two minutes on Vista, 2026-12-03).
	NewKeySessionFailures int

	// NoAccount lists users with no account on a host, as "user" (every
	// host) or "user@host": creating their TMS keys there fails, as at
	// TACC for someone who has never logged in to the machine.
	NoAccount []string

	// Version is reported in response envelopes (default DefaultVersion).
	Version string

	// Logger receives structured logs (default: discard).
	Logger *slog.Logger

	// LookupEnv resolves HOST_EVAL($VAR) (default os.LookupEnv). The mock
	// evaluates HOST_EVAL against the server's own environment.
	LookupEnv func(string) (string, bool)

	// HTTPClient fetches http(s) file inputs and app archives
	// (default: a client with a 60s timeout).
	HTTPClient *http.Client
}

// Server is an http.Handler implementing the mocked Tapis API.
type Server struct {
	cfg     Config
	log     *slog.Logger
	mux     *http.ServeMux
	started time.Time

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	issuer    string // SetIssuer
	users     map[string]string
	systems   map[string]*System
	apps      map[string][]*App // id -> versions in creation order
	jobs      map[string]*jobState
	jobOrder  []*jobState
	nextJobID int
	faults    []*faultState
	revoked   map[string]bool
	creds     map[string]bool // systemID + "/" + user
	settling  map[string]int  // systemID + "/" + user: session failures to come
	closed    bool

	// OAuth2 state (oauth.go).
	tenant      TenantConfig
	clients     map[string]*oauthClient
	deviceCodes map[string]*deviceCode // by device code
	authzCodes  map[string]*authzCode  // by code
}

// New creates a Server. It creates cfg.DataDir if needed.
func New(cfg Config) (*Server, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("minitapis: Config.DataDir is required")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("minitapis: create data dir: %w", err)
	}
	abs, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	if real, err := filepath.EvalSymlinks(abs); err == nil {
		abs = real
	}
	cfg.DataDir = abs
	if cfg.TenantID == "" {
		cfg.TenantID = "dev"
	}
	if cfg.TokenTTL <= 0 {
		cfg.TokenTTL = 4 * time.Hour
	}
	if cfg.RefreshTTL <= 0 {
		cfg.RefreshTTL = 365 * 24 * time.Hour
	}
	if cfg.MaxAccessTokenTTL <= 0 {
		cfg.MaxAccessTokenTTL = 365 * 24 * time.Hour
	}
	if cfg.MaxRefreshTokenTTL <= 0 {
		cfg.MaxRefreshTokenTTL = 2 * 365 * 24 * time.Hour
	}
	if cfg.AllowableGrantTypes == nil {
		cfg.AllowableGrantTypes = DefaultGrantTypes()
	}
	if cfg.DeviceCodeTTL <= 0 {
		cfg.DeviceCodeTTL = 600 * time.Second
	}
	if cfg.DeviceTokenTTL <= 0 {
		cfg.DeviceTokenTTL = 30 * 24 * time.Hour
	}
	if cfg.AuthorizationCodeTTL <= 0 {
		cfg.AuthorizationCodeTTL = 600 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if len(cfg.Secret) == 0 {
		cfg.Secret = make([]byte, 32)
		if _, err := rand.Read(cfg.Secret); err != nil {
			return nil, err
		}
	}
	if cfg.StepDelay == 0 {
		cfg.StepDelay = 20 * time.Millisecond
	}
	if cfg.MinuteDuration <= 0 {
		cfg.MinuteDuration = time.Minute
	}
	if cfg.Version == "" {
		cfg.Version = DefaultVersion
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.LookupEnv == nil {
		cfg.LookupEnv = os.LookupEnv
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		cfg:      cfg,
		log:      cfg.Logger,
		started:  time.Now().UTC(),
		ctx:      ctx,
		cancel:   cancel,
		users:    map[string]string{},
		systems:  map[string]*System{},
		apps:     map[string][]*App{},
		jobs:     map[string]*jobState{},
		revoked:  map[string]bool{},
		creds:    map[string]bool{},
		settling: map[string]int{},
		tenant: TenantConfig{
			AllowableGrantTypes:    append([]string(nil), cfg.AllowableGrantTypes...),
			DefaultAccessTokenTTL:  cfg.TokenTTL,
			DefaultRefreshTokenTTL: cfg.RefreshTTL,
			MaxAccessTokenTTL:      cfg.MaxAccessTokenTTL,
			MaxRefreshTokenTTL:     cfg.MaxRefreshTokenTTL,
		},
		clients:     map[string]*oauthClient{},
		deviceCodes: map[string]*deviceCode{},
		authzCodes:  map[string]*authzCode{},
	}
	for u, p := range cfg.Users {
		s.users[u] = p
	}
	s.routes()
	return s, nil
}

// Handler returns the server as an http.Handler.
func (s *Server) Handler() http.Handler { return s }

// TenantID returns the tenant served.
func (s *Server) TenantID() string { return s.cfg.TenantID }

// DataDir returns the absolute data directory.
func (s *Server) DataDir() string { return s.cfg.DataDir }

// Close kills all running jobs and waits for job goroutines to exit.
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.cancel()
	s.wg.Wait()
}

// AddUser adds or replaces a user for the password grant.
func (s *Server) AddUser(username, password string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.users[username] = password
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rec := &statusRecorder{ResponseWriter: w, code: 200}
	if f := s.takeFault(r); f != nil {
		s.log.Info("fault injected", "method", r.Method, "path", r.URL.Path, "status", f.Status)
		writeFault(rec, f, s)
	} else if s.proxyRejectsRevoked(rec, r) {
		// handled, as the Tapis nginx proxy does with auth_request /_auth
	} else {
		s.mux.ServeHTTP(rec, r)
	}
	s.log.Debug("request", "method", r.Method, "path", r.URL.Path, "status", rec.code,
		"duration", time.Since(start))
}

// proxyRejectsRevoked reproduces the Tapis proxy's revocation check: every
// service location runs auth_request against the site router, which checks
// the X-Tapis-Token header and answers 500 for a revoked token.
func (s *Server) proxyRejectsRevoked(w http.ResponseWriter, r *http.Request) bool {
	tok := r.Header.Get("X-Tapis-Token")
	if tok == "" {
		return false
	}
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	var c struct {
		JTI string `json:"jti"`
	}
	if json.Unmarshal(payload, &c) != nil || c.JTI == "" || !s.isRevoked(c.JTI) {
		return false
	}
	if s.cfg.RevokedTokenHTML {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, "<html>\r\n<head><title>500 Internal Server Error</title></head>\r\n<body>\r\n<center><h1>500 Internal Server Error</h1></center>\r\n</body>\r\n</html>\r\n")
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusInternalServerError)
	io.WriteString(w, `{"status": "error", "message": "Token is revoked.", "version": "`+DefaultVersion+`", "result": null }`)
	return true
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *Server) routes() {
	m := http.NewServeMux()
	s.mux = m

	// Health checks (no auth).
	for _, svc := range []string{"jobs", "systems", "apps", "files"} {
		svc := svc
		m.HandleFunc("GET /v3/"+svc+"/healthcheck", s.handleHealth(svc))
		m.HandleFunc("GET /v3/"+svc+"/readycheck", s.handleHealth(svc))
	}

	// Authenticator.
	m.HandleFunc("POST /v3/oauth2/tokens", s.handleTokens(false))
	m.HandleFunc("POST /v3/oauth2/tokens/oidc", s.handleTokens(true))
	m.HandleFunc("POST /v3/oauth2/tokens/revoke", s.handleRevoke)
	m.HandleFunc("GET /v3/oauth2/clients", s.pyAuth(s.handleListClients))
	m.HandleFunc("POST /v3/oauth2/clients", s.pyAuth(s.handleCreateClient))
	m.HandleFunc("GET /v3/oauth2/clients/{client_id}", s.pyAuth(s.handleGetClient))
	m.HandleFunc("PUT /v3/oauth2/clients/{client_id}", s.pyAuth(s.handleUpdateClient))
	m.HandleFunc("DELETE /v3/oauth2/clients/{client_id}", s.pyAuth(s.handleDeleteClient))
	m.HandleFunc("POST /v3/oauth2/device/code", s.handleDeviceCode)
	m.HandleFunc("GET /v3/oauth2/device", s.handleDevicePage)
	m.HandleFunc("POST /v3/oauth2/device", s.handleDeviceSubmit)
	m.HandleFunc("GET /v3/oauth2/authorize", s.handleAuthorize)
	m.HandleFunc("POST /v3/oauth2/authorize", s.handleAuthorize)

	// Systems.
	m.HandleFunc("POST /v3/systems", s.auth(s.handleCreateSystem))
	m.HandleFunc("GET /v3/systems", s.auth(s.handleListSystems))
	m.HandleFunc("GET /v3/systems/{id}", s.auth(s.handleGetSystem))
	m.HandleFunc("POST /v3/systems/credential/{id}/user/{user}", s.auth(s.handleCreateCredential))

	// Apps.
	m.HandleFunc("POST /v3/apps", s.auth(s.handleCreateApp))
	m.HandleFunc("GET /v3/apps/{id}", s.auth(s.handleGetApp))
	m.HandleFunc("POST /v3/apps/{id}/delete", s.auth(s.handleSetDeleted(true)))
	m.HandleFunc("POST /v3/apps/{id}/undelete", s.auth(s.handleSetDeleted(false)))
	m.HandleFunc("GET /v3/apps/{id}/{version}", s.auth(s.handleGetApp))

	// Files.
	m.HandleFunc("GET /v3/files/ops/{sys}", s.auth(s.handleFilesList))
	m.HandleFunc("GET /v3/files/ops/{sys}/{path...}", s.auth(s.handleFilesList))
	m.HandleFunc("POST /v3/files/ops/{sys}", s.auth(s.handleFilesMkdir))
	m.HandleFunc("POST /v3/files/ops/{sys}/{path...}", s.auth(s.handleFilesPost))
	m.HandleFunc("DELETE /v3/files/ops/{sys}/{path...}", s.auth(s.handleFilesDelete))
	m.HandleFunc("GET /v3/files/content/{sys}/{path...}", s.auth(s.handleFilesContent))
	m.HandleFunc("POST /v3/files/utils/linux/{sys}/{path...}", s.auth(s.handleFilesLinuxOp))

	// Jobs.
	m.HandleFunc("POST /v3/jobs/submit", s.auth(s.handleSubmit))
	m.HandleFunc("GET /v3/jobs/list", s.auth(s.handleJobList))
	m.HandleFunc("GET /v3/jobs/search", s.auth(s.handleJobSearch))
	m.HandleFunc("GET /v3/jobs/{uuid}", s.auth(s.handleGetJob))
	m.HandleFunc("GET /v3/jobs/{uuid}/status", s.auth(s.handleJobStatus))
	m.HandleFunc("GET /v3/jobs/{uuid}/history", s.auth(s.handleJobHistory))
	m.HandleFunc("POST /v3/jobs/{uuid}/cancel", s.auth(s.handleCancel))
	m.HandleFunc("GET /v3/jobs/{uuid}/output/list/{path...}", s.auth(s.handleOutputList))
	m.HandleFunc("GET /v3/jobs/{uuid}/output/download/{path...}", s.auth(s.handleOutputDownload))
}

func (s *Server) handleHealth(svc string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.writeJava(w, http.StatusOK, "success", "TAPIS_HEALTHY Health check for "+svc+" service: OK", nil, nil)
	}
}

// ---------------------------------------------------------------------------
// Response envelopes
// ---------------------------------------------------------------------------

// javaEnvelope is the response shape of the Java services (jobs, apps,
// systems, files). Gson's serializeNulls() means absent fields are null.
type javaEnvelope struct {
	Result   any    `json:"result"`
	Status   string `json:"status"`
	Message  string `json:"message"`
	Version  string `json:"version"`
	Commit   string `json:"commit"`
	Build    string `json:"build"`
	Metadata any    `json:"metadata"`
}

func (s *Server) writeJava(w http.ResponseWriter, code int, status, msg string, result, metadata any) {
	env := javaEnvelope{
		Result:   result,
		Status:   status,
		Message:  msg,
		Version:  s.cfg.Version,
		Commit:   "minitapis",
		Build:    s.started.Format(time.RFC3339),
		Metadata: metadata,
	}
	writeJSON(w, code, env)
}

// writeSuccess writes a Java-service success envelope.
func (s *Server) writeSuccess(w http.ResponseWriter, code int, msg string, result any) {
	s.writeJava(w, code, "success", msg, result, nil)
}

// writeError writes a Java-service error envelope (TapisRestUtils.createErrorResponse).
func (s *Server) writeError(w http.ResponseWriter, code int, msg string) {
	s.writeJava(w, code, "error", msg, nil, nil)
}

// writeMapped writes the body produced by the shared ApiExceptionMapper,
// which the Systems, Apps and Files services use for NotFound/BadRequest
// exceptions. Its "status" is the HTTP reason phrase (e.g. "Not Found"),
// not "error".
func (s *Server) writeMapped(w http.ResponseWriter, code int, msg string) {
	s.writeJava(w, code, http.StatusText(code), msg, nil, nil)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

// authMsg formats the "jwtTenant: .. jwtUser: .. OboTenant: .. OboUser: .."
// suffix that ApiUtils.getMsgAuth adds to many messages.
func (s *Server) authMsg(user string) string {
	t := s.cfg.TenantID
	return fmt.Sprintf("jwtTenant: %s jwtUser: %s OboTenant: %s OboUser: %s", t, user, t, user)
}

// ---------------------------------------------------------------------------
// Fault injection
// ---------------------------------------------------------------------------

// Fault describes an injected failure: the next Count requests whose path
// starts with PathPrefix (and whose method equals Method, if set) are
// answered with Status and Body instead of being processed.
type Fault struct {
	PathPrefix string
	Method     string
	Count      int
	Status     int
	// Body is sent verbatim if non-empty; otherwise a Java-style error
	// envelope is generated.
	Body string
	// Delay, if set, is slept before responding (useful for client timeouts).
	Delay time.Duration
	// Header is added to the response (e.g. Retry-After on a 429).
	Header http.Header
}

type faultState struct {
	Fault
	remaining int
}

// InjectFault registers a fault. Faults are matched in registration order.
func (s *Server) InjectFault(f Fault) {
	if f.Count <= 0 {
		f.Count = 1
	}
	if f.Status == 0 {
		f.Status = http.StatusServiceUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = append(s.faults, &faultState{Fault: f, remaining: f.Count})
}

// ClearFaults removes all pending faults.
func (s *Server) ClearFaults() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = nil
}

func (s *Server) takeFault(r *http.Request) *Fault {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, f := range s.faults {
		if !strings.HasPrefix(r.URL.Path, f.PathPrefix) {
			continue
		}
		if f.Method != "" && !strings.EqualFold(f.Method, r.Method) {
			continue
		}
		f.remaining--
		out := f.Fault
		if f.remaining <= 0 {
			s.faults = append(s.faults[:i], s.faults[i+1:]...)
		}
		return &out
	}
	return nil
}

func writeFault(w http.ResponseWriter, f *Fault, s *Server) {
	if f.Delay > 0 {
		time.Sleep(f.Delay)
	}
	for k, vs := range f.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	if f.Body != "" {
		w.WriteHeader(f.Status)
		_, _ = io.WriteString(w, f.Body)
		return
	}
	s.writeError(w, f.Status, fmt.Sprintf("MINITAPIS_INJECTED_FAULT Injected HTTP %d", f.Status))
}

// sortedKeys returns the keys of m in sorted order.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// formatInstant renders t the way Java's Instant.toString() does (which is
// how Gson serializes Instants in Tapis): UTC, "Z" suffix, and a fractional
// second of 0, 3, 6 or 9 digits. Times are truncated to microseconds, the
// precision of the Postgres columns Tapis stores them in.
func formatInstant(t time.Time) string {
	t = t.UTC().Truncate(time.Microsecond)
	base := t.Format("2006-01-02T15:04:05")
	ns := t.Nanosecond()
	switch {
	case ns == 0:
		return base + "Z"
	case ns%1_000_000 == 0:
		return fmt.Sprintf("%s.%03dZ", base, ns/1_000_000)
	default:
		return fmt.Sprintf("%s.%06dZ", base, ns/1_000)
	}
}

// jtime is a timestamp serialized like a Java Instant.
type jtime time.Time

func (t jtime) MarshalJSON() ([]byte, error) { return json.Marshal(formatInstant(time.Time(t))) }

func (t *jtime) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return err
	}
	*t = jtime(v)
	return nil
}

func jnow() *jtime {
	t := jtime(time.Now().UTC())
	return &t
}

func strPtr(s string) *string { return &s }
