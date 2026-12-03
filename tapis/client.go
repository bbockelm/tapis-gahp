// Package tapis is a small client for the parts of the Tapis v3 REST API
// the GAHP uses: tokens, systems, apps, files and jobs.
package tapis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Envelope is the standard Tapis response wrapper.
type Envelope struct {
	Status   string          `json:"status"`
	Message  string          `json:"message"`
	Result   json.RawMessage `json:"result"`
	Version  string          `json:"version"`
	Metadata json.RawMessage `json:"metadata"`
}

// APIError is a non-2xx Tapis response.
type APIError struct {
	StatusCode int
	Message    string
	Method     string
	Path       string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("tapis %s %s: HTTP %d: %s", e.Method, e.Path, e.StatusCode, e.Message)
}

// IsNotFound reports whether err is a Tapis 404.
func IsNotFound(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.StatusCode == http.StatusNotFound
}

// TokenSource supplies the X-Tapis-Token value.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// StaticToken is a fixed JWT.
type StaticToken string

// Token returns the token.
func (s StaticToken) Token(context.Context) (string, error) { return string(s), nil }

// FileToken re-reads a JWT from a file whenever the file changes, so an
// external agent (a credmon, a cron job) can keep it fresh.
type FileToken struct {
	Path string

	mu    sync.Mutex
	mtime time.Time
	tok   string
}

// Invalidate forces the file to be re-read.
func (f *FileToken) Invalidate(string) {
	f.mu.Lock()
	f.tok = ""
	f.mu.Unlock()
}

// Token returns the file's current contents, trimmed.
func (f *FileToken) Token(context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, err := os.Stat(f.Path)
	if err != nil {
		return "", fmt.Errorf("tapis token file: %w", err)
	}
	if f.tok == "" || !st.ModTime().Equal(f.mtime) {
		b, err := os.ReadFile(f.Path)
		if err != nil {
			return "", fmt.Errorf("tapis token file: %w", err)
		}
		f.tok = strings.TrimSpace(string(b))
		f.mtime = st.ModTime()
	}
	if f.tok == "" {
		return "", fmt.Errorf("tapis token file %s is empty", f.Path)
	}
	return f.tok, nil
}

// Client calls one Tapis tenant.
type Client struct {
	BaseURL string // e.g. https://tacc.tapis.io
	Tokens  TokenSource
	HTTP    *http.Client
}

// New returns a client for baseURL.
//
// There is no whole-request timeout: a large upload or download may take
// hours, so callers bound requests with their context. Connecting and
// waiting for response headers are bounded here.
func New(baseURL string, tokens TokenSource) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.ResponseHeaderTimeout = 5 * time.Minute
	tr.TLSHandshakeTimeout = 30 * time.Second
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		Tokens:  tokens,
		HTTP:    &http.Client{Transport: tr, CheckRedirect: sameOriginRedirect},
	}
}

// sameOriginRedirect follows a redirect only to the same scheme and host.
// net/http keeps custom headers (X-Tapis-Token) across a redirect to
// another host, and a 307 or 308 re-sends a token grant's body.
func sameOriginRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	from := via[0].URL
	if !strings.EqualFold(req.URL.Scheme, from.Scheme) || !strings.EqualFold(req.URL.Host, from.Host) {
		return fmt.Errorf("refusing a redirect from %s://%s to %s://%s", from.Scheme, from.Host, req.URL.Scheme, req.URL.Host)
	}
	return nil
}

// Invalidator is implemented by token sources that can drop a cached token
// the server rejected.
type Invalidator interface {
	Invalidate(token string)
}

// Retries is how many times an idempotent request is retried after a
// transient failure (connection error, 429, 502, 503, 504).
var Retries = 3

// RetryBackoff is the pause before retry n (1-based); tests shorten it.
var RetryBackoff = func(n int) time.Duration { return time.Duration(n*n) * time.Second }

func badTokenMessage(msg string) bool {
	for _, m := range []string{"Invalid Tapis token", "Could not parse the Tapis access token", "No access token found"} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}

// sshCredentialMessage says a 401 is about the user's login on a
// system's host (no SSH credential there yet), not about the token.
func sshCredentialMessage(msg string) bool {
	return strings.Contains(msg, "MISSING_CREDENTIALS") || strings.Contains(msg, "CRED_NOT_FOUND")
}

func revokedMessage(msg string) bool {
	return strings.Contains(msg, "Token is revoked") ||
		strings.HasPrefix(strings.TrimSpace(msg), "<") // an HTML error page from the proxy
}

func transient(err error, status int) bool {
	if err != nil {
		return true
	}
	switch status {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// escapePath escapes each segment of a slash-separated path.
func escapePath(p string) string {
	segs := strings.Split(strings.Trim(p, "/"), "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return strings.Join(segs, "/")
}

func (c *Client) newRequest(ctx context.Context, method, p string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+p, body)
	if err != nil {
		return nil, err
	}
	if c.Tokens != nil {
		tok, err := c.Tokens.Token(ctx)
		if err != nil {
			return nil, err
		}
		req.Header.Set("X-Tapis-Token", tok)
	}
	req.Header.Set("Accept", "application/json")
	return req, nil
}

func (c *Client) apiError(req *http.Request, resp *http.Response) *APIError {
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	msg := strings.TrimSpace(string(b))
	var env Envelope
	if json.Unmarshal(b, &env) == nil && env.Message != "" {
		msg = env.Message
	}
	if len(msg) > 1024 {
		msg = msg[:1024] + "..."
	}
	return &APIError{StatusCode: resp.StatusCode, Message: msg, Method: req.Method, Path: req.URL.Path}
}

// do sends the request mk builds. A 401 invalidates the token and is tried
// once more. When idempotent, transient failures are retried with backoff;
// mk must then build a fresh body each time.
func (c *Client) do(ctx context.Context, idempotent bool, mk func() (*http.Request, error)) (*http.Response, error) {
	reauthed := false
	for attempt := 0; ; attempt++ {
		req, err := mk()
		if err != nil {
			return nil, err
		}
		resp, err := c.HTTP.Do(req)
		status := 0
		if err == nil {
			status = resp.StatusCode
			if status/100 == 2 {
				return resp, nil
			}
		}
		// A bad token comes back three ways: 401 from the Java services;
		// 400 "Invalid Tapis token." from the Python ones; and, for a
		// revoked token, 500 from the proxy, with JSON ("Token is
		// revoked.") or an HTML error page. The Files service also
		// answers 401 for a system with no SSH credential yet, which no
		// other token would change.
		if err == nil && (status == http.StatusUnauthorized || status == http.StatusBadRequest ||
			status == http.StatusInternalServerError) && !reauthed {
			if inv, ok := c.Tokens.(Invalidator); ok {
				ae := c.apiError(req, resp) // consumes the body
				if status == http.StatusBadRequest && !badTokenMessage(ae.Message) ||
					status == http.StatusInternalServerError && !revokedMessage(ae.Message) ||
					status == http.StatusUnauthorized && sshCredentialMessage(ae.Message) {
					return nil, ae
				}
				inv.Invalidate(req.Header.Get("X-Tapis-Token"))
				reauthed = true
				attempt--
				continue
			}
		}
		if !idempotent || attempt >= Retries || !transient(err, status) || ctx.Err() != nil {
			if err != nil {
				return nil, err
			}
			return nil, c.apiError(req, resp)
		}
		if resp != nil {
			resp.Body.Close()
		}
		select {
		case <-time.After(RetryBackoff(attempt + 1)):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// call sends a JSON request (in may be nil) and decodes the envelope's
// result into out (which may be nil). GET, DELETE and PUT are retried on
// transient errors; POST only when idempotent is set by the caller.
func (c *Client) call(ctx context.Context, method, p string, in, out any) error {
	return c.callRetry(ctx, method != http.MethodPost, method, p, in, out)
}

func (c *Client) callRetry(ctx context.Context, idempotent bool, method, p string, in, out any) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	resp, err := c.do(ctx, idempotent, func() (*http.Request, error) {
		var r io.Reader
		if body != nil {
			r = bytes.NewReader(body)
		}
		req, err := c.newRequest(ctx, method, p, r)
		if err == nil && body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		return req, err
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var env Envelope
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return fmt.Errorf("tapis %s %s: decoding response: %w", method, p, err)
	}
	if out != nil && len(env.Result) > 0 && string(env.Result) != "null" {
		if err := json.Unmarshal(env.Result, out); err != nil {
			return fmt.Errorf("tapis %s %s: decoding result: %w", method, p, err)
		}
	}
	return nil
}

// ---- Authentication ----

// TokenResponse is the result of POST /v3/oauth2/tokens.
type TokenResponse struct {
	AccessToken struct {
		AccessToken string `json:"access_token"`
		ExpiresAt   string `json:"expires_at"`
		ExpiresIn   int64  `json:"expires_in"`
	} `json:"access_token"`
	RefreshToken *struct {
		RefreshToken string `json:"refresh_token"`
		ExpiresAt    string `json:"expires_at"`
		ExpiresIn    int64  `json:"expires_in"`
	} `json:"refresh_token,omitempty"`
}

// PasswordToken exchanges a username and password for a JWT.
func (c *Client) PasswordToken(ctx context.Context, username, password string) (*TokenResponse, error) {
	var tr TokenResponse
	err := c.call(ctx, http.MethodPost, "/v3/oauth2/tokens", map[string]string{
		"username":   username,
		"password":   password,
		"grant_type": "password",
	}, &tr)
	if err != nil {
		return nil, err
	}
	if tr.AccessToken.AccessToken == "" {
		return nil, errors.New("tapis token response has no access_token")
	}
	return &tr, nil
}

// PasswordTokenSource logs in with a password and renews the JWT before it
// expires.
type PasswordTokenSource struct {
	Client             *Client // used without Tokens
	Username, Password string

	mu      sync.Mutex
	tok     string
	expires time.Time
}

// Invalidate drops tok if it is the cached token, forcing a new login.
func (p *PasswordTokenSource) Invalidate(tok string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tok == tok {
		p.tok = ""
	}
}

// Token returns a JWT with at least a minute of life left.
func (p *PasswordTokenSource) Token(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tok != "" && time.Until(p.expires) > time.Minute {
		return p.tok, nil
	}
	anon := *p.Client
	anon.Tokens = nil
	tr, err := anon.PasswordToken(ctx, p.Username, p.Password)
	if err != nil {
		return "", err
	}
	p.tok = tr.AccessToken.AccessToken
	life := time.Duration(tr.AccessToken.ExpiresIn) * time.Second
	if life <= 0 {
		life = 4 * time.Hour
	}
	p.expires = time.Now().Add(life)
	return p.tok, nil
}

// ---- Systems and apps ----

// System is the subset of a Tapis system definition the GAHP reads.
type System struct {
	ID            string `json:"id"`
	Host          string `json:"host"`
	SystemType    string `json:"systemType"`
	RootDir       string `json:"rootDir"`
	CanExec       bool   `json:"canExec"`
	JobWorkingDir string `json:"jobWorkingDir"`
	Enabled       bool   `json:"enabled"`
}

// GetSystem fetches a system.
func (c *Client) GetSystem(ctx context.Context, id string) (*System, error) {
	var s System
	if err := c.call(ctx, http.MethodGet, "/v3/systems/"+url.PathEscape(id), nil, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// App is the subset of a Tapis app definition the GAHP reads.
type App struct {
	ID             string `json:"id"`
	Version        string `json:"version"`
	JobType        string `json:"jobType"`
	Runtime        string `json:"runtime"`
	ContainerImage string `json:"containerImage"`
	Enabled        bool   `json:"enabled"`
	JobAttributes  struct {
		ExecSystemID string `json:"execSystemId"`
	} `json:"jobAttributes"`
}

// GetApp fetches an app; an empty version means the latest.
func (c *Client) GetApp(ctx context.Context, id, version string) (*App, error) {
	p := "/v3/apps/" + url.PathEscape(id)
	if version != "" {
		p += "/" + url.PathEscape(version)
	}
	var a App
	if err := c.call(ctx, http.MethodGet, p, nil, &a); err != nil {
		return nil, err
	}
	return &a, nil
}

// ---- Files ----

// FileInfo is one entry of a file listing.
type FileInfo struct {
	Name         string `json:"name"`
	Path         string `json:"path"`
	URL          string `json:"url"`
	Type         string `json:"type"` // "file", "dir", "symbolic_link", "other", "unknown"
	Size         int64  `json:"size"`
	LastModified string `json:"lastModified"`
}

// IsDir reports whether the entry is a directory.
func (f FileInfo) IsDir() bool { return f.Type == "dir" }

// ListFiles lists path on system. Listing a file returns that file. The
// Files service pages at most 1000 entries per request.
func (c *Client) ListFiles(ctx context.Context, system, p string) ([]FileInfo, error) {
	const page = 1000
	var all []FileInfo
	for offset := 0; ; offset += page {
		var out []FileInfo
		q := fmt.Sprintf("/v3/files/ops/%s/%s?limit=%d&offset=%d", url.PathEscape(system), escapePath(p), page, offset)
		if err := c.call(ctx, http.MethodGet, q, nil, &out); err != nil {
			return nil, err
		}
		all = append(all, out...)
		if len(out) < page {
			return all, nil
		}
	}
}

// Mkdir creates a directory, with parents.
func (c *Client) Mkdir(ctx context.Context, system, p string) error {
	return c.callRetry(ctx, true, http.MethodPost, "/v3/files/ops/"+url.PathEscape(system),
		map[string]string{"path": p}, nil)
}

// Chmod sets a path's mode (octal digits, e.g. "700") with the Files
// service's native Linux operation. It is not recursive.
func (c *Client) Chmod(ctx context.Context, system, p, mode string) error {
	return c.callRetry(ctx, true, http.MethodPost,
		"/v3/files/utils/linux/"+url.PathEscape(system)+"/"+escapePath(p),
		map[string]string{"operation": "CHMOD", "argument": mode}, nil)
}

// Upload writes the contents open returns to path on system, creating
// parent directories. Uploads overwrite, so they are retried on transient
// errors; open is called again for each attempt.
func (c *Client) Upload(ctx context.Context, system, p string, open func() (io.ReadCloser, error)) error {
	resp, err := c.do(ctx, true, func() (*http.Request, error) {
		src, err := open()
		if err != nil {
			return nil, err
		}
		pr, pw := io.Pipe()
		mw := multipart.NewWriter(pw)
		go func() {
			defer src.Close()
			part, err := mw.CreateFormFile("file", pathBase(p))
			if err == nil {
				_, err = io.Copy(part, src)
			}
			if err == nil {
				err = mw.Close()
			}
			pw.CloseWithError(err)
		}()
		req, err := c.newRequest(ctx, http.MethodPost, "/v3/files/ops/"+url.PathEscape(system)+"/"+escapePath(p), pr)
		if err != nil {
			pr.Close()
			return nil, err
		}
		req.Header.Set("Content-Type", mw.FormDataContentType())
		return req, nil
	})
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// UploadBytes uploads an in-memory file.
func (c *Client) UploadBytes(ctx context.Context, system, p string, data []byte) error {
	return c.Upload(ctx, system, p, func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	})
}

func pathBase(p string) string {
	p = strings.TrimRight(p, "/")
	if i := strings.LastIndex(p, "/"); i >= 0 {
		return p[i+1:]
	}
	return p
}

// Download returns the contents of the file at path. The caller closes it.
func (c *Client) Download(ctx context.Context, system, p string) (io.ReadCloser, error) {
	resp, err := c.do(ctx, true, func() (*http.Request, error) {
		req, err := c.newRequest(ctx, http.MethodGet, "/v3/files/content/"+url.PathEscape(system)+"/"+escapePath(p), nil)
		if err == nil {
			req.Header.Set("Accept", "*/*")
		}
		return req, err
	})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// Delete removes a file or directory (recursively).
func (c *Client) Delete(ctx context.Context, system, p string) error {
	return c.call(ctx, http.MethodDelete, "/v3/files/ops/"+url.PathEscape(system)+"/"+escapePath(p), nil, nil)
}

// ---- Jobs ----

// FileInput is a job input Tapis stages itself.
type FileInput struct {
	// Name must match an input the app defines; leave it empty otherwise.
	Name       string `json:"name,omitempty"`
	SourceURL  string `json:"sourceUrl"`
	TargetPath string `json:"targetPath,omitempty"`
}

// KeyValue is an environment variable.
type KeyValue struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Arg is one entry of an argument list.
type Arg struct {
	Name string `json:"name,omitempty"`
	Arg  string `json:"arg"`
}

// ParameterSet carries arguments, environment and scheduler options.
type ParameterSet struct {
	AppArgs          []Arg      `json:"appArgs,omitempty"`
	ContainerArgs    []Arg      `json:"containerArgs,omitempty"`
	SchedulerOptions []Arg      `json:"schedulerOptions,omitempty"`
	EnvVariables     []KeyValue `json:"envVariables,omitempty"`
	ArchiveFilter    *struct {
		Includes []string `json:"includes,omitempty"`
		Excludes []string `json:"excludes,omitempty"`
	} `json:"archiveFilter,omitempty"`
}

// SubmitRequest is the body of POST /v3/jobs/submit.
type SubmitRequest struct {
	Name         string `json:"name"`
	AppID        string `json:"appId"`
	AppVersion   string `json:"appVersion"`
	Description  string `json:"description,omitempty"`
	ExecSystemID string `json:"execSystemId,omitempty"`
	// JobType is FORK or BATCH; empty takes the app's.
	JobType                string         `json:"jobType,omitempty"`
	ExecSystemExecDir      string         `json:"execSystemExecDir,omitempty"`
	ExecSystemInputDir     string         `json:"execSystemInputDir,omitempty"`
	ExecSystemOutputDir    string         `json:"execSystemOutputDir,omitempty"`
	ExecSystemLogicalQueue string         `json:"execSystemLogicalQueue,omitempty"`
	ArchiveSystemID        string         `json:"archiveSystemId,omitempty"`
	ArchiveSystemDir       string         `json:"archiveSystemDir,omitempty"`
	NodeCount              int64          `json:"nodeCount,omitempty"`
	CoresPerNode           int64          `json:"coresPerNode,omitempty"`
	MemoryMB               int64          `json:"memoryMB,omitempty"`
	MaxMinutes             int64          `json:"maxMinutes,omitempty"`
	FileInputs             []FileInput    `json:"fileInputs,omitempty"`
	ParameterSet           *ParameterSet  `json:"parameterSet,omitempty"`
	Tags                   []string       `json:"tags,omitempty"`
	Notes                  map[string]any `json:"notes,omitempty"`
	// ArchiveMode is ALWAYS, SKIP_ON_FAIL or NEVER.
	ArchiveMode string `json:"archiveMode,omitempty"`
}

// Job is the subset of a Tapis job the GAHP reads.
type Job struct {
	UUID                string          `json:"uuid"`
	Name                string          `json:"name"`
	Status              string          `json:"status"`
	Condition           string          `json:"condition"`
	LastMessage         string          `json:"lastMessage"`
	Created             string          `json:"created"`
	RemoteStarted       string          `json:"remoteStarted"`
	RemoteEnded         string          `json:"remoteEnded"`
	RemoteJobID         string          `json:"remoteJobId"`
	RemoteResultInfo    string          `json:"remoteResultInfo"`
	RemoteOutcome       string          `json:"remoteOutcome"`
	ExecSystemID        string          `json:"execSystemId"`
	ExecSystemExecDir   string          `json:"execSystemExecDir"`
	ExecSystemOutputDir string          `json:"execSystemOutputDir"`
	ArchiveSystemID     string          `json:"archiveSystemId"`
	ArchiveSystemDir    string          `json:"archiveSystemDir"`
	Notes               json.RawMessage `json:"notes"`
	Tags                []string        `json:"tags"`
}

// Terminal Tapis job states.
const (
	StatusFinished  = "FINISHED"
	StatusCancelled = "CANCELLED"
	StatusFailed    = "FAILED"
)

// IsTerminal reports whether a Tapis job status is final.
func IsTerminal(status string) bool {
	switch status {
	case StatusFinished, StatusCancelled, StatusFailed:
		return true
	}
	return false
}

// SubmitJob submits a job and returns it.
func (c *Client) SubmitJob(ctx context.Context, req *SubmitRequest) (*Job, error) {
	var j Job
	if err := c.call(ctx, http.MethodPost, "/v3/jobs/submit", req, &j); err != nil {
		return nil, err
	}
	if j.UUID == "" {
		return nil, errors.New("tapis job submit returned no uuid")
	}
	return &j, nil
}

// GetJob fetches a job.
func (c *Client) GetJob(ctx context.Context, uuid string) (*Job, error) {
	var j Job
	if err := c.call(ctx, http.MethodGet, "/v3/jobs/"+url.PathEscape(uuid), nil, &j); err != nil {
		return nil, err
	}
	if j.UUID != uuid {
		return nil, fmt.Errorf("asked for job %s, the server returned job %q", uuid, j.UUID)
	}
	return &j, nil
}

// JobSummary is an entry of a jobs list or search (JobListDTO).
type JobSummary struct {
	UUID         string  `json:"uuid"`
	Name         string  `json:"name"`
	Status       string  `json:"status"`
	Condition    *string `json:"condition"`
	ExecSystemID string  `json:"execSystemId"`
}

// SearchJobs lists the caller's jobs matching conds, GET /v3/jobs/search
// conditions such as "status.nin": "FINISHED,FAILED" or "tags.contains":
// "x" (ANDed), reading every page.
func (c *Client) SearchJobs(ctx context.Context, conds url.Values) ([]JobSummary, error) {
	const pageSize = 100
	var out []JobSummary
	for skip := 0; ; skip += pageSize {
		q := url.Values{}
		for k, v := range conds {
			q[k] = v
		}
		q.Set("limit", strconv.Itoa(pageSize))
		q.Set("skip", strconv.Itoa(skip))
		q.Set("orderBy", "uuid")
		var page []JobSummary
		if err := c.callRetry(ctx, true, http.MethodGet, "/v3/jobs/search?"+q.Encode(), nil, &page); err != nil {
			return nil, err
		}
		out = append(out, page...)
		if len(page) < pageSize {
			return out, nil
		}
	}
}

// CancelJob asks Tapis to cancel a job. Tapis answers 409 when the job is
// already terminal; that counts as success.
func (c *Client) CancelJob(ctx context.Context, uuid string) error {
	err := c.callRetry(ctx, true, http.MethodPost, "/v3/jobs/"+url.PathEscape(uuid)+"/cancel", nil, nil)
	var ae *APIError
	if errors.As(err, &ae) && ae.StatusCode == http.StatusConflict {
		return nil
	}
	return err
}

// Call sends a JSON request (in may be nil) to path (with any query) and
// decodes the envelope's result into out (which may be nil). Only GET,
// PUT and DELETE are retried.
func (c *Client) Call(ctx context.Context, method, path string, in, out any) error {
	return c.call(ctx, method, path, in, out)
}

// GetJSON fetches path and decodes the envelope's result into out.
func (c *Client) GetJSON(ctx context.Context, path string, out any) error {
	return c.call(ctx, http.MethodGet, path, nil, out)
}
