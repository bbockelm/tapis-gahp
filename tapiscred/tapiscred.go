// Package tapiscred creates, stores and refreshes Tapis credentials.
//
// A Bundle is a refreshable credential: an OAuth2 client (id and key) and
// a refresh token, plus the current access token. A Store keeps a bundle:
// FileStore in a JSON file, mode 0600, or the credd store in package
// tapiscred/credd. A Source hands out access tokens from a store and
// refreshes the bundle when the access token nears expiry. A FileStore
// serializes refreshes across processes with a lock file, so the
// htcondor-tapis tool and any number of GAHPs can share one bundle.
package tapiscred

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/bbockelm/tapis-gahp/tapis"
)

// Bundle is a refreshable Tapis credential.
type Bundle struct {
	Version          int       `json:"version"`
	BaseURL          string    `json:"base_url"`
	Username         string    `json:"username,omitempty"`
	ClientID         string    `json:"client_id"`
	ClientKey        string    `json:"client_key"`
	RefreshToken     string    `json:"refresh_token"`
	RefreshExpiresAt time.Time `json:"refresh_expires_at"`
	AccessToken      string    `json:"access_token,omitempty"`
	AccessExpiresAt  time.Time `json:"access_expires_at"`
	// AccessIssuedAt is when this bundle obtained the access token.
	AccessIssuedAt time.Time `json:"access_issued_at,omitzero"`
}

// IsBundle reports whether data looks like a bundle rather than a bare
// access token.
func IsBundle(data []byte) bool {
	return strings.HasPrefix(strings.TrimSpace(string(data)), "{")
}

// Load reads a bundle file.
func Load(path string) (*Bundle, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseBundle(raw, path)
}

// ParseBundle decodes a bundle; name identifies it in errors.
func ParseBundle(raw []byte, name string) (*Bundle, error) {
	var b Bundle
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, fmt.Errorf("%s is not a Tapis credential bundle: %w", name, err)
	}
	if b.BaseURL == "" || b.RefreshToken == "" || b.ClientID == "" {
		return nil, fmt.Errorf("%s is missing base_url, client_id or refresh_token", name)
	}
	return &b, nil
}

// Marshal encodes the bundle as indented JSON.
func (b *Bundle) Marshal() ([]byte, error) {
	b.Version = 1
	raw, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

// Save writes the bundle atomically with mode 0600.
func (b *Bundle) Save(path string) error {
	raw, err := b.Marshal()
	if err != nil {
		return err
	}
	return WriteFileAtomic(path, raw, 0o600)
}

// ---- stores ----

// Store keeps one bundle.
type Store interface {
	Load(ctx context.Context) (*Bundle, error)
	Save(ctx context.Context, b *Bundle) error
	// Lock serializes refreshes with other processes sharing the store,
	// for stores that need it; it returns the unlock function.
	Lock(ctx context.Context) (func(), error)
	// String names the store in messages.
	String() string
}

// FileStore is a bundle in a file, mode 0600, locked with <path>.lock.
type FileStore struct{ Path string }

func (f FileStore) Load(context.Context) (*Bundle, error)   { return Load(f.Path) }
func (f FileStore) Save(_ context.Context, b *Bundle) error { return b.Save(f.Path) }
func (f FileStore) Lock(context.Context) (func(), error)    { return lockFile(f.Path + ".lock") }
func (f FileStore) String() string                          { return f.Path }

// LockFile takes an exclusive advisory lock on path, creating it if needed,
// and returns the unlock function.
func LockFile(path string) (func(), error) { return lockFile(path) }

// WriteFileAtomic writes data to a temporary file beside path, syncs it,
// and renames it into place, so readers never see a partial file.
func WriteFileAtomic(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			os.Remove(name)
		}
	}()
	if err := tmp.Chmod(mode); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	ok = true
	return nil
}

// apply records a token response.
func (b *Bundle) apply(tr *tapis.TokenResponse, now time.Time) {
	b.AccessToken = tr.AccessToken.AccessToken
	b.AccessExpiresAt = expiry(tr.AccessToken.AccessToken, tr.AccessToken.ExpiresIn, now)
	b.AccessIssuedAt = now
	if tr.RefreshToken != nil && tr.RefreshToken.RefreshToken != "" {
		b.RefreshToken = tr.RefreshToken.RefreshToken
		b.RefreshExpiresAt = expiry(tr.RefreshToken.RefreshToken, tr.RefreshToken.ExpiresIn, now)
	}
}

// expiry prefers the token's own exp claim, then expires_in.
func expiry(jwt string, expiresIn int64, now time.Time) time.Time {
	if exp, ok := JWTExpiry(jwt); ok {
		return exp
	}
	if expiresIn > 0 {
		return now.Add(time.Duration(expiresIn) * time.Second)
	}
	return time.Time{}
}

// jwtClaims decodes a JWT's claims without verifying it.
func jwtClaims(jwt string, into any) bool {
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	return err == nil && json.Unmarshal(payload, into) == nil
}

// JWTUsername reads the tapis/username claim of a JWT without verifying it.
func JWTUsername(jwt string) string {
	var c struct {
		Username string `json:"tapis/username"`
	}
	jwtClaims(jwt, &c)
	return c.Username
}

// JWTExpiry reads the exp claim of a JWT without verifying it.
func JWTExpiry(jwt string) (time.Time, bool) {
	var claims struct {
		Exp float64 `json:"exp"`
	}
	if !jwtClaims(jwt, &claims) || claims.Exp == 0 {
		return time.Time{}, false
	}
	return time.Unix(int64(claims.Exp), 0), true
}

// ErrNoCredential means the store holds no credential for the user. A Store
// returns an error that wraps it.
var ErrNoCredential = errors.New("no Tapis credential")

// ErrRefreshExpired means the refresh token can no longer be used; the user
// must log in again.
var ErrRefreshExpired = errors.New("the Tapis refresh token has expired; run `htcondor-tapis login` again")

// Refresh exchanges the refresh token for new tokens.
func (b *Bundle) Refresh(ctx context.Context, c *tapis.Client) error {
	now := time.Now()
	if !b.RefreshExpiresAt.IsZero() && now.After(b.RefreshExpiresAt) {
		return ErrRefreshExpired
	}
	tr, err := c.RefreshToken(ctx, b.RefreshToken, b.ClientID, b.ClientKey)
	if err != nil {
		return fmt.Errorf("refreshing Tapis token: %w", err)
	}
	b.apply(tr, now)
	return nil
}

// ---- logging in ----

// PasswordLogin logs in with a username and password. Without a client it
// first creates one (owned by the user), because Tapis issues refresh
// tokens only to grants that present a client.
func PasswordLogin(ctx context.Context, baseURL, username, password, clientID, clientKey string) (*Bundle, error) {
	c := tapis.New(baseURL, nil)
	if clientID == "" {
		first, err := c.PasswordToken(ctx, username, password)
		if err != nil {
			return nil, err
		}
		authed := tapis.New(baseURL, tapis.StaticToken(first.AccessToken.AccessToken))
		cl, err := authed.CreateClient(ctx, tapis.OAuthClient{
			DisplayName: "htcondor-tapis", Description: "Created by htcondor-tapis for HTCondor",
		})
		if err != nil {
			return nil, fmt.Errorf("creating a Tapis OAuth client: %w", err)
		}
		clientID, clientKey = cl.ClientID, cl.ClientKey
	}
	tr, err := c.PasswordTokenWithClient(ctx, username, password, clientID, clientKey)
	if err != nil {
		return nil, err
	}
	b := &Bundle{BaseURL: baseURL, Username: username, ClientID: clientID, ClientKey: clientKey}
	b.apply(tr, time.Now())
	if b.RefreshToken == "" {
		return nil, errors.New("Tapis issued no refresh token; check the client id and key")
	}
	return b, nil
}

// DeviceLogin runs the device authorization flow: notify is called with the
// URL and code for the user to approve in a browser, then DeviceLogin waits
// for approval. clientKey is not sent (Tapis looks it up), but it is needed
// later to refresh, so it is stored in the bundle.
func DeviceLogin(ctx context.Context, baseURL, clientID, clientKey string, notify func(*tapis.DeviceCodeResponse), interval time.Duration) (*Bundle, error) {
	if clientID == "" || clientKey == "" {
		return nil, errors.New("device login needs an OAuth client id and key (create one with `htcondor-tapis create-client`)")
	}
	c := tapis.New(baseURL, nil)
	dc, err := c.StartDeviceCode(ctx, clientID)
	if err != nil {
		return nil, err
	}
	notify(dc)
	tr, err := c.PollDeviceToken(ctx, dc, clientID, interval)
	if err != nil {
		return nil, err
	}
	b := &Bundle{BaseURL: baseURL, ClientID: clientID, ClientKey: clientKey}
	b.apply(tr, time.Now())
	b.Username = JWTUsername(b.AccessToken)
	if b.RefreshToken == "" {
		return nil, errors.New("Tapis issued no refresh token for the device login")
	}
	return b, nil
}

// ---- Source ----

// Source hands out access tokens from a stored bundle, refreshing the
// bundle when the access token has less than Margin left. It implements
// tapis.TokenSource and tapis.Invalidator.
type Source struct {
	// Store holds the bundle. If nil, the bundle is the file at Path.
	Store Store
	Path  string
	// BaseURL, if set, is the tenant the bundle must belong to: a bundle
	// for another tenant is refused rather than refreshed against it.
	BaseURL string
	// Margin is the remaining lifetime below which the access token is
	// refreshed. Default 15 minutes.
	Margin time.Duration
	// HTTP overrides the client used for refreshes (tests).
	Client func(baseURL string) *tapis.Client

	mu      sync.Mutex
	tok     string
	exp     time.Time
	iat     time.Time
	invalid string // a token the server rejected
}

func (s *Source) margin() time.Duration {
	if s.Margin <= 0 {
		return 15 * time.Minute
	}
	return s.Margin
}

func (s *Source) client(baseURL string) *tapis.Client {
	if s.Client != nil {
		return s.Client(baseURL)
	}
	return tapis.New(baseURL, nil)
}

// Invalidate marks tok as rejected, forcing a refresh.
func (s *Source) Invalidate(tok string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.invalid = tok
	if s.tok == tok {
		s.tok = ""
	}
}

func (s *Source) store() Store {
	if s.Store != nil {
		return s.Store
	}
	return FileStore{Path: s.Path}
}

// usable reports whether tok, issued at iat (if known), can be handed out.
// The margin is capped at a quarter of the token's lifetime, so a tenant
// whose tokens live less than the margin does not cause a refresh on every
// call.
func (s *Source) usable(tok string, exp, iat time.Time) bool {
	if tok == "" || tok == s.invalid {
		return false
	}
	m := s.margin()
	if !iat.IsZero() && exp.After(iat) {
		m = min(m, exp.Sub(iat)/4)
	}
	return time.Until(exp) > m
}

// Token returns a current access token.
func (s *Source) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.usable(s.tok, s.exp, s.iat) {
		return s.tok, nil
	}
	st := s.store()
	unlock, err := st.Lock(ctx)
	if err != nil {
		return "", err
	}
	defer unlock()
	b, err := st.Load(ctx)
	if err != nil {
		return "", err
	}
	if s.BaseURL != "" && strings.TrimRight(b.BaseURL, "/") != strings.TrimRight(s.BaseURL, "/") {
		return "", fmt.Errorf("the Tapis credential in %s is for %s, not %s", st, b.BaseURL, s.BaseURL)
	}
	// Another process may have refreshed since we last looked.
	if !s.usable(b.AccessToken, b.AccessExpiresAt, b.AccessIssuedAt) {
		if err := b.Refresh(ctx, s.client(b.BaseURL)); err != nil {
			return "", err
		}
		if err := st.Save(ctx, b); err != nil {
			return "", fmt.Errorf("saving refreshed credential to %s: %w", st, err)
		}
	}
	s.tok, s.exp, s.iat, s.invalid = b.AccessToken, b.AccessExpiresAt, b.AccessIssuedAt, ""
	return s.tok, nil
}

// ---- access-token files ----

// Formats for WriteAccessToken.
const (
	FormatRaw     = "raw"     // the JWT alone (what TAPIS_GAHP_TOKEN_FILE reads)
	FormatCredmon = "credmon" // HTCondor credmon .use JSON
)

// WriteAccessToken writes the bundle's access token to path atomically.
func WriteAccessToken(path string, b *Bundle, format string, mode os.FileMode) error {
	var data []byte
	switch format {
	case "", FormatRaw:
		data = []byte(b.AccessToken + "\n")
	case FormatCredmon:
		var err error
		data, err = json.Marshal(map[string]any{
			"access_token": b.AccessToken,
			"token_type":   "Bearer",
			"expires_in":   int64(time.Until(b.AccessExpiresAt).Seconds()),
			"expires_at":   float64(b.AccessExpiresAt.Unix()),
		})
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown access-token format %q", format)
	}
	return WriteFileAtomic(path, data, mode)
}

// SourceForFile returns a token source for a credential file holding either
// a bundle (refreshed in place) or a bare access token (re-read whenever the
// file changes), and the bundle's tenant URL ("" for a bare token).
func SourceForFile(path string) (tapis.TokenSource, string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, "", err
	}
	if IsBundle(raw) {
		b, err := Load(path)
		if err != nil {
			return nil, "", err
		}
		return &Source{Path: path}, b.BaseURL, nil
	}
	return &tapis.FileToken{Path: path}, "", nil
}
