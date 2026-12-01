package tapiscred_test

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bbockelm/tapis-gahp/minitapis"
	"github.com/bbockelm/tapis-gahp/tapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
)

type env struct {
	mt  *minitapis.Server
	url string
}

func newEnv(t *testing.T, tokenTTL time.Duration) *env {
	return newEnvCfg(t, minitapis.Config{TokenTTL: tokenTTL})
}

func newEnvCfg(t *testing.T, cfg minitapis.Config) *env {
	t.Helper()
	cfg.DataDir = t.TempDir()
	cfg.Users = map[string]string{"alice": "secret"}
	mt, err := minitapis.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mt.Close)
	ts := httptest.NewServer(mt)
	t.Cleanup(ts.Close)
	return &env{mt: mt, url: ts.URL}
}

// whoami makes an authenticated call that fails on a bad token.
func whoami(t *testing.T, url string, src tapis.TokenSource) error {
	t.Helper()
	_, err := tapis.New(url, src).CreateClient(context.Background(), tapis.OAuthClient{})
	return err
}

func TestPasswordLoginCreatesClientAndRefreshes(t *testing.T) {
	e := newEnv(t, 4*time.Hour)
	b, err := tapiscred.PasswordLogin(context.Background(), e.url, "alice", "secret", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if b.ClientID == "" || b.ClientKey == "" || b.RefreshToken == "" || b.AccessToken == "" {
		t.Fatalf("incomplete bundle %+v", b)
	}
	if time.Until(b.AccessExpiresAt) < 3*time.Hour || time.Until(b.RefreshExpiresAt) < 300*24*time.Hour {
		t.Fatalf("expiries %v %v", b.AccessExpiresAt, b.RefreshExpiresAt)
	}
	// Pretend the token is nearly used up: issued 4h ago, 10m left.
	b.AccessIssuedAt = time.Now().Add(-4 * time.Hour)
	b.AccessExpiresAt = time.Now().Add(10 * time.Minute)
	path := filepath.Join(t.TempDir(), "cred.json")
	if err := b.Save(path); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(path); st.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", st.Mode())
	}

	src := &tapiscred.Source{Path: path}
	tok, err := src.Token(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if tok == b.AccessToken {
		t.Fatal("token was not refreshed")
	}
	after, _ := tapiscred.Load(path)
	if after.AccessToken != tok {
		t.Fatal("refreshed token not saved")
	}
	if err := whoami(t, e.url, tapis.StaticToken(tok)); err != nil {
		t.Fatalf("refreshed token rejected: %v", err)
	}
}

func TestDeviceLogin(t *testing.T) {
	e := newEnv(t, 0)
	cl, err := e.mt.AddClient(minitapis.OAuthClient{Owner: "alice", ClientID: "gahp", ClientKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	b, err := tapiscred.DeviceLogin(ctx, e.url, cl.ClientID, cl.ClientKey, func(dc *tapis.DeviceCodeResponse) {
		if dc.VerificationURI == "" || dc.UserCode == "" || time.Until(dc.Expiry(time.Now())) <= 0 {
			t.Errorf("device code response %+v", dc)
		}
		go func() {
			time.Sleep(200 * time.Millisecond) // let a poll see "not ready"
			if err := e.mt.ApproveDeviceCode(dc.UserCode, "alice", 2); err != nil {
				t.Error(err)
			}
		}()
	}, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if b.RefreshToken == "" || b.ClientKey != "k" {
		t.Fatalf("bundle %+v", b)
	}
	if d := time.Until(b.AccessExpiresAt); d < 47*time.Hour || d > 49*time.Hour {
		t.Fatalf("device token lifetime %v, want the chosen 2 days", d)
	}
	// The bundle refreshes with the stored client key.
	path := filepath.Join(t.TempDir(), "cred.json")
	if err := b.Save(path); err != nil {
		t.Fatal(err)
	}
	src := &tapiscred.Source{Path: path, Margin: 100 * time.Hour}
	if _, err := src.Token(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDeviceLoginNeedsClient(t *testing.T) {
	e := newEnv(t, 0)
	if _, err := tapiscred.DeviceLogin(context.Background(), e.url, "", "", func(*tapis.DeviceCodeResponse) {}, time.Millisecond); err == nil {
		t.Fatal("device login without a client succeeded")
	}
}

// Several processes (here, Sources) share one bundle: the lock serializes
// refreshes, so only one refresh happens and everyone gets a valid token.
func TestConcurrentSharers(t *testing.T) {
	e := newEnv(t, 4*time.Hour)
	b, err := tapiscred.PasswordLogin(context.Background(), e.url, "alice", "secret", "", "")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "cred.json")
	b.AccessExpiresAt = time.Now() // stale: everyone must refresh or reuse a refresh
	if err := b.Save(path); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	toks := make([]string, 8)
	for i := range toks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			src := &tapiscred.Source{Path: path}
			tok, err := src.Token(context.Background())
			if err != nil {
				t.Error(err)
			}
			toks[i] = tok
		}()
	}
	wg.Wait()
	for _, tok := range toks[1:] {
		if tok != toks[0] {
			t.Fatal("sharers refreshed independently instead of reusing one refresh")
		}
	}
}

// A revoked token is replaced on the next call: the proxy answers 500, with
// either JSON or an HTML error page.
func TestRevokedTokenIsRefreshed(t *testing.T) {
	for _, html := range []bool{false, true} {
		e := newEnvCfg(t, minitapis.Config{TokenTTL: 4 * time.Hour, RevokedTokenHTML: html})
		b, err := tapiscred.PasswordLogin(context.Background(), e.url, "alice", "secret", "", "")
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "cred.json")
		if err := b.Save(path); err != nil {
			t.Fatal(err)
		}
		src := &tapiscred.Source{Path: path}
		if err := e.mt.RevokeToken(b.AccessToken); err != nil {
			t.Fatal(err)
		}
		if _, err := tapis.New(e.url, src).GetSystem(context.Background(), "nope"); err != nil && !tapis.IsNotFound(err) {
			t.Fatalf("html=%v: call after revocation: %v", html, err)
		}
		if after, _ := tapiscred.Load(path); after.AccessToken == b.AccessToken {
			t.Fatalf("html=%v: revoked token was not replaced", html)
		}
	}
}

// A tenant whose tokens live less than the margin must not cause a refresh
// on every call.
func TestShortLivedTokensAreReused(t *testing.T) {
	e := newEnv(t, 10*time.Minute) // below the default 15m margin
	b, err := tapiscred.PasswordLogin(context.Background(), e.url, "alice", "secret", "", "")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "cred.json")
	if err := b.Save(path); err != nil {
		t.Fatal(err)
	}
	src := &tapiscred.Source{Path: path}
	for range 3 {
		tok, err := src.Token(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if tok != b.AccessToken {
			t.Fatal("a fresh short-lived token was refreshed")
		}
	}
}

// A bundle for another tenant is refused, not refreshed against that tenant.
func TestSourceChecksTenant(t *testing.T) {
	e := newEnv(t, 4*time.Hour)
	b, err := tapiscred.PasswordLogin(context.Background(), e.url, "alice", "secret", "", "")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "cred.json")
	if err := b.Save(path); err != nil {
		t.Fatal(err)
	}
	src := &tapiscred.Source{Path: path, BaseURL: "https://elsewhere.tapis.io"}
	if _, err := src.Token(context.Background()); err == nil {
		t.Fatal("bundle for another tenant was accepted")
	}
	src = &tapiscred.Source{Path: path, BaseURL: e.url + "/"}
	if _, err := src.Token(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestSourceForFile(t *testing.T) {
	dir := t.TempDir()
	raw := filepath.Join(dir, "tok")
	if err := os.WriteFile(raw, []byte("a.b.c\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	src, base, err := tapiscred.SourceForFile(raw)
	if err != nil || base != "" {
		t.Fatal(err, base)
	}
	if _, ok := src.(*tapis.FileToken); !ok {
		t.Fatalf("bare token gave %T", src)
	}
	bundle := filepath.Join(dir, "cred.json")
	b := &tapiscred.Bundle{BaseURL: "https://x.tapis.io", ClientID: "c", ClientKey: "k", RefreshToken: "r"}
	if err := b.Save(bundle); err != nil {
		t.Fatal(err)
	}
	src, base, err = tapiscred.SourceForFile(bundle)
	if err != nil || base != "https://x.tapis.io" {
		t.Fatal(err, base)
	}
	if _, ok := src.(*tapiscred.Source); !ok {
		t.Fatalf("bundle gave %T", src)
	}
}
