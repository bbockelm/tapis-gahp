package credd

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bbockelm/tapis-gahp/tapiscred"
)

const tacc = "https://tacc.tapis.io"

func jwt(iss string, n int) string {
	enc := base64.RawURLEncoding.EncodeToString
	c, _ := json.Marshal(map[string]any{"iss": iss, "n": n})
	return enc([]byte(`{"alg":"RS256"}`)) + "." + enc(c) + ".sig"
}

// fakeCredd is a credential the test replaces, and a count of reads.
type fakeCredd struct {
	mu    sync.Mutex
	doc   []byte
	reads int
}

func (f *fakeCredd) set(tok string, exp time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.doc, _ = json.Marshal(map[string]any{"access_token": tok, "token_type": "Bearer", "expires_at": float64(exp.Unix())})
}

func (f *fakeCredd) load(context.Context) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	if f.doc == nil {
		return nil, fmt.Errorf("%w: nothing stored", ErrNotStored)
	}
	return f.doc, nil
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func newSource(f *fakeCredd, c *clock) *Source {
	return &Source{BaseURL: tacc, load: f.load, now: c.now}
}

func TestAnAccessTokenIsServedUntilItNearsExpiry(t *testing.T) {
	c := &clock{time.Unix(1_000_000, 0)}
	f := &fakeCredd{}
	f.set(jwt(tacc+"/v3/tokens", 1), c.t.Add(4*time.Hour))
	s := newSource(f, c)

	for range 3 {
		if tok, err := s.Token(t.Context()); err != nil || tok != jwt(tacc+"/v3/tokens", 1) {
			t.Fatalf("Token = %q, %v", tok, err)
		}
	}
	if f.reads != 1 {
		t.Errorf("read the credd %d times for a fresh token; want 1", f.reads)
	}

	// The API server replaced it; we see that once ours nears expiry.
	f.set(jwt(tacc+"/v3/tokens", 2), c.t.Add(6*time.Hour))
	c.t = c.t.Add(3*time.Hour + 50*time.Minute)
	tok, err := s.Token(t.Context())
	if err != nil || tok != jwt(tacc+"/v3/tokens", 2) {
		t.Fatalf("near expiry: Token = %q, %v; want the replacement", tok, err)
	}
}

func TestANotYetReplacedTokenIsReadAtMostOnceAMinute(t *testing.T) {
	c := &clock{time.Unix(1_000_000, 0)}
	f := &fakeCredd{}
	f.set(jwt(tacc+"/v3/tokens", 1), c.t.Add(10*time.Minute)) // already inside the margin
	s := newSource(f, c)
	for range 5 {
		if _, err := s.Token(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if f.reads != 1 {
		t.Errorf("reads = %d within a minute; want 1", f.reads)
	}
	c.t = c.t.Add(2 * time.Minute)
	if _, err := s.Token(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.reads != 2 {
		t.Errorf("reads = %d after a minute; want 2", f.reads)
	}
}

func TestAnExpiredTokenIsAnError(t *testing.T) {
	c := &clock{time.Unix(1_000_000, 0)}
	f := &fakeCredd{}
	f.set(jwt(tacc+"/v3/tokens", 1), c.t.Add(-time.Minute))
	_, err := newSource(f, c).Token(t.Context())
	if err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("err = %v, want an expiry error", err)
	}
}

func TestATokenFromAnotherTenantIsRefused(t *testing.T) {
	c := &clock{time.Unix(1_000_000, 0)}
	f := &fakeCredd{}
	f.set(jwt("https://evil.example/v3/tokens", 1), c.t.Add(4*time.Hour))
	if _, err := newSource(f, c).Token(t.Context()); err == nil {
		t.Fatal("a token issued by another tenant was handed out")
	}
}

func TestInvalidateRereads(t *testing.T) {
	c := &clock{time.Unix(1_000_000, 0)}
	f := &fakeCredd{}
	first := jwt(tacc+"/v3/tokens", 1)
	f.set(first, c.t.Add(4*time.Hour))
	s := newSource(f, c)
	if _, err := s.Token(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.Invalidate(first)
	// Not replaced yet: refused rather than sent again.
	if _, err := s.Token(t.Context()); err == nil {
		t.Fatal("a token Tapis refused was handed out again")
	}
	second := jwt(tacc+"/v3/tokens", 2)
	f.set(second, c.t.Add(4*time.Hour))
	if tok, err := s.Token(t.Context()); err != nil || tok != second {
		t.Fatalf("Token = %q, %v; want the replacement", tok, err)
	}
}

func TestNothingStored(t *testing.T) {
	c := &clock{time.Unix(1_000_000, 0)}
	_, err := newSource(&fakeCredd{}, c).Token(t.Context())
	if err == nil || !strings.Contains(err.Error(), "no Tapis credential") {
		t.Fatalf("err = %v", err)
	}
}

// memStore is a tapiscred.Store in memory.
type memStore struct{ b *tapiscred.Bundle }

func (m *memStore) Load(context.Context) (*tapiscred.Bundle, error) { return m.b, nil }
func (m *memStore) Save(_ context.Context, b *tapiscred.Bundle) error {
	m.b = b
	return nil
}
func (m *memStore) Lock(context.Context) (func(), error) { return func() {}, nil }
func (m *memStore) String() string                       { return "mem" }

func TestABundleIsServedAsABundle(t *testing.T) {
	c := &clock{time.Now()}
	access := jwt(tacc+"/v3/tokens", 7)
	b := &tapiscred.Bundle{BaseURL: tacc, ClientID: "c", ClientKey: "k", RefreshToken: "r",
		AccessToken: access, AccessExpiresAt: time.Now().Add(4 * time.Hour), AccessIssuedAt: time.Now()}
	raw, _ := b.Marshal()
	f := &fakeCredd{doc: raw}
	s := newSource(f, c)
	s.bundleStore = &memStore{b: b}
	if tok, err := s.Token(t.Context()); err != nil || tok != access {
		t.Fatalf("Token = %q, %v", tok, err)
	}
	if s.bundle == nil {
		t.Error("a bundle was not handed to the bundle source")
	}
}
