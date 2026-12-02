package credd

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/bbockelm/tapis-gahp/tapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
)

// Source hands out access tokens from a credential in the credd, which
// holds one of two things:
//
//   - a bundle (htcondor-tapis login --credd), which this process
//     refreshes and saves back, as tapiscred.Source does; or
//   - an access token alone, in the credmon's .use form
//     ({"access_token": ..., "expires_at": ...}), which another party
//     keeps fresh -- the HTCondor API server stores one for a direct
//     connector and replaces it before it expires. That is re-read from
//     the credd as it nears expiry, and is used only with the tenant
//     that issued it.
type Source struct {
	Store *Store
	// BaseURL is the tenant the credential must belong to.
	BaseURL string
	// Margin is the remaining lifetime of an access-token-only
	// credential below which the credd is read again. Default 15
	// minutes.
	Margin time.Duration

	// load reads the stored document, and bundleStore keeps a bundle;
	// Store.loadRaw and Store unless a test sets them.
	load        func(ctx context.Context) ([]byte, error)
	bundleStore tapiscred.Store
	now         func() time.Time

	mu       sync.Mutex
	bundle   tapis.TokenSource // once the credential is seen to be a bundle
	tok      string
	exp      time.Time
	invalid  string
	lastRead time.Time
}

// rereadEvery bounds how often an access-token-only credential is read
// again while it sits inside the margin and nobody has replaced it.
const rereadEvery = time.Minute

var _ tapis.TokenSource = (*Source)(nil)
var _ tapis.Invalidator = (*Source)(nil)

func (s *Source) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

func (s *Source) margin() time.Duration {
	if s.Margin <= 0 {
		return 15 * time.Minute
	}
	return s.Margin
}

// Token returns a current access token.
func (s *Source) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	if s.bundle != nil {
		b := s.bundle
		s.mu.Unlock()
		return b.Token(ctx)
	}
	defer s.mu.Unlock()

	now := s.clock()
	fresh := s.tok != "" && s.tok != s.invalid && s.exp.Sub(now) > s.margin()
	if fresh {
		return s.tok, nil
	}
	// Inside the margin but still valid, and read recently: the party
	// that refreshes it has not yet. Use what we have.
	if s.tok != "" && s.tok != s.invalid && now.Before(s.exp) && now.Sub(s.lastRead) < rereadEvery {
		return s.tok, nil
	}

	load := s.load
	if load == nil {
		load = s.Store.loadRaw
	}
	raw, err := load(ctx)
	if err != nil {
		return "", err
	}
	s.lastRead = now

	if b, err := tapiscred.ParseBundle(raw, s.name()); err == nil && b.RefreshToken != "" {
		var st tapiscred.Store = s.Store
		if s.bundleStore != nil {
			st = s.bundleStore
		}
		src := &tapiscred.Source{Store: st, BaseURL: s.BaseURL}
		s.bundle = src
		s.mu.Unlock()
		tok, err := src.Token(ctx)
		s.mu.Lock()
		return tok, err
	}

	tok, exp, err := parseAccessDoc(raw)
	if err != nil {
		return "", fmt.Errorf("%s: %w", s.name(), err)
	}
	if tok == s.invalid {
		return "", fmt.Errorf("the access token in %s was refused by Tapis and has not been replaced", s.name())
	}
	if !exp.IsZero() && !now.Before(exp) {
		return "", fmt.Errorf("the access token in %s expired at %s and has not been replaced",
			s.name(), exp.UTC().Format(time.RFC3339))
	}
	// Bound to the tenant that issued it, as a bare token file is.
	bound := &tapis.TenantBound{TokenSource: tapis.StaticToken(tok), BaseURL: s.BaseURL}
	if _, err := bound.Token(ctx); err != nil {
		return "", fmt.Errorf("%s: %w", s.name(), err)
	}
	s.tok, s.exp, s.invalid = tok, exp, ""
	if s.exp.IsZero() {
		// No stated expiry: read again after the margin.
		s.exp = now.Add(2 * s.margin())
	}
	return s.tok, nil
}

// Invalidate marks tok as rejected, so the next call reads the credd.
func (s *Source) Invalidate(tok string) {
	s.mu.Lock()
	b := s.bundle
	if b == nil {
		s.invalid = tok
		if s.tok == tok {
			s.tok = ""
		}
	}
	s.mu.Unlock()
	if inv, ok := b.(tapis.Invalidator); ok && b != nil {
		inv.Invalidate(tok)
	}
}

func (s *Source) name() string {
	if s.Store == nil {
		return "the credd"
	}
	return s.Store.String()
}

// parseAccessDoc reads a credmon .use document: access_token, and
// expires_at (seconds since the epoch) or the token's own exp claim.
func parseAccessDoc(raw []byte) (string, time.Time, error) {
	var doc struct {
		AccessToken string  `json:"access_token"`
		ExpiresAt   float64 `json:"expires_at"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", time.Time{}, fmt.Errorf("the stored credential is neither a bundle nor an access token: %w", err)
	}
	tok := strings.TrimSpace(doc.AccessToken)
	if tok == "" {
		return "", time.Time{}, fmt.Errorf("the stored credential has no refresh_token or access_token")
	}
	if doc.ExpiresAt > 0 {
		return tok, time.Unix(int64(doc.ExpiresAt), 0), nil
	}
	if exp, ok := tapiscred.JWTExpiry(tok); ok {
		return tok, exp, nil
	}
	return tok, time.Time{}, nil
}
