package tapis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
)

// TenantBound wraps a token source whose tokens carry no tenant of their
// own (a bare access-token file) so that a token is used only with the
// tenant that issued it: its "iss" claim must name BaseURL's scheme and
// host (Tapis issues <base>/v3/tokens). A token from another tenant, or
// anything that is not a JWT, is refused before it is sent.
type TenantBound struct {
	TokenSource
	BaseURL string
}

// Token returns the wrapped source's token if its issuer is BaseURL's.
func (t *TenantBound) Token(ctx context.Context) (string, error) {
	tok, err := t.TokenSource.Token(ctx)
	if err != nil {
		return "", err
	}
	iss, ok := jwtIssuer(tok)
	if !ok {
		return "", fmt.Errorf("the token is not a Tapis access token (no issuer)")
	}
	if !SameOrigin(iss, t.BaseURL) {
		return "", fmt.Errorf("the token was issued by %s, not by %s", iss, t.BaseURL)
	}
	return tok, nil
}

// Invalidate passes through to the wrapped source.
func (t *TenantBound) Invalidate(tok string) {
	if inv, ok := t.TokenSource.(Invalidator); ok {
		inv.Invalidate(tok)
	}
}

// SameOrigin reports whether two URLs have the same scheme and host
// (including port).
func SameOrigin(a, b string) bool {
	ua, err1 := url.Parse(a)
	ub, err2 := url.Parse(b)
	return err1 == nil && err2 == nil && ua.Host != "" &&
		strings.EqualFold(ua.Scheme, ub.Scheme) && strings.EqualFold(ua.Host, ub.Host)
}

func jwtIssuer(jwt string) (string, bool) {
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		return "", false
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return "", false
	}
	var c struct {
		Iss string `json:"iss"`
	}
	if json.Unmarshal(raw, &c) != nil || c.Iss == "" {
		return "", false
	}
	return c.Iss, true
}
