package minitapis

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// newUUID returns a random RFC 4122 version-4 UUID string.
func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// ---------------------------------------------------------------------------
// JWT
// ---------------------------------------------------------------------------

var b64 = base64.RawURLEncoding

// signJWT produces header.payload.signature with HS256.
func (s *Server) signJWT(claims map[string]any) (string, error) {
	hdr, _ := json.Marshal(map[string]string{"typ": "JWT", "alg": "HS256", "kid": "minitapis"})
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	signing := b64.EncodeToString(hdr) + "." + b64.EncodeToString(payload)
	mac := hmac.New(sha256.New, s.cfg.Secret)
	mac.Write([]byte(signing))
	return signing + "." + b64.EncodeToString(mac.Sum(nil)), nil
}

type jwtError struct{ msg string }

func (e *jwtError) Error() string { return e.msg }

// verifyJWT checks the signature and expiry and returns the claims. Error
// messages mirror tapis-shared-java's JWTValidateRequestFilter.
func (s *Server) verifyJWT(tok string) (map[string]any, error) {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return nil, &jwtError{"TAPIS_SECURITY_JWT_PARSE_ERROR Unable to parse JWT. Error: The token was expected to have 3 parts, but got " + fmt.Sprint(len(parts)) + "."}
	}
	payload, err := b64.DecodeString(parts[1])
	if err != nil {
		return nil, &jwtError{"TAPIS_SECURITY_JWT_PARSE_ERROR Unable to parse JWT. Error: " + err.Error()}
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil || claims == nil {
		return nil, &jwtError{"TAPIS_SECURITY_JWT_NO_CLAIMS No claims found in JWT: " + tok}
	}
	mac := hmac.New(sha256.New, s.cfg.Secret)
	mac.Write([]byte(parts[0] + "." + parts[1]))
	sig, err := b64.DecodeString(parts[2])
	if err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
		return nil, &jwtError{fmt.Sprintf("TAPIS_SECURITY_JWT_VERIFY_FAIL The jwt failed to verify. Claims: %s Error: The Token's Signature resulted invalid when verified using the Algorithm: HmacSHA256", payload)}
	}
	exp, _ := claims["exp"].(float64)
	if expT := time.Unix(int64(exp), 0).UTC(); s.now().After(expT) {
		return nil, &jwtError{fmt.Sprintf("TAPIS_SECURITY_JWT_EXPIRED Expired JWT. Expired on: %s Claims: %s",
			expT.Format("2006-01-02T15:04:05"), payload)}
	}
	if jti, _ := claims["jti"].(string); jti != "" {
		s.mu.Lock()
		rev := s.revoked[jti]
		s.mu.Unlock()
		if rev {
			return nil, &jwtError{"TAPIS_SECURITY_JWT_REVOKED The JWT has been revoked."}
		}
	}
	return claims, nil
}

// RevokeToken makes a previously issued access or refresh token invalid
// (test helper; POST /v3/oauth2/tokens/revoke does the same over HTTP).
func (s *Server) RevokeToken(tok string) error {
	claims, err := s.verifyJWT(tok)
	if err != nil {
		return err
	}
	jti, _ := claims["jti"].(string)
	s.mu.Lock()
	s.revoked[jti] = true
	s.mu.Unlock()
	return nil
}

func (s *Server) isRevoked(jti string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.revoked[jti]
}

type ctxKey int

const userKey ctxKey = 1

func withUser(r *http.Request, user string) context.Context {
	return context.WithValue(r.Context(), userKey, user)
}

func userFrom(r *http.Request) string {
	u, _ := r.Context().Value(userKey).(string)
	return u
}

// auth wraps a Java-service handler with X-Tapis-Token validation. Failures
// return HTTP 401 with a bare-string body, like JWTValidateRequestFilter's
// abortWith(Response.status(UNAUTHORIZED).entity(msg)).
func (s *Server) auth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok := r.Header.Get("X-Tapis-Token")
		if strings.TrimSpace(tok) == "" {
			unauthorized(w, "TAPIS_SECURITY_MISSING_JWT_INFO HTTP "+r.Method+" request rejected due to missing JSON Web Token information.")
			return
		}
		claims, err := s.verifyJWT(tok)
		if err != nil {
			unauthorized(w, err.Error())
			return
		}
		if tt, _ := claims["tapis/token_type"].(string); tt != "access" {
			unauthorized(w, fmt.Sprintf("TAPIS_SECURITY_JWT_INVALID_CLAIM Invalid %s claim: %v", "tapis/token_type", claims["tapis/token_type"]))
			return
		}
		user, _ := claims["tapis/username"].(string)
		if user == "" {
			unauthorized(w, "TAPIS_SECURITY_JWT_INVALID_CLAIM Invalid tapis/username claim: null")
			return
		}
		if tenant, _ := claims["tapis/tenant_id"].(string); tenant != s.cfg.TenantID {
			unauthorized(w, fmt.Sprintf("TAPIS_SECURITY_JWT_CLAIM_NOT_FOUND Tenant %q is not served here.", tenant))
			return
		}
		h(w, r.WithContext(context.WithValue(r.Context(), userKey, user)))
	}
}

func unauthorized(w http.ResponseWriter, msg string) {
	// The real Content-Type is unverified; JAX-RS picks one for a bare String.
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = io.WriteString(w, msg)
}

// readJSON decodes a JSON request body into v.
func readJSON(r *http.Request, v any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return errors.New("empty request body")
	}
	return json.Unmarshal(body, v)
}

// requestURL reconstructs the absolute request URL (used for "url" results).
func requestURL(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if p := r.Header.Get("X-Forwarded-Proto"); p != "" {
		scheme = p
	}
	u := url.URL{Scheme: scheme, Host: r.Host, Path: r.URL.Path}
	return u.String()
}
