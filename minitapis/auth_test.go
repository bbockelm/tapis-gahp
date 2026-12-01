package minitapis

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestTokenPasswordGrantJSON(t *testing.T) {
	e := newTestEnv(t, func(c *Config) { c.TokenTTL = 90 * time.Minute })
	r := e.do("POST", "/v3/oauth2/tokens", map[string]string{"username": testUser, "password": testPass, "grant_type": "password"}, "")
	// Quirk: the spec says 201, the authenticator returns 200.
	if r.code != 200 {
		t.Fatalf("HTTP %d, want 200: %s", r.code, r.body)
	}
	var out struct {
		Result struct {
			AccessToken struct {
				AccessToken string `json:"access_token"`
				IDToken     string `json:"id_token"`
				ExpiresAt   string `json:"expires_at"`
				ExpiresIn   int    `json:"expires_in"`
				JTI         string `json:"jti"`
			} `json:"access_token"`
			RefreshToken *json.RawMessage `json:"refresh_token"`
		} `json:"result"`
		Status   string         `json:"status"`
		Message  string         `json:"message"`
		Version  string         `json:"version"`
		Metadata map[string]any `json:"metadata"`
	}
	if err := json.Unmarshal(r.body, &out); err != nil {
		t.Fatal(err)
	}
	at := out.Result.AccessToken
	if out.Status != "success" || out.Message != "Token created successfully." || out.Metadata == nil {
		t.Errorf("envelope = %+v", out)
	}
	if at.ExpiresIn != 5400 {
		t.Errorf("expires_in = %d, want 5400", at.ExpiresIn)
	}
	if !strings.HasSuffix(at.ExpiresAt, "+00:00") || !strings.Contains(at.ExpiresAt, ".") {
		t.Errorf("expires_at %q is not Python isoformat", at.ExpiresAt)
	}
	if at.IDToken != at.AccessToken || at.JTI == "" {
		t.Errorf("id_token/jti wrong: %+v", at)
	}
	if out.Result.RefreshToken != nil {
		t.Errorf("refresh_token present without client credentials")
	}
	parts := strings.Split(at.AccessToken, ".")
	if len(parts) != 3 {
		t.Fatalf("token has %d parts", len(parts))
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims map[string]any
	json.Unmarshal(payload, &claims)
	want := map[string]any{"sub": testUser + "@dev", "tapis/tenant_id": "dev", "tapis/username": testUser,
		"tapis/token_type": "access", "tapis/account_type": "user", "tapis/grant_type": "password",
		"iss": "https://dev.tapis.io/v3/tokens", "jti": at.JTI}
	for k, v := range want {
		if claims[k] != v {
			t.Errorf("claim %s = %v, want %v", k, claims[k], v)
		}
	}
	if _, ok := claims["exp"].(float64); !ok {
		t.Errorf("exp claim missing")
	}
	if _, ok := claims["tapis/client_id"]; !ok {
		t.Errorf("tapis/client_id claim missing")
	}
}

func TestTokenFormAndRefresh(t *testing.T) {
	e := newTestEnv(t)
	if _, err := e.srv.AddClient(OAuthClient{Owner: testUser, ClientID: "myclient", ClientKey: "mykey"}); err != nil {
		t.Fatal(err)
	}
	form := url.Values{"username": {testUser}, "password": {testPass}, "grant_type": {"password"}}
	req, _ := http.NewRequest("POST", e.hs.URL+"/v3/oauth2/tokens", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth("myclient", "mykey")
	r := e.send(req)
	if r.code != 200 {
		t.Fatalf("form login: %d %s", r.code, r.body)
	}
	var out struct {
		Result struct {
			AccessToken  map[string]any `json:"access_token"`
			RefreshToken map[string]any `json:"refresh_token"`
		} `json:"result"`
	}
	json.Unmarshal(r.body, &out)
	rt, _ := out.Result.RefreshToken["refresh_token"].(string)
	if rt == "" {
		t.Fatalf("no refresh token with client credentials: %s", r.body)
	}
	// Refresh requires the same client.
	r = e.do("POST", "/v3/oauth2/tokens", map[string]string{"grant_type": "refresh_token", "refresh_token": rt,
		"client_id": "myclient", "client_key": "mykey"}, "")
	if r.code != 200 {
		t.Fatalf("refresh: %d %s", r.code, r.body)
	}
	r = e.do("POST", "/v3/oauth2/tokens", map[string]string{"grant_type": "refresh_token", "refresh_token": rt}, "")
	if r.code != 400 {
		t.Fatalf("refresh without client: %d", r.code)
	}
	// A refresh token is not an access token.
	if r := e.do("GET", "/v3/systems/x", nil, rt); r.code != 401 {
		t.Fatalf("refresh token accepted as access token: %d", r.code)
	}
}

func TestTokenErrors(t *testing.T) {
	e := newTestEnv(t)
	cases := []struct {
		body any
		msg  string
	}{
		{map[string]string{"username": testUser, "password": "wrong", "grant_type": "password"}, "Invalid username/password combination."},
		{map[string]string{"username": "nobody", "password": "x", "grant_type": "password"}, "Invalid username/password combination."},
		{map[string]string{"username": testUser, "password": testPass}, "Missing the required grant_type parameter."},
		{map[string]string{"username": testUser, "password": testPass, "grant_type": "client_credentials"}, "Invalid grant_type (client_credentials)"},
	}
	for _, c := range cases {
		r := e.do("POST", "/v3/oauth2/tokens", c.body, "")
		env := r.env(t)
		if r.code != 400 || env.Status != "error" || !strings.HasPrefix(env.Message, c.msg) {
			t.Errorf("body %v: HTTP %d %+v", c.body, r.code, env)
		}
		if string(env.Result) != "null" {
			t.Errorf("error result = %s, want null", env.Result)
		}
	}
}

func TestAuthRequired(t *testing.T) {
	e := newTestEnv(t)
	expired, _ := e.srv.IssueTokenTTL(testUser, -time.Minute)
	parts := strings.Split(e.token, ".")
	tampered := parts[0] + "." + parts[1] + "." + base64.RawURLEncoding.EncodeToString([]byte("not-the-signature"))
	cases := []struct {
		name, token, prefix string
	}{
		{"missing", "", "TAPIS_SECURITY_MISSING_JWT_INFO HTTP GET request rejected"},
		{"garbage", "garbage", "TAPIS_SECURITY_JWT_PARSE_ERROR"},
		{"tampered", tampered, "TAPIS_SECURITY_JWT_VERIFY_FAIL"},
		{"expired", expired, "TAPIS_SECURITY_JWT_EXPIRED"},
	}
	for _, path := range []string{"/v3/jobs/list", "/v3/systems/foo", "/v3/apps/foo", "/v3/files/ops/foo/"} {
		for _, c := range cases {
			r := e.do("GET", path, nil, c.token)
			if r.code != 401 {
				t.Errorf("%s %s: HTTP %d", path, c.name, r.code)
			}
			// Quirk: 401 bodies from the Java services are bare strings.
			if !strings.HasPrefix(string(r.body), c.prefix) || strings.HasPrefix(string(r.body), "{") {
				t.Errorf("%s %s: body %q", path, c.name, r.body)
			}
		}
	}
	if r := e.do("GET", "/v3/jobs/list", nil, e.token); r.code != 200 {
		t.Errorf("valid token rejected: %d %s", r.code, r.body)
	}
	if err := e.srv.RevokeToken(e.token); err != nil {
		t.Fatal(err)
	}
	// The proxy rejects a revoked token with 500.
	if r := e.do("GET", "/v3/jobs/list", nil, e.token); r.code != 500 || !strings.Contains(string(r.body), "Token is revoked.") {
		t.Errorf("revoked token: %d %s", r.code, r.body)
	}
	// Health checks need no token.
	for _, svc := range []string{"jobs", "systems", "apps", "files"} {
		if r := e.do("GET", "/v3/"+svc+"/healthcheck", nil, ""); r.code != 200 {
			t.Errorf("%s healthcheck: %d", svc, r.code)
		}
	}
}
