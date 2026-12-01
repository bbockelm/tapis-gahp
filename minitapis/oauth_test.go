package minitapis

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeClock is a settable Config.Now.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Now().UTC().Truncate(time.Second)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func withClock(c *fakeClock) func(*Config) { return func(cfg *Config) { cfg.Now = c.Now } }

// tokenResult is the result of POST /v3/oauth2/tokens.
type tokenResult struct {
	AccessToken struct {
		AccessToken string `json:"access_token"`
		IDToken     string `json:"id_token"`
		ExpiresAt   string `json:"expires_at"`
		ExpiresIn   int64  `json:"expires_in"`
		JTI         string `json:"jti"`
	} `json:"access_token"`
	RefreshToken *struct {
		RefreshToken string `json:"refresh_token"`
		ExpiresAt    string `json:"expires_at"`
		ExpiresIn    int64  `json:"expires_in"`
		JTI          string `json:"jti"`
	} `json:"refresh_token"`
}

// grant posts a JSON token request and returns the response.
func (e *testEnv) grant(body map[string]string) resp {
	e.t.Helper()
	return e.do("POST", "/v3/oauth2/tokens", body, "")
}

// grantForm posts a form-encoded token request to path, with optional
// HTTP Basic client credentials.
func (e *testEnv) grantForm(path string, form url.Values, basic ...string) resp {
	e.t.Helper()
	req, _ := http.NewRequest("POST", e.hs.URL+path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if len(basic) == 2 {
		req.SetBasicAuth(basic[0], basic[1])
	}
	return e.send(req)
}

// tokens requires HTTP 200 and decodes the token result.
func (r resp) tokens(t *testing.T) tokenResult {
	t.Helper()
	if r.code != 200 {
		t.Fatalf("token request: HTTP %d %s", r.code, r.body)
	}
	env := r.env(t)
	if env.Status != "success" || env.Message != "Token created successfully." {
		t.Fatalf("envelope: %s", r.body)
	}
	var tr tokenResult
	if err := json.Unmarshal(env.Result, &tr); err != nil {
		t.Fatal(err)
	}
	return tr
}

// pyErr requires a Python error envelope with the given HTTP code and message.
func (r resp) pyErr(t *testing.T, code int, msg string) {
	t.Helper()
	if r.code != code {
		t.Fatalf("HTTP %d, want %d: %s", r.code, code, r.body)
	}
	env := r.env(t)
	if env.Status != "error" || env.Message != msg || string(env.Result) != "null" {
		t.Fatalf("got %s\nwant message %q", r.body, msg)
	}
}

func claimsOf(t *testing.T, tok string) map[string]any {
	t.Helper()
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		t.Fatalf("not a JWT: %q", tok)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var c map[string]any
	if err := json.Unmarshal(payload, &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func (e *testEnv) addClient(owner, id, key string) {
	e.t.Helper()
	if _, err := e.srv.AddClient(OAuthClient{Owner: owner, ClientID: id, ClientKey: key}); err != nil {
		e.t.Fatal(err)
	}
}

// passwordGrant logs in testUser with client credentials in the body.
func (e *testEnv) passwordGrant(id, key string) tokenResult {
	e.t.Helper()
	return e.grant(map[string]string{"grant_type": "password", "username": testUser, "password": testPass,
		"client_id": id, "client_key": key}).tokens(e.t)
}

func TestClientsCRUD(t *testing.T) {
	e := newTestEnv(t)
	other := e.login("other", "otherpass")

	env := e.call("POST", "/v3/oauth2/clients", map[string]string{}, 200)
	if env.Message != "Client created successfully." {
		t.Errorf("message %q", env.Message)
	}
	var gen map[string]any
	json.Unmarshal(env.Result, &gen)
	keys := make([]string, 0, len(gen))
	for k := range gen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	want := []string{"active", "callback_url", "client_id", "client_key", "create_time", "description",
		"display_name", "last_update_time", "owner", "tenant_id"}
	if !reflect.DeepEqual(keys, want) {
		t.Errorf("client keys = %v", keys)
	}
	if gen["client_id"] == "" || gen["client_key"] == "" || gen["display_name"] != gen["client_id"] ||
		gen["callback_url"] != "" || gen["description"] != "" || gen["owner"] != testUser ||
		gen["tenant_id"] != "dev" || gen["active"] != true {
		t.Errorf("generated client = %v", gen)
	}
	if _, err := time.Parse(http.TimeFormat, gen["create_time"].(string)); err != nil {
		t.Errorf("create_time %q is not an HTTP date: %v", gen["create_time"], err)
	}

	e.call("POST", "/v3/oauth2/clients", map[string]string{"client_id": "gahp", "client_key": "k1",
		"callback_url": "https://app.example/cb", "description": "d"}, 200)
	r := e.do("POST", "/v3/oauth2/clients", map[string]string{"client_id": "gahp"}, other)
	r.pyErr(t, 400, "Invalid POST data; This change would violate uniqueness constraints. "+
		"Details: Key (client_id)=(gahp) already exists.")

	list := func(tok, q string) []OAuthClient {
		t.Helper()
		r := e.do("GET", "/v3/oauth2/clients"+q, nil, tok)
		env := r.env(t)
		if r.code != 200 || env.Message != "Clients retrieved successfully." {
			t.Fatalf("list: %d %s", r.code, r.body)
		}
		var out []OAuthClient
		json.Unmarshal(env.Result, &out)
		return out
	}
	if l := list(e.token, ""); len(l) != 2 || l[1].ClientID != "gahp" || l[1].ClientKey != "k1" {
		t.Errorf("list = %+v", l)
	}
	if l := list(other, ""); len(l) != 0 {
		t.Errorf("other user sees %+v", l)
	}

	e.call("GET", "/v3/oauth2/clients/gahp", nil, 200)
	e.do("GET", "/v3/oauth2/clients/gahp", nil, other).pyErr(t, 400, "Not authorized for this client.")
	e.do("GET", "/v3/oauth2/clients/nope", nil, e.token).pyErr(t, 400, "No client found with id nope.")
	e.do("DELETE", "/v3/oauth2/clients/gahp", nil, other).pyErr(t, 400, "Not authorized for this client.")

	e.do("PUT", "/v3/oauth2/clients/gahp", map[string]string{"client_key": "x"}, e.token).
		pyErr(t, 400, "Changing client_key not currently supported.")
	env = e.call("PUT", "/v3/oauth2/clients/gahp", map[string]string{"display_name": "GAHP"}, 200)
	if !strings.Contains(string(env.Result), `"display_name":"GAHP"`) {
		t.Errorf("update result %s", env.Result)
	}

	env = e.call("DELETE", "/v3/oauth2/clients/gahp", nil, 200)
	if env.Message != "Client status updated to inactive successfully" ||
		!strings.Contains(string(env.Result), `"active":false`) {
		t.Errorf("delete: %+v", env)
	}
	if l := list(e.token, ""); len(l) != 1 {
		t.Errorf("deleted client still listed: %+v", l)
	}
	// Quirk: any non-empty show_inactive is true, even "false".
	if l := list(e.token, "?show_inactive=false"); len(l) != 2 || l[1].Active {
		t.Errorf("show_inactive list = %+v", l)
	}
	// An inactive client still works for the token grants (no active filter).
	if tr := e.passwordGrant("gahp", "k1"); tr.RefreshToken == nil {
		t.Errorf("inactive client got no refresh token")
	}

	// The clients API authenticates with X-Tapis-Token; failures are 400 envelopes.
	e.do("GET", "/v3/oauth2/clients", nil, "").pyErr(t, 400, "No access token found in the request.")
	e.do("GET", "/v3/oauth2/clients", nil, "garbage").pyErr(t, 400, "Could not parse the Tapis access token.")
	expired, _ := e.srv.IssueTokenTTL(testUser, -time.Minute)
	e.do("GET", "/v3/oauth2/clients", nil, expired).pyErr(t, 400, "Invalid Tapis token.")
}

func TestPasswordGrantClientCredentials(t *testing.T) {
	e := newTestEnv(t, func(c *Config) { c.RefreshTTL = 48 * time.Hour })
	e.addClient(testUser, "cid", "ckey")

	// Body credentials.
	tr := e.passwordGrant("cid", "ckey")
	if tr.RefreshToken == nil || tr.RefreshToken.ExpiresIn != 48*3600 {
		t.Fatalf("refresh token = %+v", tr.RefreshToken)
	}
	ac := claimsOf(t, tr.AccessToken.AccessToken)
	if ac["tapis/client_id"] != "cid" || ac["tapis/grant_type"] != "password" || ac["tapis/refresh_count"] != 0.0 {
		t.Errorf("access claims = %v", ac)
	}
	rc := claimsOf(t, tr.RefreshToken.RefreshToken)
	if rc["tapis/token_type"] != "refresh" || rc["tapis/initial_ttl"] != float64(48*3600) || rc["jti"] != tr.RefreshToken.JTI {
		t.Errorf("refresh claims = %v", rc)
	}
	if _, ok := rc["tapis/username"]; ok {
		t.Errorf("refresh token has a top-level username: %v", rc)
	}
	nested, _ := rc["tapis/access_token"].(map[string]any)
	if nested["jti"] != tr.AccessToken.JTI || nested["tapis/username"] != testUser ||
		nested["ttl"] != float64(4*3600) || nested["exp"] != nil || nested["tapis/client_id"] != "cid" {
		t.Errorf("nested access claims = %v", nested)
	}

	// HTTP Basic credentials, and client_secret as a synonym of client_key.
	form := url.Values{"grant_type": {"password"}, "username": {testUser}, "password": {testPass}}
	if tr := e.grantForm("/v3/oauth2/tokens", form, "cid", "ckey").tokens(t); tr.RefreshToken == nil {
		t.Errorf("no refresh token with Basic credentials")
	}
	form.Set("client_id", "cid")
	form.Set("client_secret", "ckey")
	if tr := e.grantForm("/v3/oauth2/tokens", form).tokens(t); tr.RefreshToken == nil {
		t.Errorf("no refresh token with client_secret")
	}
	// Basic credentials replace body credentials entirely.
	e.grantForm("/v3/oauth2/tokens", form, "cid", "wrong").pyErr(t, 400,
		"Invalid client credentials: cid, wrong. session: <SecureCookieSession {}>")

	// Partial or wrong credentials fail; they do not fall back to no client.
	e.grant(map[string]string{"grant_type": "password", "username": testUser, "password": testPass,
		"client_id": "cid"}).pyErr(t, 400, "Invalid client credentials: cid, None. session: <SecureCookieSession {}>")
	e.grant(map[string]string{"grant_type": "password", "username": testUser, "password": testPass,
		"client_id": "nope", "client_key": "x"}).pyErr(t, 400, "Invalid client credentials: nope, x. session: <SecureCookieSession {}>")
	e.grant(map[string]string{"grant_type": "password", "username": testUser}).pyErr(t, 400,
		"Missing required payload data; username and password are required for the password grant type.")
}

func TestRefreshGrant(t *testing.T) {
	e := newTestEnv(t)
	e.addClient(testUser, "cid", "ckey")
	e.addClient("other", "cid2", "ckey2")
	first := e.passwordGrant("cid", "ckey")
	rt0 := first.RefreshToken.RefreshToken

	refresh := func(rt, id, key string) resp {
		return e.grant(map[string]string{"grant_type": "refresh_token", "refresh_token": rt,
			"client_id": id, "client_key": key})
	}
	r1 := refresh(rt0, "cid", "ckey").tokens(t)
	if r1.RefreshToken == nil || r1.RefreshToken.RefreshToken == rt0 {
		t.Fatalf("refresh did not issue a new refresh token: %+v", r1.RefreshToken)
	}
	c1 := claimsOf(t, r1.AccessToken.AccessToken)
	if c1["tapis/refresh_count"] != 1.0 || c1["tapis/grant_type"] != "refresh_token" || c1["tapis/username"] != testUser {
		t.Errorf("refreshed claims = %v", c1)
	}
	r2 := refresh(r1.RefreshToken.RefreshToken, "cid", "ckey").tokens(t)
	if c := claimsOf(t, r2.AccessToken.AccessToken); c["tapis/refresh_count"] != 2.0 {
		t.Errorf("refresh_count = %v, want 2", c["tapis/refresh_count"])
	}
	nested := claimsOf(t, r2.RefreshToken.RefreshToken)["tapis/access_token"].(map[string]any)
	if nested["tapis/refresh_count"] != 2.0 {
		t.Errorf("nested refresh_count = %v", nested["tapis/refresh_count"])
	}
	// No rotation: the original refresh token still works, and counts from 0.
	again := refresh(rt0, "cid", "ckey").tokens(t)
	if c := claimsOf(t, again.AccessToken.AccessToken); c["tapis/refresh_count"] != 1.0 {
		t.Errorf("reused refresh token: refresh_count = %v", c["tapis/refresh_count"])
	}
	// The new access token works on the Java services.
	if r := e.do("GET", "/v3/jobs/list", nil, r2.AccessToken.AccessToken); r.code != 200 {
		t.Errorf("refreshed token rejected: %d %s", r.code, r.body)
	}

	refresh(rt0, "cid2", "ckey2").pyErr(t, 400,
		"client_id from header (cid2) does not match the client_id in the token claim (cid).")
	refresh(rt0, "cid", "wrong").pyErr(t, 400, "Invalid client credentials: cid, wrong. session: <SecureCookieSession {}>")
	e.grant(map[string]string{"grant_type": "refresh_token", "refresh_token": rt0}).pyErr(t, 400,
		"Invalid client credentials: None, None. session: <SecureCookieSession {}>")
	refresh("", "cid", "ckey").pyErr(t, 400, "Required refresh_token parameter missing.")
	refresh("garbage", "cid", "ckey").pyErr(t, 400, "Invalid refresh_token.")
	refresh(first.AccessToken.AccessToken, "cid", "ckey").pyErr(t, 400, "Invalid token type. The refresh_token "+
		"grant type required a token of type refresh. Instead a token of type access was passed.")
}

func TestDeviceCodeFlow(t *testing.T) {
	e := newTestEnv(t)
	e.addClient(testUser, "dev-client", "dev-key")

	r := e.do("POST", "/v3/oauth2/device/code", map[string]string{"client_id": "dev-client"}, "")
	if r.code != 200 {
		t.Fatalf("device code: %d %s", r.code, r.body)
	}
	env := r.env(t)
	var dc map[string]any
	json.Unmarshal(env.Result, &dc)
	if env.Message != "Token created successfully." || dc["client_id"] != "dev-client" ||
		len(dc["device_code"].(string)) != 40 || len(dc["user_code"].(string)) != 8 {
		t.Fatalf("device code result: %s", r.body)
	}
	// Quirk: expires_in is an HTTP date (the expiry time), not seconds.
	exp, err := time.Parse(http.TimeFormat, dc["expires_in"].(string))
	if err != nil || time.Until(exp) < 9*time.Minute || time.Until(exp) > 11*time.Minute {
		t.Errorf("expires_in = %v (%v)", dc["expires_in"], err)
	}
	vuri := dc["verification_uri"].(string)
	if vuri != e.hs.URL+"/v3/oauth2/device?client_id=dev-client" {
		t.Errorf("verification_uri = %q", vuri)
	}
	code, userCode := dc["device_code"].(string), dc["user_code"].(string)

	poll := func(body map[string]string) resp {
		if body == nil {
			body = map[string]string{"grant_type": "device_code", "device_code": code, "client_id": "dev-client"}
		}
		return e.grant(body)
	}
	poll(nil).pyErr(t, 400, "device code not ready.")
	// Form bodies cannot carry device_code (TokenRequestBody has no such field).
	e.grantForm("/v3/oauth2/tokens", url.Values{"grant_type": {"device_code"}, "device_code": {code},
		"client_id": {"dev-client"}}).pyErr(t, 400, "Required device_code parameter missing.")
	poll(map[string]string{"grant_type": "device_code", "device_code": code}).pyErr(t, 400,
		"Required client_id parameter missing.")

	// The verification page, as a CI script would drive it with curl.
	page, err := http.Get(vuri)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(page.Body)
	page.Body.Close()
	if page.StatusCode != 200 || !strings.Contains(string(body), `name="user_code"`) {
		t.Fatalf("verification page: %d %s", page.StatusCode, body)
	}
	submit := func(f url.Values) (int, string) {
		res, err := http.PostForm(vuri, f)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b)
	}
	if c, b := submit(url.Values{"user_code": {userCode}, "username": {testUser}, "password": {"bad"}}); c != 400 ||
		!strings.Contains(b, "Invalid username/password combination.") {
		t.Errorf("bad password: %d %s", c, b)
	}
	if c, b := submit(url.Values{"user_code": {"NOPE"}, "username": {testUser}, "password": {testPass}}); c != 400 ||
		!strings.Contains(b, `"Invalid code."`) {
		t.Errorf("bad code: %d %s", c, b)
	}
	if c, b := submit(url.Values{"user_code": {userCode}, "username": {testUser}, "password": {testPass},
		"ttl": {"2"}, "approve": {"true"}}); c != 200 || !strings.Contains(b, "Success") {
		t.Fatalf("approve: %d %s", c, b)
	}
	if c, b := submit(url.Values{"user_code": {userCode}, "username": {testUser}, "password": {testPass}}); c != 400 ||
		!strings.Contains(b, "Code not eligible to be entered") {
		t.Errorf("second approval: %d %s", c, b)
	}

	poll(map[string]string{"grant_type": "device_code", "device_code": code, "client_id": "other"}).pyErr(t, 400,
		"Client IDs do not match between device code and passed in client_id")
	tr := poll(nil).tokens(t)
	if tr.AccessToken.ExpiresIn != 2*86400 {
		t.Errorf("expires_in = %d, want 2 days", tr.AccessToken.ExpiresIn)
	}
	// A refresh token is always issued: the key comes from the device code.
	if tr.RefreshToken == nil {
		t.Fatalf("no refresh token for device_code grant")
	}
	c := claimsOf(t, tr.AccessToken.AccessToken)
	if c["tapis/grant_type"] != "device_code" || c["tapis/client_id"] != "dev-client" ||
		c["tapis/username"] != testUser || c["tapis/refresh_count"] != 0.0 {
		t.Errorf("claims = %v", c)
	}
	// The code is consumed.
	poll(nil).pyErr(t, 400, "device code not valid.")

	// Refreshing a device token gives the tenant's default access TTL.
	rr := e.grant(map[string]string{"grant_type": "refresh_token", "refresh_token": tr.RefreshToken.RefreshToken,
		"client_id": "dev-client", "client_key": "dev-key"}).tokens(t)
	if rr.AccessToken.ExpiresIn != 4*3600 {
		t.Errorf("refreshed device token expires_in = %d", rr.AccessToken.ExpiresIn)
	}
}

func (e *testEnv) newDeviceCode(clientID string) (code, userCode string) {
	e.t.Helper()
	env := e.call("POST", "/v3/oauth2/device/code", map[string]string{"client_id": clientID}, 200)
	var dc struct {
		DeviceCode string `json:"device_code"`
		UserCode   string `json:"user_code"`
	}
	json.Unmarshal(env.Result, &dc)
	return dc.DeviceCode, dc.UserCode
}

func TestDeviceCodeHelpers(t *testing.T) {
	clock := newFakeClock()
	e := newTestEnv(t, withClock(clock))
	e.addClient(testUser, "dc", "dk")
	poll := func(code string) resp {
		return e.grant(map[string]string{"grant_type": "device_code", "device_code": code, "client_id": "dc"})
	}

	// Default TTL: 30 days.
	code, uc := e.newDeviceCode("dc")
	if err := e.srv.ApproveDeviceCode(uc, testUser, 0); err != nil {
		t.Fatal(err)
	}
	if err := e.srv.ApproveDeviceCode(uc, testUser, 0); err == nil {
		t.Errorf("second approval succeeded")
	}
	if tr := poll(code).tokens(t); tr.AccessToken.ExpiresIn != 30*86400 {
		t.Errorf("default device TTL = %d", tr.AccessToken.ExpiresIn)
	}

	// A chosen lifetime is capped at the tenant's max_access_token_ttl.
	code, uc = e.newDeviceCode("dc")
	if err := e.srv.ApproveDeviceCode(uc, testUser, 5000); err != nil {
		t.Fatal(err)
	}
	if tr := poll(code).tokens(t); tr.AccessToken.ExpiresIn != 365*86400 {
		t.Errorf("capped device TTL = %d", tr.AccessToken.ExpiresIn)
	}

	// Denied (minitapis stand-in): the code disappears.
	code, uc = e.newDeviceCode("dc")
	if err := e.srv.DenyDeviceCode(uc); err != nil {
		t.Fatal(err)
	}
	poll(code).pyErr(t, 400, "device code not valid.")
	if err := e.srv.ApproveDeviceCode(uc, testUser, 1); err == nil || err.Error() != "Invalid code." {
		t.Errorf("approve denied code: %v", err)
	}

	// Denied through the HTML form.
	code, uc = e.newDeviceCode("dc")
	res, err := http.PostForm(e.hs.URL+"/v3/oauth2/device", url.Values{"user_code": {uc},
		"username": {testUser}, "password": {testPass}, "deny": {"true"}})
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Errorf("deny form: %d", res.StatusCode)
	}
	poll(code).pyErr(t, 400, "device code not valid.")

	// Expired before entry: "not ready" forever (the status check comes first).
	code, uc = e.newDeviceCode("dc")
	clock.Advance(10*time.Minute + 7*time.Second)
	poll(code).pyErr(t, 400, "device code not ready.")
	// Entered after expiry: the next poll deletes it.
	if err := e.srv.ApproveDeviceCode(uc, testUser, 1); err != nil {
		t.Fatal(err)
	}
	poll(code).pyErr(t, 400, "device code has expired and is now deleted.")
	poll(code).pyErr(t, 400, "device code not valid.")

	// Within the 6-second fudge it still works.
	code, uc = e.newDeviceCode("dc")
	e.srv.ApproveDeviceCode(uc, testUser, 1)
	clock.Advance(10*time.Minute + 5*time.Second)
	poll(code).tokens(t)

	// Errors from POST /v3/oauth2/device/code.
	e.do("POST", "/v3/oauth2/device/code", map[string]string{"client_id": "nope"}, "").pyErr(t, 400, "Invalid client: nope")
	r := e.grantForm("/v3/oauth2/device/code", url.Values{"client_id": {"dc"}})
	r.pyErr(t, 400, "Invalid POST data: [MediaTypeNotFound(mimetype='application/x-www-form-urlencoded', "+
		"availableMimetypes=['application/json'])].")
}

func TestAuthorizationCodeAndOIDC(t *testing.T) {
	clock := newFakeClock()
	e := newTestEnv(t, withClock(clock), func(c *Config) { c.AuthorizeUser = testUser })
	cb := "https://app.example/callback"
	if _, err := e.srv.AddClient(OAuthClient{Owner: testUser, ClientID: "web", ClientKey: "wk", CallbackURL: cb}); err != nil {
		t.Fatal(err)
	}
	noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	authorize := func(q url.Values) (string, url.Values) {
		t.Helper()
		res, err := noRedirect.Get(e.hs.URL + "/v3/oauth2/authorize?" + q.Encode())
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusFound {
			b, _ := io.ReadAll(res.Body)
			t.Fatalf("authorize: %d %s", res.StatusCode, b)
		}
		loc, _ := url.Parse(res.Header.Get("Location"))
		return loc.Scheme + "://" + loc.Host + loc.Path, loc.Query()
	}
	q := url.Values{"client_id": {"web"}, "redirect_uri": {cb}, "response_type": {"code"}}
	where, params := authorize(q)
	if where != cb || params.Get("state") != "None" || len(params.Get("code")) != 40 {
		t.Fatalf("redirect %s %v", where, params)
	}
	code := params.Get("code")
	exchange := func(path, code, redirect string) resp {
		return e.grantForm(path, url.Values{"grant_type": {"authorization_code"}, "code": {code},
			"redirect_uri": {redirect}, "client_id": {"web"}, "client_key": {"wk"}})
	}
	exchange("/v3/oauth2/tokens", code, "https://evil.example/").pyErr(t, 400,
		"Invalid redirect_uri parameter: does not match callback URL registered with client.")
	tr := exchange("/v3/oauth2/tokens", code, cb).tokens(t)
	if tr.RefreshToken == nil {
		t.Errorf("no refresh token for authorization_code")
	}
	c := claimsOf(t, tr.AccessToken.AccessToken)
	if c["tapis/grant_type"] != "authorization_code" || c["tapis/redirect_uri"] != cb || c["tapis/username"] != testUser {
		t.Errorf("claims = %v", c)
	}
	exchange("/v3/oauth2/tokens", code, cb).pyErr(t, 400, "authorization code not valid.")

	// Expiry: 600 s plus 6 s of fudge.
	_, params = authorize(q)
	clock.Advance(607 * time.Second)
	exchange("/v3/oauth2/tokens", params.Get("code"), cb).pyErr(t, 400, "authorization code has expired.")

	// OIDC endpoint: bare JSON, no refresh token, OIDC claims.
	q.Set("state", "xyz")
	q.Set("nonce", "n-123")
	_, params = authorize(q)
	if params.Get("state") != "xyz" {
		t.Errorf("state = %q", params.Get("state"))
	}
	r := exchange("/v3/oauth2/tokens/oidc", params.Get("code"), cb)
	if r.code != 200 {
		t.Fatalf("oidc: %d %s", r.code, r.body)
	}
	var oidc map[string]any
	json.Unmarshal(r.body, &oidc)
	keys := make([]string, 0, len(oidc))
	for k := range oidc {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if !reflect.DeepEqual(keys, []string{"access_token", "expires_in", "id_token", "token_type"}) ||
		oidc["token_type"] != "Bearer" || oidc["id_token"] != oidc["access_token"] || oidc["expires_in"] != 14400.0 {
		t.Fatalf("oidc body = %s", r.body)
	}
	oc := claimsOf(t, oidc["access_token"].(string))
	if oc["aud"] != "web" || oc["nonce"] != "n-123" || oc["email"] != testUser || oc["extravar"] != testUser || oc["iat"] == nil {
		t.Errorf("oidc claims = %v", oc)
	}
	// Python services reject tokens with an aud claim.
	e.do("GET", "/v3/oauth2/clients", nil, oidc["access_token"].(string)).pyErr(t, 400, "Invalid Tapis token.")

	// Quirks of the OIDC endpoint: JSON bodies fail OpenAPI validation (the
	// path is not in the spec), and the password and refresh_token grants hit
	// an unbound local variable.
	r = e.do("POST", "/v3/oauth2/tokens/oidc", map[string]string{"grant_type": "password"}, "")
	r.pyErr(t, 400, "Invalid POST data: [PathNotFound(url='"+e.hs.URL+"/v3/oauth2/tokens/oidc')].")
	r = e.grantForm("/v3/oauth2/tokens/oidc", url.Values{"grant_type": {"password"}, "username": {testUser},
		"password": {testPass}})
	r.pyErr(t, 500, "Unrecognized exception type: <class 'UnboundLocalError'>. Exception: "+
		"local variable 'passthrough_nonce' referenced before assignment")

	// Implicit grant.
	q = url.Values{"client_id": {"web"}, "redirect_uri": {cb}, "response_type": {"token"}}
	_, params = authorize(q)
	if params.Get("token_type") != "Bearer" || params.Get("expires_in") != "14400" ||
		claimsOf(t, params.Get("access_token"))["tapis/grant_type"] != "implicit" {
		t.Errorf("implicit redirect = %v", params)
	}

	// check_client errors.
	for _, tc := range []struct {
		q   url.Values
		msg string
	}{
		{url.Values{}, "Required query parameter client_id missing."},
		{url.Values{"client_id": {"nope"}}, "Invalid client."},
		{url.Values{"client_id": {"web"}}, "Required query parameter response_type missing or not supported."},
		{url.Values{"client_id": {"web"}, "response_type": {"code"}}, "Required query parameter redirect_uri missing."},
		{url.Values{"client_id": {"web"}, "response_type": {"code"}, "redirect_uri": {"x"}},
			"redirect_uri query parameter does not match the registered callback_url for the client."},
	} {
		e.do("GET", "/v3/oauth2/authorize?"+tc.q.Encode(), nil, "").pyErr(t, 400, tc.msg)
	}
}

func TestAuthorizeLoginForm(t *testing.T) {
	e := newTestEnv(t)
	cb := "https://app.example/cb"
	e.srv.AddClient(OAuthClient{Owner: testUser, ClientID: "web", ClientKey: "wk", CallbackURL: cb})
	q := url.Values{"client_id": {"web"}, "redirect_uri": {cb}, "response_type": {"code"}}
	r := e.do("GET", "/v3/oauth2/authorize?"+q.Encode(), nil, "")
	if r.code != 200 || !strings.Contains(string(r.body), `name="password"`) {
		t.Fatalf("login form: %d %s", r.code, r.body)
	}
	noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	f := url.Values{"client_id": {"web"}, "redirect_uri": {cb}, "response_type": {"code"},
		"username": {testUser}, "password": {testPass}, "approve": {"true"}}
	res, err := noRedirect.PostForm(e.hs.URL+"/v3/oauth2/authorize", f)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 302 || !strings.HasPrefix(res.Header.Get("Location"), cb+"?code=") {
		t.Errorf("approve: %d %s", res.StatusCode, res.Header.Get("Location"))
	}
}

func TestRevokeEndpoint(t *testing.T) {
	e := newTestEnv(t)
	e.addClient(testUser, "cid", "ckey")
	tr := e.passwordGrant("cid", "ckey")
	at, rt := tr.AccessToken.AccessToken, tr.RefreshToken.RefreshToken

	r := e.do("POST", "/v3/oauth2/tokens/revoke", map[string]string{"token": at}, "")
	env := r.env(t)
	if r.code != 200 || env.Message != "Token "+tr.AccessToken.JTI+" has been revoked." || string(env.Result) != `""` {
		t.Fatalf("revoke: %d %s", r.code, r.body)
	}
	// The proxy rejects the revoked access token on every service.
	for _, p := range []string{"/v3/jobs/list", "/v3/oauth2/clients"} {
		if r := e.do("GET", p, nil, at); r.code != 500 || !strings.Contains(string(r.body), "Token is revoked.") {
			t.Errorf("revoked access token on %s: %d %s", p, r.code, r.body)
		}
	}
	// Revoking the access token leaves its refresh token alone.
	fresh := e.grant(map[string]string{"grant_type": "refresh_token", "refresh_token": rt,
		"client_id": "cid", "client_key": "ckey"}).tokens(t)

	if r := e.do("POST", "/v3/oauth2/tokens/revoke", map[string]string{"token": rt}, ""); r.code != 200 {
		t.Fatalf("revoke refresh: %d %s", r.code, r.body)
	}
	// A revoked refresh token no longer refreshes.
	e.grant(map[string]string{"grant_type": "refresh_token", "refresh_token": rt,
		"client_id": "cid", "client_key": "ckey"}).pyErr(t, 400, "Invalid refresh_token.")
	// Tokens minted from it before revocation are unaffected.
	if r := e.do("GET", "/v3/jobs/list", nil, fresh.AccessToken.AccessToken); r.code != 200 {
		t.Errorf("sibling token rejected: %d", r.code)
	}

	e.do("POST", "/v3/oauth2/tokens/revoke", map[string]string{"token": "garbage"}, "").pyErr(t, 400,
		"Invalid POST data; could not validate the token: debug data: Could not parse the Tapis access token..")
	e.do("POST", "/v3/oauth2/tokens/revoke", map[string]string{"token": ""}, "").pyErr(t, 400,
		"No Tapis access token found in the request.")
	e.grantForm("/v3/oauth2/tokens/revoke", url.Values{"token": {at}}).pyErr(t, 400,
		"Unable to parse message payload; is it JSON?")
}

func TestTokenExpiry(t *testing.T) {
	clock := newFakeClock()
	e := newTestEnv(t, withClock(clock), func(c *Config) {
		c.TokenTTL = time.Minute
		c.RefreshTTL = time.Hour
	})
	e.addClient(testUser, "cid", "ckey")
	tr := e.passwordGrant("cid", "ckey")
	if tr.AccessToken.ExpiresIn != 60 || tr.RefreshToken.ExpiresIn != 3600 {
		t.Fatalf("expires_in = %d/%d", tr.AccessToken.ExpiresIn, tr.RefreshToken.ExpiresIn)
	}
	wantAt := pythonISO(clock.Now().Add(time.Minute))
	if tr.AccessToken.ExpiresAt != wantAt {
		t.Errorf("expires_at = %q, want %q", tr.AccessToken.ExpiresAt, wantAt)
	}
	at := tr.AccessToken.AccessToken
	if r := e.do("GET", "/v3/systems/x", nil, at); r.code == 401 {
		t.Fatalf("fresh token rejected: %s", r.body)
	}
	clock.Advance(61 * time.Second)
	for _, p := range []string{"/v3/jobs/list", "/v3/systems/x", "/v3/apps/x", "/v3/files/ops/x/"} {
		if r := e.do("GET", p, nil, at); r.code != 401 || !strings.HasPrefix(string(r.body), "TAPIS_SECURITY_JWT_EXPIRED") {
			t.Errorf("%s with expired token: %d %s", p, r.code, r.body)
		}
	}
	// The refresh token outlives the access token.
	rr := e.grant(map[string]string{"grant_type": "refresh_token", "refresh_token": tr.RefreshToken.RefreshToken,
		"client_id": "cid", "client_key": "ckey"}).tokens(t)
	if r := e.do("GET", "/v3/jobs/list", nil, rr.AccessToken.AccessToken); r.code != 200 {
		t.Errorf("refreshed token: %d %s", r.code, r.body)
	}
	clock.Advance(time.Hour)
	e.grant(map[string]string{"grant_type": "refresh_token", "refresh_token": tr.RefreshToken.RefreshToken,
		"client_id": "cid", "client_key": "ckey"}).pyErr(t, 400, "Invalid refresh_token.")
}

func TestAllowableGrantTypes(t *testing.T) {
	e := newTestEnv(t, func(c *Config) { c.AllowableGrantTypes = []string{"password", "device_code"} })
	e.addClient(testUser, "cid", "ckey")
	tr := e.passwordGrant("cid", "ckey")
	e.grant(map[string]string{"grant_type": "refresh_token", "refresh_token": tr.RefreshToken.RefreshToken,
		"client_id": "cid", "client_key": "ckey"}).pyErr(t, 400, "Invalid grant_type (refresh_token); this grant "+
		"type is not allowed for this tenant. Allowable grant types: ['password', 'device_code']")
	e.srv.AddClient(OAuthClient{Owner: testUser, ClientID: "web", ClientKey: "wk", CallbackURL: "https://cb/"})
	e.do("GET", "/v3/oauth2/authorize?client_id=web&redirect_uri=https://cb/&response_type=code", nil, "").
		pyErr(t, 400, "The authorization_code grant type is not allowed for this tenant. "+
			"Allowable grant types: ['password', 'device_code']")

	// Changing the tenant config at run time; password not allowed.
	e.srv.SetTenantConfig(TenantConfig{AllowableGrantTypes: []string{"refresh_token"}})
	e.grant(map[string]string{"grant_type": "password", "username": testUser, "password": testPass}).pyErr(t, 400,
		"Invalid grant_type (password); this grant type is not allowed for this tenant. "+
			"Allowable grant types: ['refresh_token']")
	e.grant(map[string]string{"grant_type": "refresh_token", "refresh_token": tr.RefreshToken.RefreshToken,
		"client_id": "cid", "client_key": "ckey"}).tokens(t)

	// An allowed grant the authenticator does not implement on this endpoint.
	e.srv.SetTenantConfig(TenantConfig{AllowableGrantTypes: DefaultGrantTypes()})
	e.grant(map[string]string{"grant_type": "implicit", "client_id": "cid", "client_key": "ckey"}).pyErr(t, 400,
		"Invalid grant_type")
}

func TestTokenRequestQuirks(t *testing.T) {
	e := newTestEnv(t)
	req, _ := http.NewRequest("POST", e.hs.URL+"/v3/oauth2/tokens", strings.NewReader(`{"grant_type":"password"}`))
	e.send(req).pyErr(t, 500, "Unrecognized exception type: <class 'AttributeError'>. "+
		"Exception: 'NoneType' object has no attribute 'startswith'")
	req, _ = http.NewRequest("POST", e.hs.URL+"/v3/oauth2/tokens", strings.NewReader(`x`))
	req.Header.Set("Content-Type", "text/plain")
	e.send(req).pyErr(t, 400, "Invalid POST data: [MediaTypeNotFound(mimetype='text/plain', "+
		"availableMimetypes=['application/json', 'application/x-www-form-urlencoded'])].")
}

func TestSeedOAuth(t *testing.T) {
	seed, err := ParseSeed([]byte(`
users:
  alice: pw
tenantConfig:
  allowable_grant_types: [password, refresh_token, device_code]
  default_access_token_ttl: 600
  default_refresh_token_ttl: 7200
clients:
  - client_id: gahp
    client_key: gahp-secret
    callback_url: https://cb.example/
  - client_id: bobs
    client_key: k
    owner: bob
`))
	if err != nil {
		t.Fatal(err)
	}
	e := newTestEnv(t)
	if err := e.srv.ApplySeed(seed); err != nil {
		t.Fatal(err)
	}
	tc := e.srv.TenantConfig()
	if !reflect.DeepEqual(tc.AllowableGrantTypes, []string{"password", "refresh_token", "device_code"}) ||
		tc.DefaultAccessTokenTTL != 10*time.Minute || tc.DefaultRefreshTokenTTL != 2*time.Hour ||
		tc.MaxAccessTokenTTL != 365*24*time.Hour || tc.MaxRefreshTokenTTL != 2*365*24*time.Hour {
		t.Errorf("tenant config = %+v", tc)
	}
	c, ok := e.srv.GetClient("gahp")
	if !ok || c.Owner != "alice" || c.ClientKey != "gahp-secret" || c.CallbackURL != "https://cb.example/" || !c.Active {
		t.Errorf("seeded client = %+v %v", c, ok)
	}
	if c, _ := e.srv.GetClient("bobs"); c.Owner != "bob" {
		t.Errorf("owner = %q", c.Owner)
	}
	tr := e.grant(map[string]string{"grant_type": "password", "username": "alice", "password": "pw",
		"client_id": "gahp", "client_key": "gahp-secret"}).tokens(t)
	if tr.AccessToken.ExpiresIn != 600 || tr.RefreshToken.ExpiresIn != 7200 {
		t.Errorf("TTLs = %d/%d", tr.AccessToken.ExpiresIn, tr.RefreshToken.ExpiresIn)
	}
	if err := e.srv.ApplySeed(&Seed{Clients: []SeedClient{{ClientID: "gahp"}}}); err == nil {
		t.Errorf("duplicate seeded client accepted")
	}
}

func TestPythonISO(t *testing.T) {
	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	if got := pythonISO(ts); got != "2026-12-01T12:00:00+00:00" {
		t.Errorf("pythonISO = %q", got)
	}
	if got := pythonISO(ts.Add(1500 * time.Microsecond)); got != "2026-12-01T12:00:00.001500+00:00" {
		t.Errorf("pythonISO = %q", got)
	}
}

func TestDeviceApproveMultipart(t *testing.T) {
	e := newTestEnv(t)
	e.addClient(testUser, "dc", "dk")
	code, uc := e.newDeviceCode("dc")
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for k, v := range map[string]string{"user_code": uc, "username": testUser, "password": testPass, "ttl": "3"} {
		mw.WriteField(k, v)
	}
	mw.Close()
	req, _ := http.NewRequest("POST", e.hs.URL+"/v3/oauth2/device?client_id=dc", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if r := e.send(req); r.code != 200 {
		t.Fatalf("multipart approve: %d %s", r.code, r.body)
	}
	tr := e.grant(map[string]string{"grant_type": "device_code", "device_code": code, "client_id": "dc"}).tokens(t)
	if tr.AccessToken.ExpiresIn != 3*86400 {
		t.Errorf("expires_in = %d", tr.AccessToken.ExpiresIn)
	}
}
