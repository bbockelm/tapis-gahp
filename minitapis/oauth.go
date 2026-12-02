package minitapis

// The OAuth2 half of the Tapis Authenticator: clients, the token grants
// (password, authorization_code, device_code, refresh_token), the OIDC token
// endpoint, revocation and the device-code verification page. It follows
// authenticator/service/controllers.py (_handle_tokens_request,
// ClientsResource, DeviceCodeResource, RevokeTokensResource,
// OIDCTokensResource), models.py and tokens-api/service/models.py. The
// browser steps (login, device approval, authorize) are replaced by
// test-friendly stand-ins; see README.md.

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"math/big"
	"mime"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// DefaultGrantTypes returns the authenticator's default allowable_grant_types
// (models.initialize_tenant_configs).
func DefaultGrantTypes() []string {
	return []string{"password", "implicit", "authorization_code", "refresh_token", "device_code"}
}

// TenantConfig is the authenticator's per-tenant OAuth2 configuration
// (the TenantConfig model).
type TenantConfig struct {
	AllowableGrantTypes    []string
	DefaultAccessTokenTTL  time.Duration
	DefaultRefreshTokenTTL time.Duration
	// MaxAccessTokenTTL caps the lifetime a user chooses for a device
	// login.
	MaxAccessTokenTTL  time.Duration
	MaxRefreshTokenTTL time.Duration
}

// TenantConfig returns a copy of the tenant's OAuth2 configuration.
func (s *Server) TenantConfig() TenantConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	tc := s.tenant
	tc.AllowableGrantTypes = append([]string(nil), s.tenant.AllowableGrantTypes...)
	return tc
}

// SetTenantConfig replaces the tenant's OAuth2 configuration. Zero
// durations and a nil AllowableGrantTypes leave the current value; an empty
// non-nil AllowableGrantTypes allows no grant at all.
func (s *Server) SetTenantConfig(tc TenantConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tc.AllowableGrantTypes != nil {
		s.tenant.AllowableGrantTypes = append([]string{}, tc.AllowableGrantTypes...)
	}
	for _, p := range []struct{ dst, src *time.Duration }{
		{&s.tenant.DefaultAccessTokenTTL, &tc.DefaultAccessTokenTTL},
		{&s.tenant.DefaultRefreshTokenTTL, &tc.DefaultRefreshTokenTTL},
		{&s.tenant.MaxAccessTokenTTL, &tc.MaxAccessTokenTTL},
		{&s.tenant.MaxRefreshTokenTTL, &tc.MaxRefreshTokenTTL},
	} {
		if *p.src > 0 {
			*p.dst = *p.src
		}
	}
}

func (s *Server) now() time.Time { return s.cfg.Now().UTC() }

// ---------------------------------------------------------------------------
// Python response helpers
// ---------------------------------------------------------------------------

// pythonEnvelope is the response shape of the Python services
// (authenticator, tokens): no commit/build, metadata defaults to {}. Flask
// 1.1 sorts JSON keys, so the fields are in alphabetical order.
type pythonEnvelope struct {
	Message  string         `json:"message"`
	Metadata map[string]any `json:"metadata"`
	Result   any            `json:"result"`
	Status   string         `json:"status"`
	Version  string         `json:"version"`
}

func (s *Server) writePython(w http.ResponseWriter, code int, status, msg string, result any) {
	writePyJSON(w, code, pythonEnvelope{Result: result, Status: status, Message: msg,
		Version: s.cfg.Version, Metadata: map[string]any{}})
}

// writePyJSON writes v like Flask's jsonify: Python's json.dumps does not
// escape <, > and & (Gson, used by writeJSON, does).
func writePyJSON(w http.ResponseWriter, code int, v any) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(buf.Bytes())
}

// pyError writes a BaseTapisError; tapisservice's errors all default to
// HTTP 400 (ResourceError, PermissionsError, AuthenticationError, ...).
func (s *Server) pyError(w http.ResponseWriter, msg string) {
	s.writePython(w, http.StatusBadRequest, "error", msg, nil)
}

// pyUnrecognized writes what tapisflask.utils.handle_error produces for an
// exception that is not a BaseTapisError: HTTP 500.
func (s *Server) pyUnrecognized(w http.ResponseWriter, excType, msg string) {
	s.writePython(w, http.StatusInternalServerError, "error",
		fmt.Sprintf("Unrecognized exception type: <class '%s'>. Exception: %s", excType, msg), nil)
}

// pythonISO renders t like Python's datetime.isoformat() for an aware UTC
// datetime: "+00:00" offset, microseconds only when nonzero.
func pythonISO(t time.Time) string {
	t = t.UTC()
	if t.Nanosecond()/1000 == 0 {
		return t.Format("2006-01-02T15:04:05") + "+00:00"
	}
	return t.Format("2006-01-02T15:04:05.000000") + "+00:00"
}

// httpDate renders t the way Flask 1.1's jsonify renders a datetime
// (werkzeug http_date), e.g. "Tue, 01 Dec 2026 12:34:56 GMT".
func httpDate(t time.Time) string { return t.UTC().Format(http.TimeFormat) }

// pyStr renders an optional string like Python's f"{x}" (None when absent).
func pyStr(s string) string {
	if s == "" {
		return "None"
	}
	return s
}

// pyList renders a list of strings like Python's str(list).
func pyList(xs []string) string {
	q := make([]string, len(xs))
	for i, x := range xs {
		q[i] = "'" + x + "'"
	}
	return "[" + strings.Join(q, ", ") + "]"
}

func seconds(d time.Duration) int64 { return int64(d / time.Second) }

const alnum = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

// randString returns n characters drawn uniformly from chars
// (random.SystemRandom().choice in the source).
func randString(n int, chars string) string {
	b := make([]byte, n)
	max := big.NewInt(int64(len(chars)))
	for i := range b {
		v, err := rand.Int(rand.Reader, max)
		if err != nil {
			panic(err)
		}
		b[i] = chars[v.Int64()]
	}
	return string(b)
}

// ---------------------------------------------------------------------------
// Token validation (tapisservice.auth.validate_token)
// ---------------------------------------------------------------------------

// pyValidateToken validates a JWT the way the Python services do: the
// signature, exp, and the rejection of any "aud" claim (PyJWT with no
// expected audience). It does not check token_type or revocation. A
// non-empty message is the AuthenticationError/NoTokenError text.
func (s *Server) pyValidateToken(tok string) (map[string]any, string) {
	if tok == "" {
		return nil, "No Tapis access token found in the request."
	}
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return nil, "Could not parse the Tapis access token."
	}
	payload, err := b64.DecodeString(parts[1])
	if err != nil {
		return nil, "Could not parse the Tapis access token."
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil || claims == nil {
		return nil, "Could not parse the Tapis access token."
	}
	tenant, ok := claims["tapis/tenant_id"]
	if !ok {
		return nil, "Unable to process Tapis token; could not parse the tenant_id. It is possible " +
			"the token is in a format no longer supported by the platform."
	}
	if t, _ := tenant.(string); t != s.cfg.TenantID {
		return nil, "Unable to process Tapis token; unexpected tenant_id."
	}
	mac := hmac.New(sha256.New, s.cfg.Secret)
	mac.Write([]byte(parts[0] + "." + parts[1]))
	sig, err := b64.DecodeString(parts[2])
	if err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
		return nil, "Invalid Tapis token."
	}
	exp, ok := claims["exp"].(float64)
	if !ok || int64(exp) <= s.now().Unix() {
		return nil, "Invalid Tapis token."
	}
	if _, ok := claims["aud"]; ok {
		return nil, "Invalid Tapis token."
	}
	return claims, ""
}

// pyAuth wraps an authenticator endpoint that requires X-Tapis-Token
// (the clients API). Failures are JSON envelopes with HTTP 400, as
// tapisservice raises NoTokenError/AuthenticationError.
func (s *Server) pyAuth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok := r.Header.Get("X-Tapis-Token")
		if tok == "" {
			s.pyError(w, "No access token found in the request.")
			return
		}
		claims, msg := s.pyValidateToken(tok)
		if msg != "" {
			s.pyError(w, msg)
			return
		}
		user, _ := claims["tapis/username"].(string)
		jti, _ := claims["jti"].(string)
		// Real Tapis rejects revoked tokens in the site router, ahead of the
		// service.
		if tt, _ := claims["tapis/token_type"].(string); tt != "access" || user == "" || s.isRevoked(jti) {
			s.pyError(w, "Invalid Tapis token.")
			return
		}
		h(w, r.WithContext(withUser(r, user)))
	}
}

// ---------------------------------------------------------------------------
// Token minting (tokens-api TapisAccessToken / TapisRefreshToken)
// ---------------------------------------------------------------------------

// accessClaims builds the claims of an access token: the standard Tapis set
// plus extra (the authenticator's "claims" argument to POST /v3/tokens).
func (s *Server) accessClaims(iss, username string, extra map[string]any, now time.Time, ttl time.Duration) map[string]any {
	c := map[string]any{
		"jti":                  newUUID(),
		"iss":                  iss,
		"sub":                  username + "@" + s.cfg.TenantID,
		"tapis/tenant_id":      s.cfg.TenantID,
		"tapis/token_type":     "access",
		"tapis/delegation":     false,
		"tapis/delegation_sub": nil,
		"tapis/username":       username,
		"tapis/account_type":   "user",
		"exp":                  now.Add(ttl).Unix(),
	}
	for k, v := range extra {
		c[k] = v
	}
	return c
}

// issuerFor is the "iss" of tokens minted for r: the tenant's URL, as the
// request reached it, unless Config.Issuer fixes it.
func (s *Server) issuerFor(r *http.Request) string {
	if s.cfg.Issuer != "" {
		return s.cfg.Issuer
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host + "/v3/tokens"
}

// SetIssuer sets the "iss" of tokens minted without a request
// (IssueToken), normally <the server's URL>/v3/tokens.
func (s *Server) SetIssuer(iss string) {
	s.mu.Lock()
	s.issuer = iss
	s.mu.Unlock()
}

func (s *Server) defaultIssuer() string {
	if s.cfg.Issuer != "" {
		return s.cfg.Issuer
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.issuer != "" {
		return s.issuer
	}
	return "https://" + s.cfg.TenantID + ".tapis.io/v3/tokens"
}

// mintTokens produces the authenticator's token result: an access token
// and, if withRefresh, a refresh token carrying the access token's claims.
func (s *Server) mintTokens(iss, username string, extra map[string]any, accessTTL time.Duration,
	withRefresh bool, refreshTTL time.Duration) (map[string]any, error) {
	now := s.now()
	ac := s.accessClaims(iss, username, extra, now, accessTTL)
	at, err := s.signJWT(ac)
	if err != nil {
		return nil, err
	}
	result := map[string]any{
		"access_token": map[string]any{
			"access_token": at,
			"id_token":     at,
			"expires_at":   pythonISO(now.Add(accessTTL)),
			"expires_in":   seconds(accessTTL),
			"jti":          ac["jti"],
		},
	}
	if !withRefresh {
		return result, nil
	}
	// get_refresh_from_access_token_data: the refresh token holds the access
	// token's claims (minus exp, plus ttl) and no username of its own, so
	// services cannot accept it as an access token.
	nested := map[string]any{}
	for k, v := range ac {
		if k != "exp" {
			nested[k] = v
		}
	}
	nested["ttl"] = seconds(accessTTL)
	rc := map[string]any{
		"jti":                newUUID(),
		"iss":                iss,
		"sub":                username + "@" + s.cfg.TenantID,
		"tapis/initial_ttl":  seconds(refreshTTL),
		"tapis/tenant_id":    s.cfg.TenantID,
		"tapis/token_type":   "refresh",
		"exp":                now.Add(refreshTTL).Unix(),
		"tapis/access_token": nested,
	}
	rt, err := s.signJWT(rc)
	if err != nil {
		return nil, err
	}
	result["refresh_token"] = map[string]any{
		"refresh_token": rt,
		"expires_at":    pythonISO(now.Add(refreshTTL)),
		"expires_in":    seconds(refreshTTL),
		"jti":           rc["jti"],
	}
	return result, nil
}

// IssueToken mints an access token for user without a password check
// (test helper). It has the claims of a password-grant token.
func (s *Server) IssueToken(user string) (string, error) {
	return s.IssueTokenTTL(user, s.TenantConfig().DefaultAccessTokenTTL)
}

// IssueTokenTTL mints an access token with a custom lifetime; a negative
// ttl yields an already-expired token (test helper).
func (s *Server) IssueTokenTTL(user string, ttl time.Duration) (string, error) {
	return s.signJWT(s.accessClaims(s.defaultIssuer(), user,
		map[string]any{"tapis/client_id": nil, "tapis/grant_type": "password"}, s.now(), ttl))
}

// ---------------------------------------------------------------------------
// Clients (/v3/oauth2/clients)
// ---------------------------------------------------------------------------

// OAuthClient is an OAuth2 client registered with the authenticator.
type OAuthClient struct {
	ClientID    string `json:"client_id"`
	ClientKey   string `json:"client_key"`
	Owner       string `json:"owner"`
	CallbackURL string `json:"callback_url"`
	DisplayName string `json:"display_name"`
	Description string `json:"description"`
	Active      bool   `json:"active"`
}

type oauthClient struct {
	OAuthClient
	seq     int
	created time.Time
	updated time.Time
}

// serialize is Client.serialize; datetimes go through Flask's jsonify.
func (c *oauthClient) serialize(tenant string) map[string]any {
	return map[string]any{
		"client_id":        c.ClientID,
		"client_key":       c.ClientKey,
		"owner":            c.Owner,
		"callback_url":     c.CallbackURL,
		"create_time":      httpDate(c.created),
		"last_update_time": httpDate(c.updated),
		"display_name":     c.DisplayName,
		"description":      c.Description,
		"tenant_id":        tenant,
		"active":           c.Active,
	}
}

// generateClientID stands in for Client.generate_client_id (a Hashids
// encoding of part of a uuid1): a short alphanumeric string.
func generateClientID() string { return randString(12, alnum) }

// clientSpec is a client creation request; nil fields were absent.
type clientSpec struct {
	ClientID    *string `json:"client_id"`
	ClientKey   *string `json:"client_key"`
	CallbackURL *string `json:"callback_url"`
	DisplayName *string `json:"display_name"`
	Description *string `json:"description"`
}

// createClient is Client.get_derived_values plus the insert.
func (s *Server) createClient(owner string, spec clientSpec) (*oauthClient, string) {
	or := func(p *string, def func() string) string {
		if p != nil {
			return *p
		}
		return def()
	}
	c := &oauthClient{OAuthClient: OAuthClient{
		ClientID:    or(spec.ClientID, generateClientID),
		ClientKey:   or(spec.ClientKey, generateClientID),
		Owner:       owner,
		CallbackURL: or(spec.CallbackURL, func() string { return "" }),
		Description: or(spec.Description, func() string { return "" }),
		Active:      true,
	}}
	c.DisplayName = or(spec.DisplayName, func() string {
		if len(c.ClientID) > 50 {
			return c.ClientID[:50]
		}
		return c.ClientID
	})
	c.created = s.now()
	c.updated = c.created
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.clients[c.ClientID]; dup {
		return nil, fmt.Sprintf("Invalid POST data; This change would violate uniqueness constraints. "+
			"Details: Key (client_id)=(%s) already exists.", c.ClientID)
	}
	c.seq = len(s.clients)
	s.clients[c.ClientID] = c
	return c, ""
}

// AddClient registers an OAuth2 client owned by c.Owner (test/seed helper).
// An empty ClientID or ClientKey is generated; Active is ignored (new
// clients are active). It returns the client as stored.
func (s *Server) AddClient(c OAuthClient) (OAuthClient, error) {
	spec := clientSpec{CallbackURL: &c.CallbackURL, Description: &c.Description}
	if c.ClientID != "" {
		spec.ClientID = &c.ClientID
	}
	if c.ClientKey != "" {
		spec.ClientKey = &c.ClientKey
	}
	if c.DisplayName != "" {
		spec.DisplayName = &c.DisplayName
	}
	nc, msg := s.createClient(c.Owner, spec)
	if msg != "" {
		return OAuthClient{}, errors.New(msg)
	}
	return nc.OAuthClient, nil
}

// GetClient returns a registered client, including inactive ones.
func (s *Server) GetClient(clientID string) (OAuthClient, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.clients[clientID]
	if !ok {
		return OAuthClient{}, false
	}
	return c.OAuthClient, true
}

// lookupClient finds a client by id and key, as the token grants do
// (Client.query.filter_by(tenant_id, client_id, client_key)). Inactive
// clients are not excluded: the source does not filter on active.
func (s *Server) lookupClient(id, key string) *oauthClient {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.clients[id]
	if !ok || id == "" || c.ClientKey != key {
		return nil
	}
	cp := *c
	return &cp
}

func (s *Server) handleCreateClient(w http.ResponseWriter, r *http.Request) {
	var spec clientSpec
	if err := readJSON(r, &spec); err != nil {
		s.pyError(w, "Invalid POST data: "+err.Error()+".")
		return
	}
	c, msg := s.createClient(userFrom(r), spec)
	if msg != "" {
		s.pyError(w, msg)
		return
	}
	s.log.Info("oauth client created", "client_id", c.ClientID, "owner", c.Owner)
	// The spec says 201; utils.ok returns 200.
	s.writePython(w, http.StatusOK, "success", "Client created successfully.", c.serialize(s.cfg.TenantID))
}

func (s *Server) handleListClients(w http.ResponseWriter, r *http.Request) {
	// request.args.get("show_inactive", False): any non-empty value,
	// including "false", is truthy.
	showInactive := r.URL.Query().Get("show_inactive") != ""
	user := userFrom(r)
	s.mu.Lock()
	var list []*oauthClient
	for _, c := range s.clients {
		if c.Owner == user && (showInactive || c.Active) {
			cp := *c
			list = append(list, &cp)
		}
	}
	s.mu.Unlock()
	sort.Slice(list, func(i, j int) bool { return list[i].seq < list[j].seq })
	out := make([]map[string]any, 0, len(list))
	for _, c := range list {
		out = append(out, c.serialize(s.cfg.TenantID))
	}
	s.writePython(w, http.StatusOK, "success", "Clients retrieved successfully.", out)
}

// ownedClient fetches client_id for the request user; on failure it writes
// the error and returns nil. The caller must not hold s.mu.
func (s *Server) ownedClient(w http.ResponseWriter, r *http.Request) *oauthClient {
	id := r.PathValue("client_id")
	s.mu.Lock()
	c, ok := s.clients[id]
	s.mu.Unlock()
	if !ok {
		s.pyError(w, fmt.Sprintf("No client found with id %s.", id))
		return nil
	}
	if c.Owner != userFrom(r) {
		s.pyError(w, "Not authorized for this client.")
		return nil
	}
	return c
}

func (s *Server) handleGetClient(w http.ResponseWriter, r *http.Request) {
	c := s.ownedClient(w, r)
	if c == nil {
		return
	}
	s.mu.Lock()
	out := c.serialize(s.cfg.TenantID)
	s.mu.Unlock()
	s.writePython(w, http.StatusOK, "success", "Client object retrieved successfully.", out)
}

func (s *Server) handleUpdateClient(w http.ResponseWriter, r *http.Request) {
	var body map[string]json.RawMessage
	if err := readJSON(r, &body); err != nil {
		s.pyError(w, "Invalid PUT data: "+err.Error())
		return
	}
	for _, f := range []string{"client_id", "client_key", "description"} {
		if _, ok := body[f]; ok {
			s.pyError(w, fmt.Sprintf("Changing %s not currently supported.", f))
			return
		}
	}
	c := s.ownedClient(w, r)
	if c == nil {
		return
	}
	var upd struct {
		CallbackURL *string `json:"callback_url"`
		DisplayName *string `json:"display_name"`
	}
	raw, _ := json.Marshal(body)
	if err := json.Unmarshal(raw, &upd); err != nil {
		s.pyError(w, "Invalid PUT data: "+err.Error())
		return
	}
	s.mu.Lock()
	if upd.CallbackURL != nil {
		c.CallbackURL = *upd.CallbackURL
	}
	if upd.DisplayName != nil {
		c.DisplayName = *upd.DisplayName
	}
	// last_update_time is not touched: the column only has an insert default.
	out := c.serialize(s.cfg.TenantID)
	s.mu.Unlock()
	s.writePython(w, http.StatusOK, "success", "Client updated successfully", out)
}

func (s *Server) handleDeleteClient(w http.ResponseWriter, r *http.Request) {
	c := s.ownedClient(w, r)
	if c == nil {
		return
	}
	s.mu.Lock()
	c.Active = false
	out := c.serialize(s.cfg.TenantID)
	s.mu.Unlock()
	s.writePython(w, http.StatusOK, "success", "Client status updated to inactive successfully", out)
}

// ---------------------------------------------------------------------------
// Device codes
// ---------------------------------------------------------------------------

type deviceCode struct {
	code, userCode, clientID, clientKey string
	username, status                    string // status: Created, Entered
	verificationURI                     string
	expiry                              time.Time
	accessTokenTTL                      time.Duration
}

// codeFudge is the clock-skew allowance the authenticator adds to device-
// and authorization-code expiry.
const codeFudge = 6 * time.Second

// baseURL is the request's scheme://host. The authenticator rewrites
// http:// to https:// unless the host contains "localhost"; minitapis keeps
// the request's scheme (honoring X-Forwarded-Proto) so the URL works in CI.
func baseURL(r *http.Request) string {
	u, _ := url.Parse(requestURL(r))
	return u.Scheme + "://" + u.Host
}

func (s *Server) handleDeviceCode(w http.ResponseWriter, r *http.Request) {
	mt, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mt != "application/json" {
		// The source validates against the OpenAPI spec, which only lists
		// application/json for this endpoint (message text approximated).
		s.pyError(w, fmt.Sprintf("Invalid POST data: [MediaTypeNotFound(mimetype='%s', "+
			"availableMimetypes=['application/json'])].", mt))
		return
	}
	var body struct {
		ClientID *string `json:"client_id"`
	}
	if err := readJSON(r, &body); err != nil {
		s.pyError(w, "Invalid POST data: "+err.Error()+".")
		return
	}
	if body.ClientID == nil {
		s.pyError(w, `Invalid POST data: [ValidationError("'client_id' is a required property")].`)
		return
	}
	clientID := *body.ClientID
	s.mu.Lock()
	defer s.mu.Unlock()
	client, ok := s.clients[clientID]
	if !ok {
		s.pyError(w, "Invalid client: "+clientID)
		return
	}
	dc := &deviceCode{
		code:            randString(40, alnum),
		clientID:        clientID,
		clientKey:       client.ClientKey,
		status:          "Created",
		verificationURI: baseURL(r) + "/v3/oauth2/device?client_id=" + url.QueryEscape(clientID),
		expiry:          s.now().Add(s.cfg.DeviceCodeTTL),
		accessTokenTTL:  s.cfg.DeviceTokenTTL,
	}
	for {
		dc.userCode = randString(8, alnum[:52])
		if s.deviceByUserCode(dc.userCode) == nil {
			break
		}
	}
	s.deviceCodes[dc.code] = dc
	s.log.Info("device code created", "client_id", clientID, "user_code", dc.userCode)
	s.writePython(w, http.StatusOK, "success", "Token created successfully.", map[string]any{
		"client_id":        clientID,
		"user_code":        dc.userCode,
		"device_code":      dc.code,
		"verification_uri": dc.verificationURI,
		// Quirk: expires_in is the expiry_time datetime, which Flask
		// renders as an HTTP date, not a number of seconds.
		"expires_in": httpDate(dc.expiry),
	})
}

// deviceByUserCode must be called with s.mu held.
func (s *Server) deviceByUserCode(userCode string) *deviceCode {
	for _, dc := range s.deviceCodes {
		if dc.userCode == userCode {
			return dc
		}
	}
	return nil
}

// takeDeviceCode is DeviceCode.validate_code, the client_id comparison and
// DeviceCode.consume_code, done atomically. It returns the consumed code or
// the error message.
func (s *Server) takeDeviceCode(code, clientID string) (*deviceCode, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	dc, ok := s.deviceCodes[code]
	if !ok {
		return nil, "device code not valid."
	}
	// The status check comes first, so a code that is never entered reports
	// "not ready" forever, even after it expires.
	if dc.status != "Entered" {
		return nil, "device code not ready."
	}
	if s.now().After(dc.expiry.Add(codeFudge)) {
		delete(s.deviceCodes, code)
		return nil, "device code has expired and is now deleted."
	}
	if clientID != dc.clientID {
		return nil, "Client IDs do not match between device code and passed in client_id"
	}
	delete(s.deviceCodes, code)
	return dc, ""
}

// ApproveDeviceCode does what a user does in the browser: enter userCode
// at the verification page as username, then approve with a token TTL in
// days (ttlDays <= 0 keeps the default, 30 days). The authenticator issues
// tokens for the code as soon as it is entered; approval only sets the TTL.
func (s *Server) ApproveDeviceCode(userCode, username string, ttlDays int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	dc := s.deviceByUserCode(userCode)
	if dc == nil {
		return errors.New("Invalid code.")
	}
	if dc.status != "Created" {
		return errors.New("Code not eligible to be entered")
	}
	dc.status = "Entered"
	dc.username = username
	if ttlDays > 0 {
		dc.accessTokenTTL = time.Duration(ttlDays) * 24 * time.Hour
	}
	return nil
}

// DenyDeviceCode is a minitapis stand-in for a user refusing a device
// login. Real Tapis has no denial: the code just stays unentered and polls
// get "device code not ready." until the client gives up. minitapis deletes
// the code, so polls get "device code not valid.".
func (s *Server) DenyDeviceCode(userCode string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	dc := s.deviceByUserCode(userCode)
	if dc == nil {
		return errors.New("Invalid code.")
	}
	delete(s.deviceCodes, dc.code)
	return nil
}

var pageTmpl = template.Must(template.New("page").Parse(`<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>{{.Title}}</title></head>
<body>
<h1>{{.Title}}</h1>
{{if .Error}}<ul><li>Error: {{.Error}}</li></ul>{{end}}
{{if .Message}}<p>{{.Message}}</p>{{end}}
{{if .Form}}<form action="" method="post">
{{range $k, $v := .Hidden}}<input type="hidden" name="{{$k}}" value="{{$v}}">
{{end}}{{if .UserCode}}<p><label for="user_code">User Code</label> <input id="user_code" type="text" name="user_code" value="{{.UserCodeValue}}" required></p>
{{end}}<p><label for="username">Username</label> <input id="username" type="text" name="username" required></p>
<p><label for="password">Password</label> <input id="password" type="password" name="password" required></p>
{{if .TTL}}<p><label for="ttl">Token lifetime (days, default 30)</label> <input id="ttl" type="text" name="ttl"></p>
{{end}}<p><button type="submit" name="approve" value="true">Approve</button>
<button type="submit" name="deny" value="true">Deny</button></p>
</form>{{end}}
</body></html>
`))

type htmlPage struct {
	Title, Error, Message string
	Form, UserCode, TTL   bool
	UserCodeValue         string
	Hidden                map[string]string
}

func writePage(w http.ResponseWriter, code int, p htmlPage) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	_ = pageTmpl.Execute(w, p)
}

func devicePage(r *http.Request, errMsg string) htmlPage {
	return htmlPage{Title: "Enter User Code", Error: errMsg, Form: true, UserCode: true, TTL: true,
		UserCodeValue: r.FormValue("user_code"),
		Hidden:        map[string]string{"client_id": r.FormValue("client_id")}}
}

// handleDevicePage serves the verification_uri: a form taking the user
// code, the user's credentials and the token TTL (stand-in for the
// authenticator's login, device-code and authorize pages).
func (s *Server) handleDevicePage(w http.ResponseWriter, r *http.Request) {
	writePage(w, http.StatusOK, devicePage(r, ""))
}

// parseStandInForm parses a stand-in page's form, urlencoded or multipart
// (curl -d or curl -F/--form-string).
func parseStandInForm(r *http.Request) error {
	if mt, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); mt == "multipart/form-data" {
		return r.ParseMultipartForm(1 << 20)
	}
	return r.ParseForm()
}

// checkPassword reports whether username/password are valid.
func (s *Server) checkPassword(username, password string) bool {
	s.mu.Lock()
	pw, ok := s.users[username]
	s.mu.Unlock()
	return ok && username != "" && hmac.Equal([]byte(pw), []byte(password))
}

// handleDeviceSubmit approves (or, with deny set, denies) a user code.
// Stand-in failures are HTTP 400 so scripts using curl -f notice them.
func (s *Server) handleDeviceSubmit(w http.ResponseWriter, r *http.Request) {
	if err := parseStandInForm(r); err != nil {
		writePage(w, http.StatusBadRequest, devicePage(r, err.Error()))
		return
	}
	if !s.checkPassword(r.PostForm.Get("username"), r.PostForm.Get("password")) {
		writePage(w, http.StatusBadRequest, devicePage(r, "Invalid username/password combination."))
		return
	}
	userCode := r.PostForm.Get("user_code")
	s.mu.Lock()
	dc := s.deviceByUserCode(userCode)
	s.mu.Unlock()
	if dc == nil {
		// DeviceFlowResource.post raises ResourceError("Invalid code.").
		s.pyError(w, "Invalid code.")
		return
	}
	if r.PostForm.Get("deny") != "" {
		if err := s.DenyDeviceCode(userCode); err != nil {
			s.pyError(w, err.Error())
			return
		}
		writePage(w, http.StatusOK, htmlPage{Title: "Denied", Message: "The device login was denied."})
		return
	}
	ttl := r.PostForm.Get("ttl")
	days := 0
	if t := strings.TrimSpace(ttl); t != "" {
		n, err := strconv.Atoi(t)
		if err != nil {
			writePage(w, http.StatusBadRequest, devicePage(r, "Please enter an integer"))
			return
		}
		days = n
	}
	if err := s.ApproveDeviceCode(userCode, r.PostForm.Get("username"), days); err != nil {
		writePage(w, http.StatusBadRequest, devicePage(r, err.Error()))
		return
	}
	s.log.Info("device code approved", "user_code", userCode, "user", r.PostForm.Get("username"))
	writePage(w, http.StatusOK, htmlPage{Title: "Success",
		Message: "You have successfully authorized the device. You may now close this window."})
}

// ---------------------------------------------------------------------------
// Authorization codes (/v3/oauth2/authorize stand-in)
// ---------------------------------------------------------------------------

type authzCode struct {
	code, clientID, clientKey, username, nonce string
	expiry                                     time.Time
}

// handleAuthorize starts the authorization_code (response_type=code) or
// implicit (response_type=token) flow. It checks the client exactly as
// check_client does; the user is Config.AuthorizeUser, or the username and
// password parameters, or else it shows a login form that posts back here.
func (s *Server) handleAuthorize(w http.ResponseWriter, r *http.Request) {
	if err := parseStandInForm(r); err != nil {
		s.pyError(w, err.Error())
		return
	}
	clientID := r.Form.Get("client_id")
	redirectURI := r.Form.Get("redirect_uri")
	responseType := r.Form.Get("response_type")
	state := r.Form.Get("state")
	nonce := r.Form.Get("nonce")
	if clientID == "" {
		s.pyError(w, "Required query parameter client_id missing.")
		return
	}
	s.mu.Lock()
	c, ok := s.clients[clientID]
	var client oauthClient
	if ok {
		client = *c
	}
	s.mu.Unlock()
	if !ok {
		s.pyError(w, "Invalid client.")
		return
	}
	if responseType != "code" && responseType != "token" && responseType != "device_code" {
		s.pyError(w, "Required query parameter response_type missing or not supported.")
		return
	}
	if redirectURI == "" {
		s.pyError(w, "Required query parameter redirect_uri missing.")
		return
	}
	if client.CallbackURL != redirectURI {
		s.pyError(w, "redirect_uri query parameter does not match the registered callback_url for the client.")
		return
	}
	grants := s.TenantConfig().AllowableGrantTypes
	for rt, g := range map[string]string{"token": "implicit", "code": "authorization_code", "device_code": "device_code"} {
		if responseType == rt && !contains(grants, g) {
			s.pyError(w, fmt.Sprintf("The %s grant type is not allowed for this tenant. Allowable grant types: %s",
				g, pyList(grants)))
			return
		}
	}
	if responseType == "device_code" {
		s.pyError(w, "minitapis: approve device codes at /v3/oauth2/device.")
		return
	}
	username := s.cfg.AuthorizeUser
	if u := r.Form.Get("username"); u != "" {
		if !s.checkPassword(u, r.Form.Get("password")) {
			s.writeLogin(w, r, http.StatusBadRequest, "Invalid username/password combination.")
			return
		}
		username = u
	}
	if username == "" {
		s.writeLogin(w, r, http.StatusOK, "")
		return
	}
	if r.Method == http.MethodPost && r.PostForm.Get("approve") == "" {
		s.writeLogin(w, r, http.StatusOK, fmt.Sprintf("To proceed with authorization application %s, "+
			"you must approve the request.", client.DisplayName))
		return
	}
	// handle_response_type: redirect URLs are built by plain string
	// concatenation, and a missing state becomes "None".
	switch responseType {
	case "code":
		ac := &authzCode{code: randString(40, alnum), clientID: clientID, clientKey: client.ClientKey,
			username: username, nonce: nonce, expiry: s.now().Add(s.cfg.AuthorizationCodeTTL)}
		s.mu.Lock()
		s.authzCodes[ac.code] = ac
		s.mu.Unlock()
		http.Redirect(w, r, client.CallbackURL+"?code="+ac.code+"&state="+pyStr(state), http.StatusFound)
	case "token":
		tc := s.TenantConfig()
		res, err := s.mintTokens(s.issuerFor(r), username, map[string]any{"tapis/client_id": clientID, "tapis/grant_type": "implicit"},
			tc.DefaultAccessTokenTTL, false, 0)
		if err != nil {
			s.pyError(w, "Failed to generate access token.")
			return
		}
		at := res["access_token"].(map[string]any)
		http.Redirect(w, r, fmt.Sprintf("%s?access_token=%s&state=%s&expires_in=%d&token_type=Bearer",
			client.CallbackURL, at["access_token"], pyStr(state), at["expires_in"]), http.StatusFound)
	}
}

func (s *Server) writeLogin(w http.ResponseWriter, r *http.Request, code int, errMsg string) {
	hidden := map[string]string{}
	for _, k := range []string{"client_id", "redirect_uri", "response_type", "state", "nonce"} {
		if v := r.Form.Get(k); v != "" {
			hidden[k] = v
		}
	}
	writePage(w, code, htmlPage{Title: "Authorize", Error: errMsg, Form: true, Hidden: hidden})
}

// takeAuthzCode is AuthorizationCode.validate_and_consume_code.
func (s *Server) takeAuthzCode(code, clientID, clientKey string) (*authzCode, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ac, ok := s.authzCodes[code]
	if !ok || ac.clientID != clientID || ac.clientKey != clientKey {
		return nil, "authorization code not valid."
	}
	if s.now().After(ac.expiry.Add(codeFudge)) {
		return nil, "authorization code has expired."
	}
	delete(s.authzCodes, code)
	return ac, ""
}

// ---------------------------------------------------------------------------
// POST /v3/oauth2/tokens and /v3/oauth2/tokens/oidc
// ---------------------------------------------------------------------------

// grantData is Token.get_derived_values.
type grantData struct {
	GrantType    string `json:"grant_type"`
	Username     string `json:"username"`
	Password     string `json:"password"`
	RedirectURI  string `json:"redirect_uri"`
	Code         string `json:"code"`
	ClientID     string `json:"client_id"`
	ClientKey    string `json:"client_key"`
	ClientSecret string `json:"client_secret"`
	DeviceCode   string `json:"device_code"`
	RefreshToken string `json:"refresh_token"`
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// handleTokens is _handle_tokens_request. With oidc set it is the
// /v3/oauth2/tokens/oidc variant, which answers with a bare JSON object.
func (s *Server) handleTokens(oidc bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var d grantData
		ct := r.Header.Get("Content-Type")
		switch {
		case ct == "":
			// request.content_type is None and .startswith raises.
			s.pyUnrecognized(w, "AttributeError", "'NoneType' object has no attribute 'startswith'")
			return
		case strings.HasPrefix(ct, "application/x-www-form-urlencoded"):
			if err := r.ParseForm(); err != nil {
				s.pyError(w, "Invalid POST data: "+err.Error()+".")
				return
			}
			// TokenRequestBody: note that it has no device_code field, so the
			// device_code grant only works with a JSON body.
			f := r.PostForm
			d = grantData{GrantType: f.Get("grant_type"), Username: f.Get("username"),
				Password: f.Get("password"), RedirectURI: f.Get("redirect_uri"), Code: f.Get("code"),
				RefreshToken: f.Get("refresh_token"), ClientID: f.Get("client_id"),
				ClientKey: f.Get("client_key")}
			if d.ClientKey == "" {
				d.ClientKey = f.Get("client_secret")
			}
		default:
			// OpenAPI validation. /tokens/oidc is not in the spec, so no
			// JSON request to it can validate.
			if oidc {
				s.pyError(w, fmt.Sprintf("Invalid POST data: [PathNotFound(url='%s')].", requestURL(r)))
				return
			}
			mt, _, _ := mime.ParseMediaType(ct)
			if mt != "application/json" {
				s.pyError(w, fmt.Sprintf("Invalid POST data: [MediaTypeNotFound(mimetype='%s', "+
					"availableMimetypes=['application/json', 'application/x-www-form-urlencoded'])].", mt))
				return
			}
			body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			if err := json.Unmarshal(body, &d); err != nil {
				s.pyError(w, "Invalid POST data: "+err.Error()+".")
				return
			}
			if d.ClientKey == "" {
				d.ClientKey = d.ClientSecret
			}
		}
		s.grant(w, r, d, oidc)
	}
}

func (s *Server) grant(w http.ResponseWriter, r *http.Request, d grantData, oidc bool) {
	gt := d.GrantType
	if gt == "" {
		s.pyError(w, "Missing the required grant_type parameter.")
		return
	}
	tc := s.TenantConfig()
	if !contains(tc.AllowableGrantTypes, gt) {
		s.pyError(w, fmt.Sprintf("Invalid grant_type (%s); this grant type is not allowed for this "+
			"tenant. Allowable grant types: %s", gt, pyList(tc.AllowableGrantTypes)))
		return
	}
	// HTTP Basic credentials, when present, replace the body's entirely.
	clientID, clientKey := d.ClientID, d.ClientKey
	if u, p, ok := r.BasicAuth(); ok {
		clientID, clientKey = u, p
	}

	var dc *deviceCode
	if gt == "device_code" {
		// The body's client_id always wins, and the key comes from the code.
		clientID = d.ClientID
		if clientID == "" {
			s.pyError(w, "Required client_id parameter missing.")
			return
		}
		if d.DeviceCode == "" {
			s.pyError(w, "Required device_code parameter missing.")
			return
		}
		var msg string
		if dc, msg = s.takeDeviceCode(d.DeviceCode, clientID); msg != "" {
			s.pyError(w, msg)
			return
		}
		clientKey = dc.clientKey
	}

	var client *oauthClient
	if !(clientID == "" && clientKey == "" && gt == "password") {
		if client = s.lookupClient(clientID, clientKey); client == nil {
			s.pyError(w, fmt.Sprintf("Invalid client credentials: %s, %s. session: <SecureCookieSession {}>",
				pyStr(clientID), pyStr(clientKey)))
			return
		}
	}

	var username, nonce string
	var oldClaims map[string]any
	accessTTL := tc.DefaultAccessTokenTTL
	hasNonce := false // whether the source's passthrough_nonce local is bound
	switch gt {
	case "password":
		if d.Username == "" || d.Password == "" {
			s.pyError(w, "Missing required payload data; username and password are required for "+
				"the password grant type.")
			return
		}
		if !s.checkPassword(d.Username, d.Password) {
			s.pyError(w, "Invalid username/password combination.")
			return
		}
		username = d.Username
	case "authorization_code":
		if d.RedirectURI == "" {
			s.pyError(w, "Required redirect_uri parameter missing.")
			return
		}
		if d.RedirectURI != client.CallbackURL {
			s.pyError(w, "Invalid redirect_uri parameter: does not match callback URL registered with client.")
			return
		}
		if d.Code == "" {
			s.pyError(w, "Required authorization_code parameter missing.")
			return
		}
		ac, msg := s.takeAuthzCode(d.Code, clientID, clientKey)
		if msg != "" {
			s.pyError(w, msg)
			return
		}
		username, nonce, hasNonce = ac.username, ac.nonce, true
	case "device_code":
		username, accessTTL, hasNonce = dc.username, min(dc.accessTokenTTL, tc.MaxAccessTokenTTL), true
	case "refresh_token":
		if d.RefreshToken == "" {
			s.pyError(w, "Required refresh_token parameter missing.")
			return
		}
		claims, msg := s.pyValidateToken(d.RefreshToken)
		if jti, _ := claims["jti"].(string); msg == "" && s.isRevoked(jti) {
			msg = "revoked"
		}
		if msg != "" {
			s.pyError(w, "Invalid refresh_token.")
			return
		}
		if tt := claims["tapis/token_type"]; tt != "refresh" {
			s.pyError(w, fmt.Sprintf("Invalid token type. The refresh_token grant type required a token of type "+
				"refresh. Instead a token of type %s was passed.", pyAny(tt)))
			return
		}
		at, _ := claims["tapis/access_token"].(map[string]any)
		if len(at) == 0 {
			s.pyError(w, "Invalid refresh_token format; this token was missing the access_token claim.")
			return
		}
		if cid, _ := at["tapis/client_id"].(string); cid != clientID {
			s.pyError(w, fmt.Sprintf("client_id from header (%s) does not match the client_id in the token "+
				"claim (%s).", pyStr(clientID), pyAny(at["tapis/client_id"])))
			return
		}
		username, _ = at["tapis/username"].(string)
		oldClaims = at
	default:
		s.pyError(w, "Invalid grant_type")
		return
	}

	if oidc && !hasNonce {
		// The OIDC branch logs passthrough_nonce, which only the
		// authorization_code and device_code branches assign (Python 3.8).
		s.pyUnrecognized(w, "UnboundLocalError", "local variable 'passthrough_nonce' referenced before assignment")
		return
	}

	var cidClaim any
	if clientID != "" {
		cidClaim = clientID
	}
	extra := map[string]any{"tapis/client_id": cidClaim, "tapis/grant_type": gt}
	if oidc {
		if clientID != "" {
			extra["aud"] = clientID
		}
		extra["iat"] = s.now().Unix()
		extra["extravar"] = username
		extra["email"] = username
		if gt == "authorization_code" && nonce != "" {
			extra["nonce"] = nonce
		} else {
			extra["nonce"] = ""
		}
	}
	withRefresh := clientID != "" && clientKey != ""
	if gt == "authorization_code" || (gt == "refresh_token" && truthy(oldClaims["tapis/redirect_uri"])) {
		extra["tapis/redirect_uri"] = client.CallbackURL
	}
	if withRefresh {
		count := 0
		if gt == "refresh_token" {
			n, _ := oldClaims["tapis/refresh_count"].(float64)
			count = int(n) + 1
		}
		extra["tapis/refresh_count"] = count
	}
	result, err := s.mintTokens(s.issuerFor(r), username, extra, accessTTL, withRefresh, tc.DefaultRefreshTokenTTL)
	if err != nil {
		s.pyError(w, "Failure to generate an access token; please try again later.")
		return
	}
	s.log.Info("token issued", "user", username, "grant_type", gt, "client_id", clientID, "oidc", oidc)
	at := result["access_token"].(map[string]any)
	if oidc {
		writePyJSON(w, http.StatusOK, map[string]any{
			"access_token": at["access_token"],
			"expires_in":   at["expires_in"],
			"token_type":   "Bearer",
			"id_token":     at["id_token"],
		})
		return
	}
	// The spec says 201; utils.ok returns 200.
	s.writePython(w, http.StatusOK, "success", "Token created successfully.", result)
}

// pyAny renders a decoded JSON value like Python's f"{x}".
func pyAny(v any) string {
	switch t := v.(type) {
	case nil:
		return "None"
	case string:
		return t
	case bool:
		if t {
			return "True"
		}
		return "False"
	default:
		return fmt.Sprint(t)
	}
}

func truthy(v any) bool {
	switch t := v.(type) {
	case nil:
		return false
	case string:
		return t != ""
	case bool:
		return t
	case float64:
		return t != 0
	}
	return true
}

// ---------------------------------------------------------------------------
// POST /v3/oauth2/tokens/revoke
// ---------------------------------------------------------------------------

// handleRevoke is RevokeTokensResource. Anyone holding a token may revoke
// it; no other authentication is needed.
func (s *Server) handleRevoke(w http.ResponseWriter, r *http.Request) {
	mt, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var m map[string]any
	if mt != "application/json" || json.Unmarshal(body, &m) != nil || m == nil {
		// authn: request.get_json().get('token') fails.
		s.pyError(w, "Unable to parse message payload; is it JSON?")
		return
	}
	raw, ok := m["token"]
	if !ok {
		s.pyUnrecognized(w, "AttributeError", "'Model' object has no attribute 'token'")
		return
	}
	tok, ok := raw.(string)
	if !ok {
		s.pyError(w, fmt.Sprintf(`Invalid POST data: [ValidationError("%s is not of type 'string'")].`, pyAny(raw)))
		return
	}
	if tok == "" {
		// NoTokenError escapes the controller's except clause.
		s.pyError(w, "No Tapis access token found in the request.")
		return
	}
	claims, msg := s.pyValidateToken(tok)
	if msg != "" {
		s.pyError(w, fmt.Sprintf("Invalid POST data; could not validate the token: debug data: %s.", msg))
		return
	}
	jti, _ := claims["jti"].(string)
	s.mu.Lock()
	s.revoked[jti] = true
	s.mu.Unlock()
	s.log.Info("token revoked", "jti", jti, "token_type", claims["tapis/token_type"])
	s.writePython(w, http.StatusOK, "success", fmt.Sprintf("Token %s has been revoked.", jti), "")
}
