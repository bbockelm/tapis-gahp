package minitapis

import (
	"archive/zip"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Seed is the seed-config document loaded at startup (JSON or YAML).
//
//	tenant: dev                       # optional; default "dev"
//	users: {alice: secret}            # username -> password
//	systems: [ <ReqPostSystem>, ... ] # "owner" defaults to the first user
//	apps:    [ <ReqPostApp>, ... ]    # "owner" defaults to the first user
//	files:   [ <SeedFile>, ... ]      # files written after systems exist
//	clients: [ <SeedClient>, ... ]    # OAuth2 clients; "owner" defaults to the first user
//	tenantConfig: <SeedTenantConfig>  # authenticator TenantConfig overrides
type Seed struct {
	Tenant       string            `json:"tenant"`
	Users        map[string]string `json:"users"`
	Systems      []json.RawMessage `json:"systems"`
	Apps         []json.RawMessage `json:"apps"`
	Files        []SeedFile        `json:"files"`
	Clients      []SeedClient      `json:"clients"`
	TenantConfig *SeedTenantConfig `json:"tenantConfig"`
}

// SeedClient registers an OAuth2 client, as POST /v3/oauth2/clients does.
// Fields left out are generated or defaulted the same way.
type SeedClient struct {
	ClientID    string  `json:"client_id"`
	ClientKey   string  `json:"client_key"`
	Owner       string  `json:"owner"`
	CallbackURL *string `json:"callback_url"`
	DisplayName string  `json:"display_name"`
	Description *string `json:"description"`
}

// SeedTenantConfig overrides fields of the authenticator's TenantConfig.
// Field names and units (seconds) are the authenticator's; absent fields
// keep their Config values.
type SeedTenantConfig struct {
	AllowableGrantTypes    []string `json:"allowable_grant_types"`
	DefaultAccessTokenTTL  int64    `json:"default_access_token_ttl"`
	DefaultRefreshTokenTTL int64    `json:"default_refresh_token_ttl"`
	MaxAccessTokenTTL      int64    `json:"max_access_token_ttl"`
	MaxRefreshTokenTTL     int64    `json:"max_refresh_token_ttl"`
}

// SeedFile places a file on a system. Exactly one content source is used:
// Content (text), ContentBase64, FromFile (a path on the machine running
// minitapis), or Zip (entry name -> text; builds a .zip archive, entries
// ending in ".sh" get mode 0755).
type SeedFile struct {
	System        string            `json:"system"`
	Path          string            `json:"path"`
	Content       *string           `json:"content"`
	ContentBase64 string            `json:"contentBase64"`
	FromFile      string            `json:"fromFile"`
	Zip           map[string]string `json:"zip"`
	Mode          string            `json:"mode"` // octal, e.g. "0755"
}

// ParseSeed parses a seed document. JSON is detected by a leading "{";
// anything else is parsed as YAML.
func ParseSeed(data []byte) (*Seed, error) {
	trimmed := bytes.TrimSpace(data)
	var raw []byte
	if len(trimmed) > 0 && trimmed[0] == '{' {
		raw = trimmed
	} else {
		v, err := parseYAML(string(data))
		if err != nil {
			return nil, err
		}
		raw, err = json.Marshal(v)
		if err != nil {
			return nil, err
		}
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var s Seed
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("seed config: %w", err)
	}
	return &s, nil
}

// LoadSeedFile reads and parses a seed config file.
func LoadSeedFile(path string) (*Seed, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseSeed(data)
}

// ApplySeed adds the seed's users, tenant config, clients, systems, apps
// and files. The seed's tenant is not applied here; set Config.TenantID
// before New.
func (s *Server) ApplySeed(seed *Seed) error {
	for _, u := range sortedKeys(seed.Users) {
		s.AddUser(u, seed.Users[u])
	}
	defOwner := "admin"
	if users := sortedKeys(seed.Users); len(users) > 0 {
		defOwner = users[0]
	}
	if tc := seed.TenantConfig; tc != nil {
		s.SetTenantConfig(TenantConfig{
			AllowableGrantTypes:    tc.AllowableGrantTypes,
			DefaultAccessTokenTTL:  time.Duration(tc.DefaultAccessTokenTTL) * time.Second,
			DefaultRefreshTokenTTL: time.Duration(tc.DefaultRefreshTokenTTL) * time.Second,
			MaxAccessTokenTTL:      time.Duration(tc.MaxAccessTokenTTL) * time.Second,
			MaxRefreshTokenTTL:     time.Duration(tc.MaxRefreshTokenTTL) * time.Second,
		})
	}
	for i, c := range seed.Clients {
		spec := clientSpec{CallbackURL: c.CallbackURL, Description: c.Description}
		if c.ClientID != "" {
			spec.ClientID = &c.ClientID
		}
		if c.ClientKey != "" {
			spec.ClientKey = &c.ClientKey
		}
		if c.DisplayName != "" {
			spec.DisplayName = &c.DisplayName
		}
		owner := c.Owner
		if owner == "" {
			owner = defOwner
		}
		if _, msg := s.createClient(owner, spec); msg != "" {
			return fmt.Errorf("seed clients[%d]: %s", i, msg)
		}
	}
	ownerOf := func(raw json.RawMessage) string {
		var o struct {
			Owner string `json:"owner"`
		}
		_ = json.Unmarshal(raw, &o)
		if o.Owner != "" && o.Owner != "${apiUserId}" {
			return o.Owner
		}
		return defOwner
	}
	for i, raw := range seed.Systems {
		if err := s.CreateSystemJSON(ownerOf(raw), raw); err != nil {
			return fmt.Errorf("seed systems[%d]: %w", i, err)
		}
	}
	for i, raw := range seed.Apps {
		if err := s.CreateAppJSON(ownerOf(raw), raw); err != nil {
			return fmt.Errorf("seed apps[%d]: %w", i, err)
		}
	}
	for i, f := range seed.Files {
		data, err := f.data()
		if err != nil {
			return fmt.Errorf("seed files[%d]: %w", i, err)
		}
		mode := fs.FileMode(0o644)
		if f.Mode != "" {
			m, err := strconv.ParseUint(f.Mode, 8, 32)
			if err != nil {
				return fmt.Errorf("seed files[%d]: bad mode %q", i, f.Mode)
			}
			mode = fs.FileMode(m)
		}
		if err := s.PutFile(f.System, f.Path, data, mode); err != nil {
			return fmt.Errorf("seed files[%d]: %w", i, err)
		}
	}
	return nil
}

func (f SeedFile) data() ([]byte, error) {
	switch {
	case f.Content != nil:
		return []byte(*f.Content), nil
	case f.ContentBase64 != "":
		return base64.StdEncoding.DecodeString(f.ContentBase64)
	case f.FromFile != "":
		return os.ReadFile(filepath.Clean(f.FromFile))
	case f.Zip != nil:
		return BuildZip(f.Zip)
	}
	return nil, fmt.Errorf("file %s on %s has no content", f.Path, f.System)
}

// BuildZip creates a zip archive from name -> content. Entries whose name
// ends in ".sh" are marked executable (0755), others 0644.
func BuildZip(entries map[string]string) ([]byte, error) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	names := make([]string, 0, len(entries))
	for n := range entries {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		hdr := &zip.FileHeader{Name: n, Method: zip.Deflate}
		mode := fs.FileMode(0o644)
		if strings.HasSuffix(n, ".sh") {
			mode = 0o755
		}
		hdr.SetMode(mode)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			return nil, err
		}
		if _, err := w.Write([]byte(entries[n])); err != nil {
			return nil, err
		}
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
