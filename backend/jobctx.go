package backend

import (
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/bbockelm/golang-gahp/blah"

	"github.com/bbockelm/tapis-gahp/tapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
)

// jobContext is how a job reaches Tapis: its tenant and its credential.
// The zero value is the GAHP's own tenant and credential.
//
// A GAHP serves every job of one user on one schedd, which in a GlideinWMS
// factory spans many frontends, each with its own tenant and credential.
// The context is part of the job id, so status and cancel find the job's
// tenant and credential after a restart with no local record.
type jobContext struct {
	BaseURL      string `json:"base,omitempty"`  // tenant; "" for the GAHP's
	TokenFile    string `json:"file,omitempty"`  // absolute path of a credential bundle or access token
	CreddService string `json:"credd,omitempty"` // credential in the credd (with CreddHandle)
	CreddHandle  string `json:"handle,omitempty"`
}

func (jc jobContext) isDefault() bool { return jc == jobContext{} }

// encode is the context as a query string, keys sorted.
func (jc jobContext) encode() string {
	v := url.Values{}
	if jc.BaseURL != "" {
		v.Set("base", jc.BaseURL)
	}
	if jc.TokenFile != "" {
		v.Set("file", jc.TokenFile)
	}
	if jc.CreddService != "" {
		v.Set("credd", jc.CreddService)
	}
	if jc.CreddHandle != "" {
		v.Set("handle", jc.CreddHandle)
	}
	return v.Encode()
}

func (jc jobContext) validate() error {
	if jc.TokenFile != "" && !filepath.IsAbs(jc.TokenFile) {
		return fmt.Errorf("TapisTokenFile must be an absolute path, got %q", jc.TokenFile)
	}
	if jc.TokenFile != "" && (jc.CreddService != "" || jc.CreddHandle != "") {
		return fmt.Errorf("a job's credential is a file or in the credd, not both")
	}
	if jc.BaseURL != "" {
		u, err := url.Parse(jc.BaseURL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			return fmt.Errorf("TapisBaseUrl %q is not an http(s) URL", jc.BaseURL)
		}
	}
	return nil
}

// JobID formats a blahp job id: tapis/<uuid>, followed by ?<context> for a
// job that does not use the GAHP's own tenant and credential.
func JobID(uuid string) string { return LRMS + "/" + uuid }

func jobIDWith(uuid string, jc jobContext) string {
	if jc.isDefault() {
		return JobID(uuid)
	}
	return JobID(uuid) + "?" + jc.encode()
}

// stagingPrefix starts the provisional id of a job whose inputs were still
// uploading when its submit returned: tapis/staging/<submit-key hash>,
// with the same context query as a Tapis job's id.
const stagingPrefix = "staging/"

func stagingIDWith(hash string, jc jobContext) string {
	return jobIDWith(stagingPrefix+hash, jc)
}

var hashRE = regexp.MustCompile(`^[0-9a-f]{40}$`)

// ParseJobID extracts the Tapis uuid from a blahp job id. It refuses a
// provisional id, which names no Tapis job.
func ParseJobID(id string) (string, error) {
	uuid, _, err := parseJobID(id)
	return uuid, err
}

func parseJobID(id string) (string, jobContext, error) {
	ref, err := parseAnyID(id)
	if err == nil && ref.uuid == "" {
		err = blah.Errorf(2, "Malformed jobId %s or out of memory", id)
	}
	return ref.uuid, ref.jc, err
}

// jobRef is a parsed job id: a Tapis job's uuid, or the submit-key hash of
// a provisional id.
type jobRef struct {
	uuid, hash string
	jc         jobContext
}

func parseAnyID(id string) (jobRef, error) {
	bad := blah.Errorf(2, "Malformed jobId %s or out of memory", id)
	lrms, rest, ok := strings.Cut(id, "/")
	if !ok || lrms != LRMS {
		return jobRef{}, bad
	}
	name, query, _ := strings.Cut(rest, "?")
	var ref jobRef
	if h, ok := strings.CutPrefix(name, stagingPrefix); ok {
		if !hashRE.MatchString(h) {
			return jobRef{}, bad
		}
		ref.hash = h
	} else if uuidRE.MatchString(name) {
		ref.uuid = name
	} else {
		return jobRef{}, bad
	}
	v, err := url.ParseQuery(query)
	if err != nil {
		return jobRef{}, bad
	}
	ref.jc = jobContext{BaseURL: v.Get("base"), TokenFile: v.Get("file"), CreddService: v.Get("credd"), CreddHandle: v.Get("handle")}
	if err := ref.jc.validate(); err != nil {
		return jobRef{}, bad
	}
	return ref, nil
}

// allowedBase checks a tenant URL a job names. With AllowedBaseURLs set,
// it must be one of them; otherwise it must be https, or http to a
// loopback address. The GAHP's own tenant is always allowed.
func (b *Backend) allowedBase(base string) error {
	if strings.TrimRight(base, "/") == strings.TrimRight(b.def.BaseURL, "/") {
		return nil
	}
	if len(b.cfg.AllowedBaseURLs) > 0 {
		for _, a := range b.cfg.AllowedBaseURLs {
			if strings.TrimRight(a, "/") == strings.TrimRight(base, "/") {
				return nil
			}
		}
		return fmt.Errorf("TapisBaseUrl %s is not one of TAPIS_GAHP_ALLOWED_BASE_URLS", base)
	}
	u, err := url.Parse(base)
	if err != nil {
		return fmt.Errorf("TapisBaseUrl %q: %w", base, err)
	}
	if u.Scheme == "https" {
		return nil
	}
	if h := u.Hostname(); h == "localhost" || net.ParseIP(h).IsLoopback() {
		return nil
	}
	return fmt.Errorf("TapisBaseUrl %s is not https (list it in TAPIS_GAHP_ALLOWED_BASE_URLS to allow it)", base)
}

// withContext returns a view of the backend for jc. Clients are cached by
// context, so jobs sharing a credential share its token refreshes.
func (b *Backend) withContext(jc jobContext) (*Backend, error) {
	if err := jc.validate(); err != nil {
		return nil, err
	}
	if jc.isDefault() {
		return &Backend{core: b.core, c: b.def}, nil
	}
	k := jc.encode()
	b.credMu.Lock()
	defer b.credMu.Unlock()
	if c, ok := b.clients[k]; ok {
		return &Backend{core: b.core, c: c}, nil
	}
	base := jc.BaseURL
	if base != "" {
		if err := b.allowedBase(base); err != nil {
			return nil, err
		}
	}
	var src tapis.TokenSource
	switch {
	case jc.TokenFile != "":
		s, bundleBase, err := tapiscred.SourceForFile(jc.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("TapisTokenFile: %w", err)
		}
		if base == "" {
			base = bundleBase
		}
		if base == "" {
			base = b.def.BaseURL
		}
		if ts, ok := s.(*tapiscred.Source); ok {
			ts.BaseURL = base // refuse a bundle for another tenant
		} else {
			// A bare access token says nothing of its tenant but its
			// issuer: send it only to the tenant that issued it.
			s = &tapis.TenantBound{TokenSource: s, BaseURL: base}
		}
		src = s
	case jc.CreddService != "" || jc.CreddHandle != "":
		if b.cfg.CreddSource == nil {
			return nil, fmt.Errorf("credentials in the credd need the HTCondor configuration")
		}
		if base == "" {
			base = b.def.BaseURL
		}
		src = b.cfg.CreddSource(jc.CreddService, jc.CreddHandle, base)
	default:
		// A tenant with the GAHP's credential: only if it is the same
		// tenant, or the credential would be sent somewhere else.
		if strings.TrimRight(base, "/") != strings.TrimRight(b.def.BaseURL, "/") {
			return nil, fmt.Errorf("TapisBaseUrl %s needs a credential for that tenant: set TapisTokenFile or TapisCreddHandle", base)
		}
		src = b.def.Tokens
	}
	if base == "" {
		base = b.def.BaseURL
	}
	c := tapis.New(base, src)
	if base == b.def.BaseURL {
		c.HTTP = b.def.HTTP // the default tenant's limiter, if any
	} else {
		c.HTTP = b.httpFor(base, c.HTTP)
	}
	b.clients[k] = c
	return &Backend{core: b.core, c: c}, nil
}
