package setup

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/bbockelm/tapis-gahp/tapiscred"
)

// Record is what setup made for a user, kept in ~/.tapis/setup.json. The
// GAHP, which runs as the job owner, uses it as the default system and app
// of jobs that name none; verify and test check it by default.
type Record struct {
	BaseURL    string `json:"base_url"`
	System     string `json:"system"`
	App        string `json:"app"`
	AppVersion string `json:"app_version"`
}

// RecordPath is ~/.tapis/setup.json of the current user.
func RecordPath() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".tapis", "setup.json")
}

// LoadRecord reads a record; ok is false when there is none.
func LoadRecord(p string) (*Record, bool) {
	if p == "" {
		return nil, false
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return nil, false
	}
	var r Record
	if json.Unmarshal(b, &r) != nil || r.System == "" {
		return nil, false
	}
	return &r, true
}

// For reports whether the record is for the tenant at baseURL.
func (r *Record) For(baseURL string) bool {
	return r != nil && strings.TrimRight(r.BaseURL, "/") == strings.TrimRight(baseURL, "/")
}

// SaveRecord writes a record.
func SaveRecord(p string, r Record) error {
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return tapiscred.WriteFileAtomic(p, append(b, '\n'), 0o644)
}

// Expand fills the {tapis_user} template in a system or app id.
func Expand(id, tapisUser string) string {
	return strings.ReplaceAll(id, "{tapis_user}", tapisUser)
}
