// Package siteapp builds the Stampede3 Annex site app bundle for the
// HTCondor API server: a zip holding app.yaml and web/ (index.html,
// app.js, styles.css, and annex/glidein.sh and annex/probe.sh as
// web/glidein.sh and web/probe.sh).
//
// The zip is reproducible: the same sources give the same bytes, so its
// SHA-256 identifies the build.
package siteapp

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

// Name is the bundle's file name. The API server takes an app's id from
// it: tapis-annex.zip is served at /site/tapis-annex/.
const Name = "tapis-annex.zip"

// files maps each entry of the bundle to its source, relative to the
// repository root.
var files = map[string]string{
	"app.yaml":       "siteapp/app.yaml",
	"web/index.html": "siteapp/web/index.html",
	"web/app.js":     "siteapp/web/app.js",
	"web/styles.css": "siteapp/web/styles.css",
	"web/glidein.sh": "annex/glidein.sh",
	"web/probe.sh":   "annex/probe.sh",
}

// epoch is the time every entry carries, the earliest a zip can record.
var epoch = time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC)

// Entries are the bundle's entries, sorted.
func Entries() []string {
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// Write writes the bundle built from the repository at root. A version or
// revision, when given, is recorded in app.yaml.
func Write(w io.Writer, root, version, revision string) error {
	zw := zip.NewWriter(w)
	for _, name := range Entries() {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(files[name])))
		if err != nil {
			return err
		}
		mode := os.FileMode(0o644)
		if strings.HasSuffix(name, ".sh") {
			mode = 0o755
		}
		if name == "app.yaml" {
			s := string(data)
			if s, err = stamp(s, "version", version); err != nil {
				return err
			}
			if s, err = stamp(s, "revision", revision); err != nil {
				return err
			}
			data = []byte(s)
		}
		h := &zip.FileHeader{Name: name, Method: zip.Deflate, Modified: epoch}
		h.SetMode(mode)
		f, err := zw.CreateHeader(h)
		if err != nil {
			return err
		}
		if _, err := f.Write(data); err != nil {
			return err
		}
	}
	return zw.Close()
}

// stamp sets key: value in app.yaml, replacing the key where it stands, as
// the site app template's stamp-manifest.py does. An empty value leaves
// the file alone.
func stamp(text, key, value string) (string, error) {
	if value == "" {
		return text, nil
	}
	if strings.ContainsAny(value, "\"\n\r#:") {
		return "", fmt.Errorf("%s: refusing %q", key, value)
	}
	line := key + ": " + value
	re := regexp.MustCompile(`(?m)^` + key + `:.*$`)
	if re.MatchString(text) {
		return re.ReplaceAllLiteralString(text, line), nil
	}
	return strings.TrimRight(text, "\n") + "\n" + line + "\n", nil
}

// Sidecar is the .sha256 file for a bundle: its digest and name, as
// sha256sum writes it, which the API server verifies before serving it.
func Sidecar(bundle []byte, name string) string {
	sum := sha256.Sum256(bundle)
	return hex.EncodeToString(sum[:]) + "  " + name + "\n"
}
