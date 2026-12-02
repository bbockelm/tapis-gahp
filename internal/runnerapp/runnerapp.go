// Package runnerapp is the Tapis app tapis_gahp runs every job with: a ZIP
// app whose archive holds tapisjob_app.sh, which runs the wrapper script
// the GAHP uploads into the job directory.
package runnerapp

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	_ "embed"
	"time"
)

//go:embed tapisjob_app.sh
var script []byte

// Version is the app version registered with Tapis. Bump it when the
// script changes, so a registration does not reuse a stale archive.
const Version = "1.0"

// Archive returns the app archive (tar.gz with tapisjob_app.sh). It is the
// same bytes on every build.
func Archive() []byte {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	gz.ModTime = time.Unix(0, 0)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "tapisjob_app.sh", Mode: 0o755, Size: int64(len(script)), ModTime: time.Unix(0, 0), Typeflag: tar.TypeReg})
	_, _ = tw.Write(script)
	_ = tw.Close()
	_ = gz.Close()
	return buf.Bytes()
}

// Definition is the Tapis app definition for id on system, with the
// archive at archivePath (a Files path on system).
func Definition(id, system, archivePath string) map[string]any {
	return map[string]any{
		"id":               id,
		"version":          Version,
		"description":      "Runs HTCondor jobs submitted through tapis_gahp",
		"runtime":          "ZIP",
		"jobType":          "BATCH",
		"strictFileInputs": false,
		"containerImage":   "tapis://" + system + "/" + archivePath,
		"jobAttributes": map[string]any{
			"execSystemId": system,
			"parameterSet": map[string]any{"archiveFilter": map[string]any{"includeLaunchFiles": false}},
		},
	}
}
