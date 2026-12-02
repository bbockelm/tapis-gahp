package runnerapp

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"io"
	"testing"
)

func TestArchive(t *testing.T) {
	a, b := Archive(), Archive()
	if !bytes.Equal(a, b) {
		t.Fatal("the archive differs between calls")
	}
	gz, err := gzip.NewReader(bytes.NewReader(a))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	h, err := tr.Next()
	if err != nil || h.Name != "tapisjob_app.sh" || h.Mode&0o111 == 0 {
		t.Fatalf("entry %+v %v", h, err)
	}
	body, _ := io.ReadAll(tr)
	if !bytes.Contains(body, []byte(`exec /bin/sh "$@"`)) {
		t.Fatalf("script %q", body)
	}
	if _, err := tr.Next(); err != io.EOF {
		t.Fatal("more than one entry")
	}
}
