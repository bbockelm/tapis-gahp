// Command annex-bundle builds the Stampede3 Annex site app bundle,
// tapis-annex.zip, and its tapis-annex.zip.sha256, for the HTCondor API
// server:
//
//	go run ./cmd/annex-bundle -o dist -version v1.2.3 -revision abc1234
package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/bbockelm/tapis-gahp/siteapp"
)

func main() {
	out := flag.String("o", "dist", "directory to write "+siteapp.Name+" and its .sha256 to")
	root := flag.String("root", ".", "the tapis-gahp source tree")
	version := flag.String("version", "", "version recorded in app.yaml")
	revision := flag.String("revision", "", "revision recorded in app.yaml")
	flag.Parse()
	if err := run(*out, *root, *version, *revision); err != nil {
		fmt.Fprintln(os.Stderr, "annex-bundle:", err)
		os.Exit(1)
	}
}

func run(out, root, version, revision string) error {
	var b bytes.Buffer
	if err := siteapp.Write(&b, root, version, revision); err != nil {
		return err
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	zipPath := filepath.Join(out, siteapp.Name)
	if err := os.WriteFile(zipPath, b.Bytes(), 0o644); err != nil {
		return err
	}
	sidecar := siteapp.Sidecar(b.Bytes(), siteapp.Name)
	if err := os.WriteFile(zipPath+".sha256", []byte(sidecar), 0o644); err != nil {
		return err
	}
	fmt.Print(zipPath, "\n", sidecar)
	return nil
}
