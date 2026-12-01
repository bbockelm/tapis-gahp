// Package testenv starts a minitapis tenant for tests: user alice
// (password "secret"), a Slurm exec system "hpc", and the htcondor-runner
// app (version 1.0) built from deploy/app.
package testenv

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/bbockelm/tapis-gahp/minitapis"
)

// Tenant is a running minitapis.
type Tenant struct {
	*minitapis.Server
	URL string
}

// ModuleRoot is the tapis-gahp source tree.
func ModuleRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}

// New starts a tenant. cfg.Users defaults to alice/secret and cfg.DataDir
// to a test temporary directory.
func New(t testing.TB, cfg minitapis.Config) *Tenant {
	t.Helper()
	if cfg.DataDir == "" {
		cfg.DataDir = t.TempDir()
	}
	if cfg.Users == nil {
		cfg.Users = map[string]string{"alice": "secret"}
	}
	mt, err := minitapis.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mt.Close)
	ts := httptest.NewServer(mt)
	t.Cleanup(ts.Close)

	if err := mt.CreateSystemJSON("alice", []byte(`{"id":"hpc","systemType":"LINUX","host":"hpc",
		"defaultAuthnMethod":"PKI_KEYS","rootDir":"/home/alice","canExec":true,"jobWorkingDir":"work",
		"jobRuntimes":[{"runtimeType":"ZIP"}],"canRunBatch":true,"batchScheduler":"SLURM",
		"batchLogicalQueues":[{"name":"normal","hpcQueueName":"normal"}],"batchDefaultLogicalQueue":"normal"}`)); err != nil {
		t.Fatal(err)
	}
	// The real app entry point from deploy/app.
	script, err := os.ReadFile(filepath.Join(ModuleRoot(), "deploy", "app", "tapisjob_app.sh"))
	if err != nil {
		t.Fatal(err)
	}
	zip, err := minitapis.BuildZip(map[string]string{"tapisjob_app.sh": string(script)})
	if err != nil {
		t.Fatal(err)
	}
	if err := mt.PutFile("hpc", "apps/runner.zip", zip, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mt.CreateAppJSON("alice", []byte(`{"id":"htcondor-runner","version":"1.0","runtime":"ZIP",
		"jobType":"BATCH","containerImage":"tapis://hpc/apps/runner.zip","jobAttributes":{"execSystemId":"hpc"}}`)); err != nil {
		t.Fatal(err)
	}
	return &Tenant{Server: mt, URL: ts.URL}
}
