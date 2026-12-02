// Package testenv starts a minitapis tenant for tests: user alice
// (password "secret"), a Slurm exec system "hpc", and the htcondor-runner
// app (version 1.0) from internal/runnerapp.
package testenv

import (
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/bbockelm/tapis-gahp/internal/runnerapp"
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
	mt.SetIssuer(ts.URL + "/v3/tokens")
	t.Cleanup(ts.Close)

	if err := mt.CreateSystemJSON("alice", []byte(`{"id":"hpc","systemType":"LINUX","host":"hpc",
		"defaultAuthnMethod":"PKI_KEYS","rootDir":"/home/alice","canExec":true,"jobWorkingDir":"work",
		"jobRuntimes":[{"runtimeType":"ZIP"}],"canRunBatch":true,"batchScheduler":"SLURM",
		"batchLogicalQueues":[{"name":"normal","hpcQueueName":"normal"}],"batchDefaultLogicalQueue":"normal"}`)); err != nil {
		t.Fatal(err)
	}
	// The real app archive, as htcondor-tapis setup registers it.
	if err := mt.PutFile("hpc", "apps/runner.tgz", runnerapp.Archive(), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mt.CreateAppJSON("alice", []byte(`{"id":"htcondor-runner","version":"1.0","runtime":"ZIP",
		"jobType":"BATCH","containerImage":"tapis://hpc/apps/runner.tgz","jobAttributes":{"execSystemId":"hpc"}}`)); err != nil {
		t.Fatal(err)
	}
	return &Tenant{Server: mt, URL: ts.URL}
}
