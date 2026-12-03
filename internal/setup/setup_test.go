package setup_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/bbockelm/tapis-gahp/internal/runnerapp"
	"github.com/bbockelm/tapis-gahp/internal/setup"
	"github.com/bbockelm/tapis-gahp/internal/testenv"
	"github.com/bbockelm/tapis-gahp/minitapis"
	"github.com/bbockelm/tapis-gahp/tapis"
)

// A host where Tapis needs an SSH credential, with a public record that
// runs only containers (as TACC's stampede3-tapis).
func tenant(t *testing.T) (*testenv.Tenant, *tapis.Client) {
	t.Helper()
	return tenantWith(t, minitapis.Config{RequireCredentials: true})
}

func tenantWith(t *testing.T, cfg minitapis.Config) (*testenv.Tenant, *tapis.Client) {
	t.Helper()
	tn := testenv.New(t, cfg)
	if err := tn.CreateSystemJSON("admin", []byte(`{"id":"bighpc-tapis","systemType":"LINUX","host":"bighpc.example.org",
		"defaultAuthnMethod":"PKI_KEYS","rootDir":"/","canExec":true,"jobWorkingDir":"HOST_EVAL($SCRATCH)/tapis/${JobUUID}",
		"jobRuntimes":[{"runtimeType":"SINGULARITY"}],"canRunBatch":true,"batchScheduler":"SLURM",
		"batchSchedulerProfile":"tacc-apptainer",
		"batchLogicalQueues":[{"name":"skx","hpcQueueName":"skx"},{"name":"skx-dev","hpcQueueName":"skx-dev"}],
		"batchDefaultLogicalQueue":"skx"}`)); err != nil {
		t.Fatal(err)
	}
	c := tapis.New(tn.URL, nil)
	c.Tokens = &tapis.PasswordTokenSource{Client: tapis.New(tn.URL, nil), Username: "alice", Password: "secret"}
	return tn, c
}

func TestSetupFromAPublicSystem(t *testing.T) {
	tn, c := tenant(t)
	var log bytes.Buffer
	o := setup.Options{User: "alice", From: "bighpc-tapis", RootDir: "/scratch/0001/alice", Queue: "skx-dev", Log: &log}
	res, err := setup.Run(context.Background(), c, o)
	if err != nil {
		t.Fatalf("%v\n%s", err, log.String())
	}
	if res.System != "bighpc-alice" || res.App != "htcondor-runner-alice" || res.AppVersion != runnerapp.Version {
		t.Fatalf("result %+v", res)
	}
	for _, want := range []string{"created system bighpc-alice", "created an SSH credential", "Tapis can reach", "registered app htcondor-runner-alice"} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("log lacks %q:\n%s", want, log.String())
		}
	}
	var sys map[string]any
	if err := c.Call(context.Background(), http.MethodGet, "/v3/systems/bighpc-alice", nil, &sys); err != nil {
		t.Fatal(err)
	}
	queues, _ := sys["batchLogicalQueues"].([]any)
	if sys["host"] != "bighpc.example.org" || sys["defaultAuthnMethod"] != "TMS_KEYS" || sys["rootDir"] != "/scratch/0001/alice" ||
		sys["batchDefaultLogicalQueue"] != "skx-dev" || len(queues) != 2 || (sys["batchSchedulerProfile"] != nil && sys["batchSchedulerProfile"] != "") {
		t.Fatalf("system %v", sys)
	}
	// Running it again changes nothing.
	log.Reset()
	if _, err := setup.Run(context.Background(), c, o); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(log.String(), "created") || strings.Contains(log.String(), "registered") {
		t.Fatalf("a second run changed something:\n%s", log.String())
	}
	_ = tn
}

// An existing system that cannot run plain jobs is reported, not changed.
func TestSetupRefusesAnUnsuitableSystem(t *testing.T) {
	_, c := tenant(t)
	_, err := setup.Run(context.Background(), c, setup.Options{User: "alice", System: "bighpc-tapis", RootDir: "/"})
	if err == nil || !strings.Contains(err.Error(), "no ZIP job runtime") {
		t.Fatalf("got %v", err)
	}
}

// TMS keys need a TMS_KEYS system: on a PKI_KEYS one Tapis verifies the new
// keys with PKI and finds none (what happened on Stampede3).
func TestSetupExplainsAFailedCredential(t *testing.T) {
	tn, c := tenant(t)
	if err := tn.CreateSystemJSON("alice", []byte(`{"id":"pki-alice","systemType":"LINUX","host":"bighpc.example.org",
		"defaultAuthnMethod":"PKI_KEYS","rootDir":"/scratch/0001/alice","canExec":true,"jobWorkingDir":"w",
		"jobRuntimes":[{"runtimeType":"ZIP"}],"canRunBatch":true,"batchScheduler":"SLURM",
		"batchLogicalQueues":[{"name":"skx","hpcQueueName":"skx"}],"batchDefaultLogicalQueue":"skx"}`)); err != nil {
		t.Fatal(err)
	}
	_, err := setup.Run(context.Background(), c, setup.Options{User: "alice", System: "pki-alice", RootDir: "/scratch/0001/alice"})
	if err == nil || !strings.Contains(err.Error(), "defaultAuthnMethod must be TMS_KEYS") || !strings.Contains(err.Error(), "SYSAPI_CRED_VALID_FAIL") {
		t.Fatalf("got %v", err)
	}
}

func TestVerify(t *testing.T) {
	tn, c := tenant(t)
	o := setup.Options{User: "alice", System: "bighpc-alice", RootDir: "/scratch/0001/alice"}
	failed := func(cs []setup.Check) []string {
		var names []string
		for _, ch := range cs {
			if !ch.OK {
				names = append(names, ch.Name+": "+ch.Detail+" -> "+ch.Fix)
			}
		}
		return names
	}
	// Nothing set up yet: the system is missing, and verification says how
	// to make it.
	cs := setup.Verify(context.Background(), c, o)
	if len(cs) != 1 || cs[0].OK || !strings.Contains(cs[0].Fix, "htcondor-tapis setup") {
		t.Fatalf("before setup: %+v", cs)
	}
	if _, err := setup.Run(context.Background(), c, setup.Options{User: "alice", From: "bighpc-tapis", RootDir: o.RootDir}); err != nil {
		t.Fatal(err)
	}
	if f := failed(setup.Verify(context.Background(), c, o)); len(f) != 0 {
		t.Fatalf("after setup: %v", f)
	}
	// A deleted archive is caught.
	if err := tn.DeleteFile("bighpc-alice", "apps/htcondor-runner-alice-"+runnerapp.Version+".tgz"); err != nil {
		t.Fatal(err)
	}
	f := failed(setup.Verify(context.Background(), c, o))
	if len(f) != 1 || !strings.Contains(f[0], "archive") || !strings.Contains(f[0], "app register") {
		t.Fatalf("missing archive: %v", f)
	}
}

// credd serves one token, as the credd source does: once a token is
// invalidated, it has no other until the credd is written again.
type credd struct {
	tok         string
	invalidated int
}

func (s *credd) Token(context.Context) (string, error) {
	if s.invalidated > 0 {
		return "", errors.New("the access token in the credd was refused by Tapis and has not been replaced")
	}
	return s.tok, nil
}

func (s *credd) Invalidate(string) { s.invalidated++ }

// Tapis answers a system with no SSH credential yet with 401
// SSH_POOL_MISSING_CREDENTIALS. That is not the token's fault: setup
// makes the credential, and the token stays in use.
func TestSetupWithATokenThatCannotBeReplaced(t *testing.T) {
	tn, c := tenant(t)
	tok, err := c.Tokens.Token(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	src := &credd{tok: tok}
	c.Tokens = src
	var log bytes.Buffer
	o := setup.Options{User: "alice", From: "bighpc-tapis", RootDir: "/scratch/0001/alice", Log: &log}
	if _, err := setup.Run(context.Background(), c, o); err != nil {
		t.Fatalf("%v\n%s", err, log.String())
	}
	if !strings.Contains(log.String(), "created an SSH credential") || src.invalidated != 0 {
		t.Fatalf("invalidated %d times; log:\n%s", src.invalidated, log.String())
	}
	_ = tn
}

// A new key is not usable at once: Tapis cannot open an SSH session with
// it until TACC's key service has put it on the host. Setup waits for
// that, and gives up with Tapis's error.
func TestSetupWaitsForANewKey(t *testing.T) {
	setup.ShortCredentialWait(t)
	o := setup.Options{User: "alice", From: "bighpc-tapis", RootDir: "/scratch/0001/alice"}
	_, c := tenantWith(t, minitapis.Config{RequireCredentials: true, NewKeySessionFailures: 3})
	var log bytes.Buffer
	o.Log = &log
	if _, err := setup.Run(context.Background(), c, o); err != nil {
		t.Fatalf("%v\n%s", err, log.String())
	}

	_, c = tenantWith(t, minitapis.Config{RequireCredentials: true, NewKeySessionFailures: 1000})
	_, err := setup.Run(context.Background(), c, o)
	if err == nil || !strings.Contains(err.Error(), "UNABLE_TO_ESTABLISH_SESSION") {
		t.Fatalf("a key never usable: %v", err)
	}
}
