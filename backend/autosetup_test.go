package backend_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bbockelm/golang-gahp/blah"
	"github.com/bbockelm/tapis-gahp/backend"
	"github.com/bbockelm/tapis-gahp/internal/testenv"
	"github.com/bbockelm/tapis-gahp/minitapis"
	"github.com/bbockelm/tapis-gahp/tapis"
)

// setupTenant is a tenant like TACC's: a public system that runs only
// containers, hosts that need TMS keys, and bob, who has never logged in
// to the host. Its URL counts the requests that create things.
type setupTenant struct {
	mt      *minitapis.Server
	url     string
	mu      sync.Mutex
	creates map[string]int
	// submits are the bodies of the job submissions, in order.
	submits []map[string]any
}

// newSetupTenant makes the tenant. hostEnv, if given, is the environment
// HOST_EVAL reads on the host (by default, nothing is set).
func newSetupTenant(t *testing.T, hostEnv ...map[string]string) *setupTenant {
	t.Helper()
	env := map[string]string{}
	if len(hostEnv) > 0 {
		env = hostEnv[0]
	}
	tn := testenv.New(t, minitapis.Config{
		StepDelay: 5 * time.Millisecond, RequireCredentials: true,
		Users:     map[string]string{"alice": "secret", "bob": "secret"},
		NoAccount: []string{"bob@bighpc.example.org"},
		LookupEnv: func(name string) (string, bool) {
			v, ok := env[name]
			return v, ok
		},
	})
	if err := tn.CreateSystemJSON("admin", []byte(`{"id":"bighpc-tapis","systemType":"LINUX","host":"bighpc.example.org",
		"defaultAuthnMethod":"PKI_KEYS","rootDir":"/","canExec":true,"jobWorkingDir":"tapis/${JobUUID}",
		"jobRuntimes":[{"runtimeType":"SINGULARITY"}],"canRunBatch":true,"batchScheduler":"SLURM",
		"batchSchedulerProfile":"tacc-apptainer",
		"batchLogicalQueues":[{"name":"skx","hpcQueueName":"skx"}],"batchDefaultLogicalQueue":"skx"}`)); err != nil {
		t.Fatal(err)
	}
	// A second cluster, as Vista is to Stampede3.
	if err := tn.CreateSystemJSON("admin", []byte(`{"id":"armhpc-tapis","systemType":"LINUX","host":"armhpc.example.org",
		"defaultAuthnMethod":"PKI_KEYS","rootDir":"/","canExec":true,"jobWorkingDir":"tapis/${JobUUID}",
		"jobRuntimes":[{"runtimeType":"SINGULARITY"}],"canRunBatch":true,"batchScheduler":"SLURM",
		"batchLogicalQueues":[{"name":"gh","hpcQueueName":"gh"}],"batchDefaultLogicalQueue":"gh"}`)); err != nil {
		t.Fatal(err)
	}
	st := &setupTenant{mt: tn.Server, creates: map[string]int{}}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			switch {
			case r.URL.Path == "/v3/systems", r.URL.Path == "/v3/apps", strings.HasPrefix(r.URL.Path, "/v3/systems/credential/"):
				st.mu.Lock()
				st.creates[r.URL.Path]++
				st.mu.Unlock()
			case r.URL.Path == "/v3/jobs/submit":
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				var m map[string]any
				_ = json.Unmarshal(body, &m)
				st.mu.Lock()
				st.submits = append(st.submits, m)
				st.mu.Unlock()
			}
		}
		tn.Server.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	st.url = ts.URL
	tn.SetIssuer(ts.URL + "/v3/tokens")
	return st
}

func (st *setupTenant) tokenFile(t *testing.T, user string) string {
	t.Helper()
	tok, err := st.mt.IssueToken(user)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), user+".token")
	writeFile(t, p, tok+"\n", 0o600)
	return p
}

func (st *setupTenant) backend(cfg backend.Config) *backend.Backend {
	cfg.NoDefaultCredential = true
	cfg.Cleanup = true
	return backend.New(tapis.New(st.url, nil), cfg)
}

func (st *setupTenant) created() map[string]int {
	st.mu.Lock()
	defer st.mu.Unlock()
	out := map[string]int{}
	for k, v := range st.creates {
		out[k] = v
	}
	return out
}

// Jobs that ask for setup get the owner's system, SSH credential and app
// made once, however many arrive together, and then run. Within one GAHP
// setups are serialized in memory (no state directory here); between
// GAHPs, by a lock file in their shared state directory.
func TestAutoSetupAtSubmit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		gahps  int
		shared bool // a state directory, and so the lock file
	}{
		{"one GAHP", 1, false},
		{"GAHPs sharing a state directory", 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newSetupTenant(t)
			state := ""
			if tc.shared {
				state = t.TempDir()
			}
			var cs []*blah.Client
			for range tc.gahps {
				cs = append(cs, gahp(t, st.backend(backend.Config{StateDir: state})))
			}
			testAutoSetup(t, st, cs)
		})
	}
}

func testAutoSetup(t *testing.T, st *setupTenant, cs []*blah.Client) {
	tok := st.tokenFile(t, "alice")
	attrs := fmt.Sprintf(`TapisBaseUrl = %q; TapisTokenFile = %q; TapisSetupFrom = "bighpc-tapis"; TapisSetupRoot = "/scratch/0001/alice"`, st.url, tok)

	const n = 6
	iwds := make([]string, n)
	ids := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		iwds[i] = t.TempDir()
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids[i], errs[i] = cs[i%len(cs)].Submit(context.Background(), submitAd(t, iwds[i],
				`Cmd = "/bin/sh"; StageCmd = false; Arguments = "-c 'echo hi'"; Out = "out"; `+attrs))
		}()
	}
	wg.Wait()
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("submit %d: %v", i, errs[i])
		}
	}
	for i := range n {
		waitStatus(t, cs[i%len(cs)], ids[i], blah.StatusCompleted)
		if got, _ := os.ReadFile(filepath.Join(iwds[i], "out")); string(got) != "hi\n" {
			t.Errorf("job %d out = %q", i, got)
		}
	}
	want := map[string]int{"/v3/systems": 1, "/v3/apps": 1, "/v3/systems/credential/bighpc-alice/user/alice": 1}
	if got := st.created(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("creations %v, want %v", got, want)
	}
	root, ok := st.mt.SystemRoot("bighpc-alice")
	if !ok || !strings.HasSuffix(filepath.ToSlash(root), "/scratch/0001/alice") {
		t.Errorf("system root %q %v", root, ok)
	}

	// A new GAHP finds everything in place and creates nothing.
	c2 := gahp(t, st.backend(backend.Config{}))
	id, err := c2.Submit(context.Background(), submitAd(t, t.TempDir(), `Cmd = "/bin/true"; StageCmd = false; `+attrs))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c2, id, blah.StatusCompleted)
	if got := st.created(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("a second GAHP created more: %v", got)
	}

	// Once the system exists, a job need not name the root: the system
	// has it.
	c3 := gahp(t, st.backend(backend.Config{}))
	noRoot := fmt.Sprintf(`TapisBaseUrl = %q; TapisTokenFile = %q; TapisSetupFrom = "bighpc-tapis"`, st.url, tok)
	iwd := t.TempDir()
	id, err = c3.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/sh"; StageCmd = false; Arguments = "-c 'echo again'"; Out = "out"; `+noRoot))
	if err != nil {
		t.Fatalf("a job naming no root, after setup: %v", err)
	}
	waitStatus(t, c3, id, blah.StatusCompleted)
	if got, _ := os.ReadFile(filepath.Join(iwd, "out")); string(got) != "again\n" {
		t.Errorf("out = %q", got)
	}
	if got := st.created(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("a job naming no root created more: %v", got)
	}
}

// The administrator's defaults set up a job that names nothing but its
// credential, with {tapis_user} in the root.
func TestAutoSetupAdministratorDefaults(t *testing.T) {
	st := newSetupTenant(t)
	c := gahp(t, st.backend(backend.Config{SetupFrom: "bighpc-tapis", SetupRoot: "/scratch/{tapis_user}"}))
	iwd := t.TempDir()
	id, err := c.Submit(context.Background(), submitAd(t, iwd, fmt.Sprintf(
		`Cmd = "/bin/sh"; StageCmd = false; Arguments = "-c 'echo ok'"; Out = "out"; TapisBaseUrl = %q; TapisTokenFile = %q`,
		st.url, st.tokenFile(t, "alice"))))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c, id, blah.StatusCompleted)
	if root, ok := st.mt.SystemRoot("bighpc-alice"); !ok || !strings.HasSuffix(filepath.ToSlash(root), "/scratch/alice") {
		t.Errorf("system root %q %v", root, ok)
	}
}

// A failed setup is the hold reason, says what to do, and is tried again
// on the next submit.
func TestAutoSetupFailures(t *testing.T) {
	st := newSetupTenant(t)
	c := gahp(t, st.backend(backend.Config{}))
	submit := func(user, extra string) error {
		_, err := c.Submit(context.Background(), submitAd(t, t.TempDir(), fmt.Sprintf(
			`Cmd = "/bin/true"; StageCmd = false; TapisBaseUrl = %q; TapisTokenFile = %q; TapisSetupFrom = "bighpc-tapis"; %s`,
			st.url, st.tokenFile(t, user), extra)))
		return err
	}
	var be *blah.Error

	// No account on the host: the user must log in there once.
	err := submit("bob", `TapisSetupRoot = "/scratch/0002/bob"`)
	if !errors.As(err, &be) || !strings.Contains(be.Msg, "log in once over SSH") || !strings.Contains(be.Msg, "has no account") ||
		!strings.Contains(be.Msg, "setting up Tapis for bob") {
		t.Fatalf("no account: %v", err)
	}
	err = submit("bob", `TapisSetupRoot = "/scratch/0002/bob"`)
	if !errors.As(err, &be) || !strings.Contains(be.Msg, "has no account") {
		t.Fatalf("second try: %v", err)
	}
	if n := st.created()["/v3/systems/credential/bighpc-bob/user/bob"]; n != 2 {
		t.Errorf("credential attempts %d, want 2 (a failure is not remembered)", n)
	}

	// No root: the system cannot be made.
	err = submit("alice", "")
	if !errors.As(err, &be) || !strings.Contains(be.Msg, "TapisSetupRoot") {
		t.Fatalf("no root: %v", err)
	}
}

// With no root given and no system yet, setup finds $SCRATCH: a FORK job
// on a helper system rooted at / comes back with HOST_EVAL($SCRATCH)
// resolved, and is cancelled.
func TestAutoSetupFindsScratch(t *testing.T) {
	st := newSetupTenant(t, map[string]string{"SCRATCH": "/scratch/0003/alice"})
	c := gahp(t, st.backend(backend.Config{}))
	iwd := t.TempDir()
	id, err := c.Submit(context.Background(), submitAd(t, iwd, fmt.Sprintf(
		`Cmd = "/bin/sh"; StageCmd = false; Arguments = "-c 'echo found'"; Out = "out"; TapisBaseUrl = %q; TapisTokenFile = %q; TapisSetupFrom = "bighpc-tapis"`,
		st.url, st.tokenFile(t, "alice"))))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c, id, blah.StatusCompleted)
	if got, _ := os.ReadFile(filepath.Join(iwd, "out")); string(got) != "found\n" {
		t.Errorf("out = %q", got)
	}
	if root, ok := st.mt.SystemRoot("bighpc-alice"); !ok || !strings.HasSuffix(filepath.ToSlash(root), "/scratch/0003/alice") {
		t.Errorf("system root %q %v", root, ok)
	}
	tok, err := st.mt.IssueToken("alice")
	if err != nil {
		t.Fatal(err)
	}
	var helper map[string]any
	if err := tapis.New(st.url, tapis.StaticToken(tok)).Call(context.Background(), http.MethodGet, "/v3/systems/bighpc-alice-root", nil, &helper); err != nil || helper["rootDir"] != "/" {
		t.Errorf("helper system: %v %v", helper["rootDir"], err)
	}
	want := map[string]int{"/v3/systems": 2, "/v3/apps": 2,
		"/v3/systems/credential/bighpc-alice-root/user/alice": 1, "/v3/systems/credential/bighpc-alice/user/alice": 1}
	if got := st.created(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("creations %v, want %v", got, want)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.submits) != 2 || st.submits[0]["jobType"] != "FORK" || st.submits[0]["execSystemId"] != "bighpc-alice-root" ||
		st.submits[0]["appId"] != "htcondor-root-probe-alice" || st.submits[1]["execSystemId"] != "bighpc-alice" {
		t.Errorf("submissions %v", st.submits)
	}
}

// A host with no $SCRATCH cannot say where to root the system; the hold
// reason says to give it.
func TestAutoSetupNoScratch(t *testing.T) {
	st := newSetupTenant(t)
	c := gahp(t, st.backend(backend.Config{}))
	_, err := c.Submit(context.Background(), submitAd(t, t.TempDir(), fmt.Sprintf(
		`Cmd = "/bin/true"; StageCmd = false; TapisBaseUrl = %q; TapisTokenFile = %q; TapisSetupFrom = "bighpc-tapis"`,
		st.url, st.tokenFile(t, "alice"))))
	var be *blah.Error
	if !errors.As(err, &be) || !strings.Contains(be.Msg, "$SCRATCH") || !strings.Contains(be.Msg, "TapisSetupRoot") {
		t.Fatalf("no $SCRATCH: %v", err)
	}
	if _, ok := st.mt.SystemRoot("bighpc-alice"); ok {
		t.Error("the system was made without a root")
	}
}

// A FORK job runs on the host without the batch scheduler: Tapis gets
// jobType FORK and no scheduler options.
func TestForkJob(t *testing.T) {
	st := newSetupTenant(t)
	c := gahp(t, st.backend(backend.Config{}))
	iwd := t.TempDir()
	id, err := c.Submit(context.Background(), submitAd(t, iwd, fmt.Sprintf(
		`Cmd = "/bin/sh"; StageCmd = false; Arguments = "-c 'echo forked'"; Out = "out"; TapisBaseUrl = %q; TapisTokenFile = %q; `+
			`TapisSetupFrom = "bighpc-tapis"; TapisSetupRoot = "/scratch/0001/alice"; TapisJobType = "fork"; BatchProject = "TG-1"; BatchQueue = "skx"`,
		st.url, st.tokenFile(t, "alice"))))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c, id, blah.StatusCompleted)
	if got, _ := os.ReadFile(filepath.Join(iwd, "out")); string(got) != "forked\n" {
		t.Errorf("out = %q", got)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.submits) != 1 {
		t.Fatalf("submissions %v", st.submits)
	}
	sub := st.submits[0]
	ps, _ := sub["parameterSet"].(map[string]any)
	if sub["jobType"] != "FORK" || ps["schedulerOptions"] != nil {
		t.Errorf("submission %v", sub)
	}
}

// A user set up on one cluster sets up on a second: a system and key of
// their own there, with the apps they have. Those apps may have been
// deleted: Tapis keeps a deleted app, which it neither shows nor creates
// again, so setup undeletes it.
func TestAutoSetupOnASecondCluster(t *testing.T) {
	st := newSetupTenant(t, map[string]string{"SCRATCH": "/scratch/0003/alice"})
	c := gahp(t, st.backend(backend.Config{}))
	run := func(from string) {
		t.Helper()
		iwd := t.TempDir()
		id, err := c.Submit(context.Background(), submitAd(t, iwd, fmt.Sprintf(
			`Cmd = "/bin/sh"; StageCmd = false; Arguments = "-c 'echo ran'"; Out = "out"; TapisBaseUrl = %q; TapisTokenFile = %q; TapisSetupFrom = %q`,
			st.url, st.tokenFile(t, "alice"), from)))
		if err != nil {
			t.Fatalf("%s: %v", from, err)
		}
		waitStatus(t, c, id, blah.StatusCompleted)
		if got, _ := os.ReadFile(filepath.Join(iwd, "out")); string(got) != "ran\n" {
			t.Errorf("%s: out = %q", from, got)
		}
	}
	run("bighpc-tapis")
	tok, err := st.mt.IssueToken("alice")
	if err != nil {
		t.Fatal(err)
	}
	tc := tapis.New(st.url, tapis.StaticToken(tok))
	for _, app := range []string{"htcondor-root-probe-alice", "htcondor-runner-alice"} {
		if err := tc.Call(context.Background(), http.MethodPost, "/v3/apps/"+app+"/delete", nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	run("armhpc-tapis")
	if root, ok := st.mt.SystemRoot("armhpc-alice"); !ok || !strings.HasSuffix(filepath.ToSlash(root), "/scratch/0003/alice") {
		t.Errorf("system root %q %v", root, ok)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	last := st.submits[len(st.submits)-1]
	if last["execSystemId"] != "armhpc-alice" || last["appId"] != "htcondor-runner-alice" {
		t.Errorf("last submission %v", last)
	}
}
