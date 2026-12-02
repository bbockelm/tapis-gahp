package backend_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-gahp/blah"
	"github.com/bbockelm/golang-gahp/blahtest"
	"github.com/bbockelm/golang-gahp/client"
	"github.com/bbockelm/golang-gahp/ratelimit"
	"github.com/bbockelm/tapis-gahp/backend"
	"github.com/bbockelm/tapis-gahp/internal/testenv"
	"github.com/bbockelm/tapis-gahp/minitapis"
	"github.com/bbockelm/tapis-gahp/tapis"
)

// env is one minitapis tenant with an exec system and the runner app.
type env struct {
	t   *testing.T
	mt  *minitapis.Server
	url string
}

func newEnv(t *testing.T) *env {
	t.Helper()
	tn := testenv.New(t, minitapis.Config{StepDelay: 5 * time.Millisecond})
	return &env{t: t, mt: tn.Server, url: tn.URL}
}

func (e *env) tapisClient() *tapis.Client {
	c := tapis.New(e.url, nil)
	c.Tokens = &tapis.PasswordTokenSource{Client: tapis.New(e.url, nil), Username: "alice", Password: "secret"}
	return c
}

func (e *env) backend(stateDir string) *backend.Backend {
	return backend.New(e.tapisClient(), backend.Config{
		ExecSystemID: "hpc", AppID: "htcondor-runner", AppVersion: "1.0",
		StateDir: stateDir, Cleanup: true,
	})
}

// gahp runs a blahp-protocol server for b and returns a client to it.
func gahp(t *testing.T, b blah.Backend) *blah.Client {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	// Status changes must show within the tests' polling, not after the
	// production cache TTL.
	srv := blah.NewServer(b, blah.Options{StatusCacheTTL: 200 * time.Millisecond, StatusMinInterval: 50 * time.Millisecond})
	go func() { _ = srv.Serve(context.Background(), inR, outW); outW.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gc, err := client.New(ctx, outR, inW, client.Options{PollInterval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gc.Close() })
	return &blah.Client{Client: gc}
}

var adSeq atomic.Int64

// submitAd builds a submit ad. Each gets its own JobDirectory, as distinct
// jobs do (a shared one is a repeated submit, and is adopted); extra may
// set one to say "the same job again".
func submitAd(t *testing.T, iwd, extra string) *classad.ClassAd {
	t.Helper()
	jobDir := fmt.Sprintf("home_bl_pool_schedd_%d.0_1796", adSeq.Add(1))
	ad, err := classad.Parse(`[gridtype = "tapis"; Iwd = "` + iwd + `"; JobDirectory = "` + jobDir + `"; ` + extra + `]`)
	if err != nil {
		t.Fatal(err)
	}
	return ad
}

func writeFile(t *testing.T, p, s string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(s), mode); err != nil {
		t.Fatal(err)
	}
}

// waitStatus polls BLAH_JOB_STATUS until JobStatus is want.
func waitStatus(t *testing.T, c *blah.Client, id string, want int64) *classad.ClassAd {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last *classad.ClassAd
	var lastErr error
	for time.Now().Before(deadline) {
		ad, err := c.Status(context.Background(), id)
		lastErr = err
		if err == nil {
			last = ad
			if st, _ := ad.EvaluateAttrInt("JobStatus"); st == want {
				return ad
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("job %s never reached JobStatus %d; last ad %v; last error %v", id, want, last, lastErr)
	return nil
}

func TestJobLifecycle(t *testing.T) {
	e := newEnv(t)
	c := gahp(t, e.backend(t.TempDir()))
	iwd := t.TempDir()
	writeFile(t, iwd+"/job.sh", "#!/bin/sh\necho \"args:$*\"\necho \"env:$FOO\"\ncat\ncat in/a.txt\nmkdir -p res/sub\necho r > res/sub/r.txt\necho e >&2\nexit 7\n", 0o755)
	writeFile(t, iwd+"/stdin.txt", "STDIN\n", 0o644)
	writeFile(t, iwd+"/in/a.txt", "A\n", 0o644)

	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "`+iwd+`/job.sh";
		Arguments = "x 'y z'"; Environment = "FOO=bar"; In = "stdin.txt"; Out = "job.out"; Err = "job.err";
		TransferInput = "in"; TransferOutput = "res"; TransferOutputRemaps = "res=results"`))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(id, "tapis/") {
		t.Fatalf("job id %q", id)
	}
	ad := waitStatus(t, c, id, blah.StatusCompleted)
	if ec, _ := ad.EvaluateAttrInt("ExitCode"); ec != 7 {
		t.Fatalf("ExitCode %d in %v", ec, ad)
	}
	check := func(p, want string) {
		t.Helper()
		got, err := os.ReadFile(filepath.Join(iwd, p))
		if err != nil || string(got) != want {
			t.Errorf("%s = %q (%v), want %q", p, got, err, want)
		}
	}
	check("job.out", "args:x y z\nenv:bar\nSTDIN\nA\n")
	check("job.err", "e\n")
	check("results/sub/r.txt", "r\n")

	// Cleanup removed the remote job directory.
	root, _ := e.mt.SystemRoot("hpc")
	ents, _ := os.ReadDir(filepath.Join(root, "htcondor-jobs"))
	if len(ents) != 0 {
		t.Errorf("remote job directories left behind: %v", ents)
	}

	// Repeated status comes from the local record, after cleanup.
	ad2, err := c.Status(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if st, _ := ad2.EvaluateAttrInt("JobStatus"); st != blah.StatusCompleted {
		t.Fatalf("repeat status %v", ad2)
	}
}

// A new GAHP, with no local state, finishes a job an earlier one submitted:
// everything it needs is in the Tapis job's notes.
func TestRestartRecoversFromNotes(t *testing.T) {
	e := newEnv(t)
	iwd := t.TempDir()
	writeFile(t, iwd+"/job.sh", "#!/bin/sh\necho done\n", 0o755)
	first := gahp(t, e.backend(t.TempDir()))
	id, err := first.Submit(context.Background(), submitAd(t, iwd, `Cmd = "`+iwd+`/job.sh"; Out = "out"`))
	if err != nil {
		t.Fatal(err)
	}
	second := gahp(t, e.backend(t.TempDir()))
	waitStatus(t, second, id, blah.StatusCompleted)
	if got, _ := os.ReadFile(iwd + "/out"); string(got) != "done\n" {
		t.Fatalf("out = %q", got)
	}
}

func TestMissingOutputHolds(t *testing.T) {
	e := newEnv(t)
	c := gahp(t, e.backend(t.TempDir()))
	iwd := t.TempDir()
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false; TransferOutput = "nope.txt"`))
	if err != nil {
		t.Fatal(err)
	}
	ad := waitStatus(t, c, id, blah.StatusHeld)
	if r, _ := ad.EvaluateAttrString("HoldReason"); !strings.Contains(r, "nope.txt") {
		t.Fatalf("HoldReason %q", r)
	}
}

func TestCancel(t *testing.T) {
	e := newEnv(t)
	c := gahp(t, e.backend(t.TempDir()))
	iwd := t.TempDir()
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/sleep"; StageCmd = false; Arguments = "300"`))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c, id, blah.StatusRunning)
	if err := c.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c, id, blah.StatusRemoved)
	// Cancelling a terminal job (Tapis answers 409) is still success.
	if err := c.Cancel(context.Background(), id); err != nil {
		t.Fatalf("second cancel: %v", err)
	}
}

func TestSubmitErrors(t *testing.T) {
	e := newEnv(t)
	c := gahp(t, e.backend(t.TempDir()))
	iwd := t.TempDir()
	// Missing input file: the submit fails with a message, nothing remote is left.
	_, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "`+iwd+`/missing.sh"`))
	var be *blah.Error
	if !errors.As(err, &be) || !strings.Contains(be.Msg, "missing.sh") {
		t.Fatalf("submit error %v", err)
	}
	root, _ := e.mt.SystemRoot("hpc")
	if ents, _ := os.ReadDir(filepath.Join(root, "htcondor-jobs")); len(ents) != 0 {
		t.Errorf("failed submit left %v", ents)
	}
	// Unknown app: Tapis refuses the job.
	writeFile(t, iwd+"/job.sh", "#!/bin/sh\n", 0o755)
	if _, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "`+iwd+`/job.sh"; TapisAppId = "no-such-app"; TapisAppVersion = "9"`)); err == nil {
		t.Fatal("submit with unknown app succeeded")
	}
	// Malformed job ids are refused with the blahp's code 2.
	if _, err := c.Status(context.Background(), "slurm/123"); !errors.As(err, &be) || be.Code != 2 {
		t.Fatalf("status of foreign id: %v", err)
	}
}

func TestMain(m *testing.M) {
	tapis.RetryBackoff = func(int) time.Duration { return 10 * time.Millisecond }
	os.Exit(m.Run())
}

func TestTransientErrorsRecover(t *testing.T) {
	e := newEnv(t)
	c := gahp(t, e.backend(t.TempDir()))
	iwd := t.TempDir()
	// Still running through both outages: a finished, delivered job is
	// answered from the local record without asking Tapis at all.
	writeFile(t, iwd+"/job.sh", "#!/bin/sh\nsleep 3\necho ok\n", 0o755)
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "`+iwd+`/job.sh"; Out = "out"`))
	if err != nil {
		t.Fatal(err)
	}
	// A short outage is retried away.
	e.mt.InjectFault(minitapis.Fault{PathPrefix: "/v3/jobs/", Method: http.MethodGet, Count: tapis.Retries, Status: http.StatusBadGateway})
	if _, err := c.Status(context.Background(), id); err != nil {
		t.Fatalf("status through a short outage: %v", err)
	}
	// A longer one reaches the gridmanager as an error, once the cached
	// status has expired: the bulk query fails, and so does the per-job
	// query it falls back to.
	time.Sleep(300 * time.Millisecond)
	e.mt.InjectFault(minitapis.Fault{PathPrefix: "/v3/jobs/", Method: http.MethodGet, Count: 2 * (tapis.Retries + 1), Status: http.StatusBadGateway})
	if _, err := c.Status(context.Background(), id); err == nil {
		t.Fatal("status during a long outage succeeded")
	}
	waitStatus(t, c, id, blah.StatusCompleted)
	if got, _ := os.ReadFile(iwd + "/out"); string(got) != "ok\n" {
		t.Fatalf("out = %q", got)
	}
}

// A revoked token is replaced, not used until it expires.
func TestRevokedTokenIsReplaced(t *testing.T) {
	e := newEnv(t)
	src := &tapis.PasswordTokenSource{Client: tapis.New(e.url, nil), Username: "alice", Password: "secret"}
	cl := tapis.New(e.url, src)
	tok, err := src.Token(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := e.mt.RevokeToken(tok); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.GetSystem(context.Background(), "hpc"); err != nil {
		t.Fatalf("after revocation: %v", err)
	}
}

// Without TransferOutput, every new top-level file comes back, as with the
// starter; inputs and the GAHP's own files do not.
func TestAllNewFilesReturn(t *testing.T) {
	e := newEnv(t)
	c := gahp(t, e.backend(t.TempDir()))
	iwd := t.TempDir()
	writeFile(t, iwd+"/job.sh", "#!/bin/sh\necho new > new.txt\necho changed > in.txt\nmkdir d\n", 0o755)
	writeFile(t, iwd+"/in.txt", "original\n", 0o644)
	writeFile(t, iwd+"/dir/c.txt", "c\n", 0o644)
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "`+iwd+`/job.sh"; TransferInput = "in.txt,dir/"`))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c, id, blah.StatusCompleted)
	if got, _ := os.ReadFile(iwd + "/new.txt"); string(got) != "new\n" {
		t.Errorf("new.txt = %q", got)
	}
	if got, _ := os.ReadFile(iwd + "/in.txt"); string(got) != "original\n" {
		t.Errorf("input came back: in.txt = %q", got)
	}
	for _, name := range []string{"c.txt", ".htcondor_job.sh", "tapisjob.out", "d"} {
		if _, err := os.Stat(filepath.Join(iwd, name)); err == nil {
			t.Errorf("%s came back", name)
		}
	}
}

// An app with no configured version runs at its latest version.
func TestLatestAppVersion(t *testing.T) {
	e := newEnv(t)
	be := backend.New(e.tapisClient(), backend.Config{ExecSystemID: "hpc", AppID: "htcondor-runner", StateDir: t.TempDir()})
	c := gahp(t, be)
	iwd := t.TempDir()
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false`))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c, id, blah.StatusCompleted)
}

// A cancelled job's remote directory is removed once Tapis is done with it.
func TestCancelCleansUp(t *testing.T) {
	e := newEnv(t)
	c := gahp(t, e.backend(t.TempDir()))
	id, err := c.Submit(context.Background(), submitAd(t, t.TempDir(), `Cmd = "/bin/sleep"; StageCmd = false; Arguments = "300"`))
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c, id, blah.StatusRunning)
	if err := c.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	root, _ := e.mt.SystemRoot("hpc")
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if ents, _ := os.ReadDir(filepath.Join(root, "htcondor-jobs")); len(ents) == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("cancelled job's directory was not removed")
}

func TestManyConcurrentJobs(t *testing.T) {
	e := newEnv(t)
	c := gahp(t, e.backend(t.TempDir()))
	const n = 25
	iwd := t.TempDir()
	ids := make([]string, n)
	errs := make(chan error, n)
	for i := range n {
		go func() {
			// Distinct jobs have distinct JobDirectory values; a shared one
			// would rightly be adopted as a repeated submit.
			ad := submitAd(t, iwd, `Cmd = "/bin/echo"; StageCmd = false; Arguments = "job `+string(rune('a'+i))+`"; Out = "out.`+string(rune('a'+i))+`"; JobDirectory = "home_bl_pool_many`+string(rune('a'+i))+`"`)
			id, err := c.Submit(context.Background(), ad)
			ids[i] = id
			errs <- err
		}()
	}
	for range n {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range ids {
		waitStatus(t, c, id, blah.StatusCompleted)
		want := "job " + string(rune('a'+i)) + "\n"
		if got, _ := os.ReadFile(iwd + "/out." + string(rune('a'+i))); string(got) != want {
			t.Errorf("job %d out = %q", i, got)
		}
	}
}

// A GAHP with no credential of its own runs jobs that each bring one, and a
// restarted GAHP still finds each job's credential.
func TestPerJobTokenFile(t *testing.T) {
	e := newEnv(t)
	tok, err := e.mt.IssueToken("alice")
	if err != nil {
		t.Fatal(err)
	}
	tokFile := filepath.Join(t.TempDir(), "tapis.token")
	writeFile(t, tokFile, tok+"\n", 0o600)

	state := t.TempDir()
	newBackend := func() *backend.Backend {
		return backend.New(tapis.New(e.url, nil), backend.Config{
			ExecSystemID: "hpc", AppID: "htcondor-runner", AppVersion: "1.0",
			StateDir: state, NoDefaultCredential: true,
		})
	}
	c := gahp(t, newBackend())
	iwd := t.TempDir()
	if _, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false`)); err == nil ||
		!strings.Contains(err.Error(), "TapisTokenFile") {
		t.Fatalf("submit without a credential: %v", err)
	}
	if _, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false; TapisTokenFile = "relative/tok"`)); err == nil {
		t.Fatal("relative TapisTokenFile accepted")
	}
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/sh"; StageCmd = false;
		Arguments = "-c 'sleep 1; echo hi'"; Out = "out"; TapisTokenFile = "`+tokFile+`"`))
	if err != nil {
		t.Fatal(err)
	}
	restarted := gahp(t, newBackend())
	waitStatus(t, restarted, id, blah.StatusCompleted)
	if got, _ := os.ReadFile(iwd + "/out"); string(got) != "hi\n" {
		t.Fatalf("out = %q", got)
	}
	// Ping succeeds without a GAHP-wide credential.
	if err := restarted.Ping(context.Background(), "tapis"); err != nil {
		t.Fatal(err)
	}
}

// One GAHP serves jobs for several tenants, as a GlideinWMS factory's GAHP
// does: each job names its tenant, credential and staging directory, and
// the job id carries enough that a restarted GAHP with no local record
// still finds them.
func TestManyTenantsOneGAHP(t *testing.T) {
	a, b := newEnv(t), newEnv(t)
	tok, err := b.mt.IssueToken("alice")
	if err != nil {
		t.Fatal(err)
	}
	tokFile := filepath.Join(t.TempDir(), "b.token")
	writeFile(t, tokFile, tok+"\n", 0o600)

	c := gahp(t, a.backend(t.TempDir()))
	iwd := t.TempDir()
	if _, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false; TapisBaseUrl = "`+b.url+`"`)); err == nil ||
		!strings.Contains(err.Error(), "needs a credential for that tenant") {
		t.Fatalf("another tenant with the GAHP's credential: %v", err)
	}
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/sh"; StageCmd = false;
		Arguments = "-c 'echo from-b'"; Out = "out"; TapisBaseUrl = "`+b.url+`"; TapisTokenFile = "`+tokFile+`";
		TapisStagingDir = "factory/entry-b"`))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(id, "?base=") || !strings.Contains(id, "file=") {
		t.Fatalf("job id %q does not carry its tenant and credential", id)
	}
	// A different GAHP process, with a different state directory: nothing
	// local records where the job is.
	restarted := gahp(t, a.backend(t.TempDir()))
	waitStatus(t, restarted, id, blah.StatusCompleted)
	if got, _ := os.ReadFile(iwd + "/out"); string(got) != "from-b\n" {
		t.Fatalf("out = %q", got)
	}
	uuid, err := backend.ParseJobID(id)
	if err != nil {
		t.Fatal(err)
	}
	job, err := tapis.New(b.url, tapis.StaticToken(tok)).GetJob(context.Background(), uuid)
	if err != nil {
		t.Fatalf("the job is not in tenant B: %v", err)
	}
	if !strings.HasPrefix(job.ExecSystemExecDir, "/factory/entry-b/") {
		t.Fatalf("exec dir %s, want under TapisStagingDir", job.ExecSystemExecDir)
	}
	// Jobs for the GAHP's own tenant keep the short id.
	id2, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false; JobDirectory = "home_bl_pool_job2"`))
	if err != nil || strings.Contains(id2, "?") {
		t.Fatalf("default-tenant id %q (%v)", id2, err)
	}
	waitStatus(t, c, id2, blah.StatusCompleted)
}

// countingTransport counts requests by method and path shape.
type countingTransport struct {
	base http.RoundTripper
	mu   sync.Mutex
	gets map[string]int // "job", "search", "other"
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	kind := "other"
	switch {
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/jobs/search") && r.URL.Query().Has("uuid.in"):
		kind = "search"
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/jobs/search"):
		kind = "dedupe"
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/jobs/") && !strings.Contains(r.URL.Path[len("/v3/jobs/"):], "/"):
		kind = "job"
	}
	c.mu.Lock()
	c.gets[kind]++
	c.mu.Unlock()
	return c.base.RoundTrip(r)
}

func (c *countingTransport) count(kind string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gets[kind]
}

// The gridmanager polls each job; one search answers all of them.
func TestBulkStatus(t *testing.T) {
	e := newEnv(t)
	tc := e.tapisClient()
	ct := &countingTransport{base: tc.HTTP.Transport, gets: map[string]int{}}
	tc.HTTP.Transport = ct
	b := backend.New(tc, backend.Config{ExecSystemID: "hpc", AppID: "htcondor-runner", AppVersion: "1.0", StateDir: t.TempDir()})
	c := gahp(t, b)
	iwd := t.TempDir()
	var ids []string
	for i := range 20 {
		id, err := c.Submit(context.Background(), submitAd(t, iwd, fmt.Sprintf(`Cmd = "/bin/sleep"; StageCmd = false; Args = "30"; JobDirectory = "home_bl_pool_bulk%d"`, i)))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	jobsBefore := ct.count("job")
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.Status(context.Background(), id); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := ct.count("job") - jobsBefore; n != 0 {
		t.Errorf("%d per-job GETs for 20 polls of running jobs", n)
	}
	if n := ct.count("search"); n < 1 || n > 2 {
		t.Errorf("%d bulk searches for 20 polls", n)
	}
	if n := ct.count("dedupe"); n != 20 {
		t.Errorf("%d repeated-submit checks for 20 submits", n)
	}
	for _, id := range ids {
		if err := c.Cancel(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
}

// The gridmanager repeats a submit whose reply it lost: no second job.
func TestRepeatedSubmitAdoptsTheJob(t *testing.T) {
	e := newEnv(t)
	iwd := t.TempDir()
	blahtest.SubmitIsIdempotent(t, e.backend(t.TempDir()), submitAd(t, iwd, `Cmd = "/bin/sleep"; StageCmd = false; Args = "30"; JobDirectory = "home_bl_pool_schedd_7.0_1796"`))
	// A different job with the same key hash cannot be adopted: the full
	// key is compared (simulated by another key whose job exists).
	b := e.backend(t.TempDir())
	id1, err := b.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/sleep"; StageCmd = false; Args = "30"; JobDirectory = "home_bl_pool_schedd_8.0_1796"`))
	if err != nil {
		t.Fatal(err)
	}
	id2, err := b.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/sleep"; StageCmd = false; Args = "30"; JobDirectory = "home_bl_pool_schedd_9.0_1796"`))
	if err != nil || id1 == id2 {
		t.Fatalf("different jobs shared an id: %s %s %v", id1, id2, err)
	}
	b.Cancel(context.Background(), id1)
	b.Cancel(context.Background(), id2)
}

// A 429 with Retry-After holds every request to that tenant, and only
// that tenant.
func TestOverloadPausesTheTenant(t *testing.T) {
	a, other := newEnv(t), newEnv(t)
	tok, err := other.mt.IssueToken("alice")
	if err != nil {
		t.Fatal(err)
	}
	tokFile := filepath.Join(t.TempDir(), "other.token")
	writeFile(t, tokFile, tok+"\n", 0o600)
	b := backend.New(a.tapisClient(), backend.Config{ExecSystemID: "hpc", AppID: "htcondor-runner", AppVersion: "1.0",
		StateDir: t.TempDir(), RateLimit: &ratelimit.Options{RequestsPerSecond: 1000}})
	iwd := t.TempDir()
	id, err := b.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/sleep"; StageCmd = false; Args = "30"`))
	if err != nil {
		t.Fatal(err)
	}
	a.mt.InjectFault(minitapis.Fault{PathPrefix: "/v3/jobs/", Method: http.MethodGet, Count: 1, Status: http.StatusTooManyRequests,
		Header: http.Header{"Retry-After": {"2"}}})
	start := time.Now()
	if _, err := b.Status(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 1900*time.Millisecond {
		t.Errorf("status after a 429 with Retry-After: 2 took %v", d)
	}
	// Another tenant is not held: start a pause on a, then use other.
	a.mt.InjectFault(minitapis.Fault{PathPrefix: "/v3/jobs/", Method: http.MethodGet, Count: 1, Status: http.StatusTooManyRequests,
		Header: http.Header{"Retry-After": {"3"}}})
	go func() { _, _ = b.Status(context.Background(), id) }()
	time.Sleep(200 * time.Millisecond)
	start = time.Now()
	oid, err := b.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false; JobDirectory = "home_bl_pool_other";
		TapisBaseUrl = "`+other.url+`"; TapisTokenFile = "`+tokFile+`"`))
	if err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 1500*time.Millisecond {
		t.Errorf("a submit to another tenant waited %v behind the first tenant's pause", d)
	}
	_ = oid
	b.Cancel(context.Background(), id)
}

// The job directory is owner-only before inputs arrive, whatever the
// account's umask makes of the upload.
func TestJobDirectoryIsOwnerOnly(t *testing.T) {
	e := newEnv(t)
	c := gahp(t, e.backend(t.TempDir()))
	id, err := c.Submit(context.Background(), submitAd(t, t.TempDir(), `Cmd = "/bin/sleep"; StageCmd = false; Arguments = "300"`))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Cancel(context.Background(), id) })
	root, _ := e.mt.SystemRoot("hpc")
	ents, err := os.ReadDir(filepath.Join(root, "htcondor-jobs"))
	if err != nil || len(ents) != 1 {
		t.Fatalf("job directories: %v, %v", ents, err)
	}
	info, err := ents[0].Info()
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Errorf("job directory mode %v, want 0700", got)
	}
}

// A bare token file is sent only to the tenant that issued it, and a job
// may name only an allowed tenant. A job naming another tenant with the
// GAHP's own token file (or any one-line secret) gets nothing sent.
func TestTokenFileIsBoundToItsTenant(t *testing.T) {
	e, other := newEnv(t), newEnv(t)
	tok, err := e.mt.IssueToken("alice")
	if err != nil {
		t.Fatal(err)
	}
	tokFile := filepath.Join(t.TempDir(), "tapis.token")
	writeFile(t, tokFile, tok+"\n", 0o600)
	notJWT := filepath.Join(t.TempDir(), "secret")
	writeFile(t, notJWT, "some-other-secret\n", 0o600)

	var seen atomic.Int64
	spy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Tapis-Token") != "" {
			seen.Add(1)
		}
		http.Error(w, "no", http.StatusUnauthorized)
	}))
	defer spy.Close()

	newBackend := func(allowed ...string) *backend.Backend {
		return backend.New(tapis.New(e.url, nil), backend.Config{
			ExecSystemID: "hpc", AppID: "htcondor-runner", AppVersion: "1.0",
			StateDir: t.TempDir(), NoDefaultCredential: true, AllowedBaseURLs: allowed,
		})
	}
	c := gahp(t, newBackend())
	iwd := t.TempDir()
	for name, extra := range map[string]string{
		"another tenant":      `TapisBaseUrl = "` + other.url + `"; TapisTokenFile = "` + tokFile + `"`,
		"a spy":               `TapisBaseUrl = "` + spy.URL + `"; TapisTokenFile = "` + tokFile + `"`,
		"not a JWT":           `TapisTokenFile = "` + notJWT + `"`,
		"not a JWT, to a spy": `TapisBaseUrl = "` + spy.URL + `"; TapisTokenFile = "` + notJWT + `"`,
		"plain http":          `TapisBaseUrl = "http://tapis.example.org"; TapisTokenFile = "` + tokFile + `"`,
	} {
		if _, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false; `+extra)); err == nil {
			t.Errorf("%s: submit succeeded", name)
		}
	}
	if n := seen.Load(); n != 0 {
		t.Errorf("a token reached the spy %d times", n)
	}

	// With an allow-list, only listed tenants (and the GAHP's own) are named.
	c = gahp(t, newBackend("https://tacc.tapis.io"))
	if _, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false; TapisBaseUrl = "`+other.url+`"; TapisTokenFile = "`+tokFile+`"`)); err == nil ||
		!strings.Contains(err.Error(), "TAPIS_GAHP_ALLOWED_BASE_URLS") {
		t.Errorf("unlisted tenant: %v", err)
	}
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/true"; StageCmd = false; TapisBaseUrl = "`+e.url+`"; TapisTokenFile = "`+tokFile+`"`))
	if err != nil {
		t.Fatalf("the GAHP's own tenant: %v", err)
	}
	waitStatus(t, c, id, blah.StatusCompleted)
}
