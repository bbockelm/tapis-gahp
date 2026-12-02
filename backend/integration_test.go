package backend_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-gahp/blah"
	"github.com/bbockelm/golang-gahp/client"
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
	srv := blah.NewServer(b, blah.Options{})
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

func submitAd(t *testing.T, iwd, extra string) *classad.ClassAd {
	t.Helper()
	ad, err := classad.Parse(`[gridtype = "tapis"; Iwd = "` + iwd + `"; JobDirectory = "home_bl_pool_job1"; ` + extra + `]`)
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
	writeFile(t, iwd+"/job.sh", "#!/bin/sh\necho ok\n", 0o755)
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "`+iwd+`/job.sh"; Out = "out"`))
	if err != nil {
		t.Fatal(err)
	}
	// A short outage is retried away.
	e.mt.InjectFault(minitapis.Fault{PathPrefix: "/v3/jobs/", Method: http.MethodGet, Count: tapis.Retries, Status: http.StatusBadGateway})
	if _, err := c.Status(context.Background(), id); err != nil {
		t.Fatalf("status through a short outage: %v", err)
	}
	// A longer one reaches the gridmanager as an error.
	e.mt.InjectFault(minitapis.Fault{PathPrefix: "/v3/jobs/", Method: http.MethodGet, Count: tapis.Retries + 1, Status: http.StatusBadGateway})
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
			ad := submitAd(t, iwd, `Cmd = "/bin/echo"; StageCmd = false; Arguments = "job `+string(rune('a'+i))+`"; Out = "out.`+string(rune('a'+i))+`"`)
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
