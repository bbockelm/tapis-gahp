package backend_test

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-gahp/blah"
	"github.com/bbockelm/tapis-gahp/backend"
	"github.com/bbockelm/tapis-gahp/tapis"
)

// gate holds the requests match selects until it is opened, as a slow
// upload would; the tests never depend on how long anything takes.
type gate struct {
	base  http.RoundTripper
	match func(*http.Request) bool
	// response: the request reaches Tapis and the response is held
	// instead, as when the GAHP stops between a submit and its reply.
	response bool
	fail     int // once open, answer with this status instead

	once   sync.Once
	open   chan struct{}
	heldMu sync.Mutex
	held   chan struct{} // closed when the first request is held
}

func newGate(match func(*http.Request) bool) *gate {
	return &gate{match: match, open: make(chan struct{}), held: make(chan struct{})}
}

// Open lets held and later requests through.
func (g *gate) Open() { g.once.Do(func() { close(g.open) }) }

// Held waits until a request is held.
func (g *gate) Held(t *testing.T) {
	t.Helper()
	select {
	case <-g.held:
	case <-time.After(30 * time.Second):
		t.Fatal("no request reached the gate")
	}
}

func (g *gate) markHeld() {
	g.heldMu.Lock()
	defer g.heldMu.Unlock()
	select {
	case <-g.held:
	default:
		close(g.held)
	}
}

func (g *gate) RoundTrip(r *http.Request) (*http.Response, error) {
	if !g.match(r) {
		return g.base.RoundTrip(r)
	}
	if g.response {
		resp, err := g.base.RoundTrip(r)
		if err != nil {
			return nil, err
		}
		g.markHeld()
		select {
		case <-g.open:
			return resp, nil
		case <-r.Context().Done():
			resp.Body.Close()
			return nil, r.Context().Err()
		}
	}
	g.markHeld()
	select {
	case <-g.open:
	case <-r.Context().Done():
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, r.Context().Err()
	}
	if g.fail == 0 {
		return g.base.RoundTrip(r)
	}
	if r.Body != nil {
		r.Body.Close()
	}
	body := `{"status":"error","message":"injected upload failure","result":null,"version":"test"}`
	return &http.Response{StatusCode: g.fail, Status: http.StatusText(g.fail), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)), Request: r}, nil
}

// uploadOf matches the upload of a file with this name.
func uploadOf(name string) func(*http.Request) bool {
	return func(r *http.Request) bool {
		return r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v3/files/ops/") && strings.HasSuffix(r.URL.Path, "/"+name)
	}
}

func jobSubmit(r *http.Request) bool {
	return r.Method == http.MethodPost && r.URL.Path == "/v3/jobs/submit"
}

// gated is a backend whose requests pass through g, with a short submit
// deadline: g keeps the staging from finishing within it.
func (e *env) gated(stateDir string, g *gate, cfg backend.Config) *backend.Backend {
	tc := e.tapisClient()
	if g != nil {
		g.base = tc.HTTP.Transport
		tc.HTTP.Transport = g
	}
	cfg.ExecSystemID, cfg.AppID, cfg.AppVersion = "hpc", "htcondor-runner", "1.0"
	cfg.StateDir, cfg.Cleanup = stateDir, true
	if cfg.SubmitTimeout == 0 {
		cfg.SubmitTimeout = 2 * time.Second
	}
	return backend.New(tc, cfg)
}

// stagingJob is a job with an input that goes through the gate.
func stagingJob(t *testing.T, iwd string) *classad.ClassAd {
	t.Helper()
	writeFile(t, iwd+"/job.sh", "#!/bin/sh\nsleep 1\ncat big.dat\nexit 3\n", 0o755)
	writeFile(t, iwd+"/big.dat", "BIG\n", 0o644)
	return submitAd(t, iwd, `Cmd = "`+iwd+`/job.sh"; TransferInput = "big.dat"; Out = "out"`)
}

func stagingHash(t *testing.T, id string) string {
	t.Helper()
	rest, ok := strings.CutPrefix(id, "tapis/staging/")
	if !ok {
		t.Fatalf("job id %q is not provisional", id)
	}
	h, _, _ := strings.Cut(rest, "?")
	return h
}

// tapisJobs lists the Tapis jobs, in any state, tagged with a submit-key hash.
func (e *env) tapisJobs(t *testing.T, hash string) []tapis.JobSummary {
	t.Helper()
	jobs, err := e.tapisClient().SearchJobs(context.Background(), url.Values{"tags.contains": {"htcondor-key-" + hash}})
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func (e *env) jobDirs(t *testing.T) []os.DirEntry {
	t.Helper()
	root, _ := e.mt.SystemRoot("hpc")
	ents, _ := os.ReadDir(filepath.Join(root, "htcondor-jobs"))
	return ents
}

func statusIs(t *testing.T, c *blah.Client, id string, want int64) *classad.ClassAd {
	t.Helper()
	ad, err := c.Status(context.Background(), id)
	if err != nil {
		t.Fatalf("status of %s: %v", id, err)
	}
	if st, _ := ad.EvaluateAttrInt("JobStatus"); st != want {
		t.Fatalf("status of %s: %v, want JobStatus %d", id, ad, want)
	}
	return ad
}

func readRecord(t *testing.T, stateDir, hash string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(stateDir, hash+".staging"))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// Inputs that outlast the submit deadline keep uploading: the submit
// returns a provisional id, the job is idle meanwhile, and then it runs and
// completes as any other.
func TestSlowStagingContinuesInBackground(t *testing.T) {
	e := newEnv(t)
	g := newGate(uploadOf("big.dat"))
	state := t.TempDir()
	b := e.gated(state, g, backend.Config{})
	c := gahp(t, b)
	iwd := t.TempDir()
	ad := stagingJob(t, iwd)
	id, err := c.Submit(context.Background(), ad)
	if err != nil {
		t.Fatal(err)
	}
	hash := stagingHash(t, id)
	g.Held(t)
	for range 3 {
		statusIs(t, c, id, blah.StatusIdle)
		time.Sleep(100 * time.Millisecond)
	}
	if jobs := e.tapisJobs(t, hash); len(jobs) != 0 {
		t.Fatalf("a Tapis job exists before its inputs are staged: %v", jobs)
	}
	// The gridmanager repeats a submit whose reply it lost.
	dup, err := classad.Parse(ad.String())
	if err != nil {
		t.Fatal(err)
	}
	again, err := c.Submit(context.Background(), dup)
	if err != nil || again != id {
		t.Fatalf("repeated submit: %q, %v; want %q", again, err, id)
	}

	// The record is private and names the credential without holding it.
	st, err := os.Stat(filepath.Join(state, hash+".staging"))
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Errorf("staging record mode %v", st.Mode().Perm())
	}
	tok, err := e.tapisClient().Tokens.Token(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if rec := readRecord(t, state, hash); strings.Contains(rec, tok) || strings.Contains(rec, "secret") || !strings.Contains(rec, `"state":"staging"`) {
		t.Errorf("staging record: %s", rec)
	}

	g.Open()
	done := waitStatus(t, c, id, blah.StatusCompleted)
	if ec, _ := done.EvaluateAttrInt("ExitCode"); ec != 3 {
		t.Fatalf("ExitCode %d in %v", ec, done)
	}
	if got, _ := os.ReadFile(iwd + "/out"); string(got) != "BIG\n" {
		t.Fatalf("out = %q", got)
	}
	if jobs := e.tapisJobs(t, hash); len(jobs) != 1 {
		t.Fatalf("%d Tapis jobs, want 1: %v", len(jobs), jobs)
	}
	if ents := e.jobDirs(t); len(ents) != 0 {
		t.Errorf("remote job directories left behind: %v", ents)
	}
	if rec := readRecord(t, state, hash); !strings.Contains(rec, `"state":"submitted"`) {
		t.Errorf("staging record after submit: %s", rec)
	}
	b.PruneState(0)
	if _, err := os.Stat(filepath.Join(state, hash+".staging")); !os.IsNotExist(err) {
		t.Errorf("staging record not pruned: %v", err)
	}
}

// A GAHP that stops mid-staging leaves the record; the next one resumes
// the staging, and one Tapis job results however far the first one got.
func TestRestartResumesStaging(t *testing.T) {
	for _, tc := range []struct {
		name  string
		gate  func() *gate
		check func(t *testing.T, e *env, hash string)
	}{
		{"during upload", func() *gate { return newGate(uploadOf("big.dat")) }, func(t *testing.T, e *env, hash string) {
			if jobs := e.tapisJobs(t, hash); len(jobs) != 0 {
				t.Fatalf("a Tapis job exists before its inputs are staged: %v", jobs)
			}
		}},
		{"after the Tapis submit", func() *gate { g := newGate(jobSubmit); g.response = true; return g }, func(t *testing.T, e *env, hash string) {
			if jobs := e.tapisJobs(t, hash); len(jobs) != 1 {
				t.Fatalf("%d Tapis jobs before the restart, want 1", len(jobs))
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			state := t.TempDir()
			g := tc.gate()
			first := e.gated(state, g, backend.Config{})
			iwd := t.TempDir()
			id, err := first.Submit(context.Background(), stagingJob(t, iwd))
			if err != nil {
				t.Fatal(err)
			}
			hash := stagingHash(t, id)
			g.Held(t)
			first.Close() // the GAHP exits
			if rec := readRecord(t, state, hash); !strings.Contains(rec, `"state":"staging"`) {
				t.Fatalf("record after the GAHP stopped: %s", rec)
			}
			tc.check(t, e, hash)

			second := e.gated(state, nil, backend.Config{})
			t.Cleanup(second.Close)
			c := gahp(t, second)
			done := waitStatus(t, c, id, blah.StatusCompleted)
			if ec, _ := done.EvaluateAttrInt("ExitCode"); ec != 3 {
				t.Fatalf("ExitCode %d in %v", ec, done)
			}
			if got, _ := os.ReadFile(iwd + "/out"); string(got) != "BIG\n" {
				t.Fatalf("out = %q", got)
			}
			if jobs := e.tapisJobs(t, hash); len(jobs) != 1 {
				t.Fatalf("%d Tapis jobs, want 1: %v", len(jobs), jobs)
			}
		})
	}
}

// Removing a job whose inputs are uploading stops the upload and leaves
// nothing behind, even when the Tapis job was submitted as it stopped.
func TestCancelDuringStaging(t *testing.T) {
	t.Run("during upload", func(t *testing.T) {
		e := newEnv(t)
		g := newGate(uploadOf("big.dat"))
		state := t.TempDir()
		c := gahp(t, e.gated(state, g, backend.Config{}))
		id, err := c.Submit(context.Background(), stagingJob(t, t.TempDir()))
		if err != nil {
			t.Fatal(err)
		}
		hash := stagingHash(t, id)
		g.Held(t)
		if err := c.Cancel(context.Background(), id); err != nil {
			t.Fatal(err)
		}
		if jobs := e.tapisJobs(t, hash); len(jobs) != 0 {
			t.Errorf("Tapis jobs after cancel: %v", jobs)
		}
		if ents := e.jobDirs(t); len(ents) != 0 {
			t.Errorf("remote job directories left behind: %v", ents)
		}
		statusIs(t, c, id, blah.StatusRemoved)
		if rec := readRecord(t, state, hash); !strings.Contains(rec, `"state":"cancelled"`) {
			t.Errorf("record after cancel: %s", rec)
		}
	})
	t.Run("during the Tapis submit", func(t *testing.T) {
		e := newEnv(t)
		g := newGate(jobSubmit)
		g.response = true
		b := e.gated(t.TempDir(), g, backend.Config{})
		t.Cleanup(b.Close)
		id, err := b.Submit(context.Background(), submitAd(t, t.TempDir(), `Cmd = "/bin/sleep"; StageCmd = false; Arguments = "300"`))
		if err != nil {
			t.Fatal(err)
		}
		hash := stagingHash(t, id)
		g.Held(t)
		if err := b.Cancel(context.Background(), id); err != nil {
			t.Fatal(err)
		}
		jobs := e.tapisJobs(t, hash)
		if len(jobs) != 1 {
			t.Fatalf("%d Tapis jobs, want the one submitted: %v", len(jobs), jobs)
		}
		deadline := time.Now().Add(30 * time.Second)
		for !tapis.IsTerminal(jobs[0].Status) {
			if time.Now().After(deadline) {
				t.Fatalf("Tapis job not cancelled: %v", jobs[0])
			}
			time.Sleep(50 * time.Millisecond)
			jobs = e.tapisJobs(t, hash)
		}
		if jobs[0].Status == tapis.StatusFinished {
			t.Fatalf("Tapis job %s", jobs[0].Status)
		}
	})
}

// A staging that fails in the background holds the job with the reason.
func TestStagingFailureHolds(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cfg    backend.Config
		fail   int
		reason string
	}{
		{"upload refused", backend.Config{}, http.StatusForbidden, "staging inputs failed: uploading"},
		{"staging timeout", backend.Config{SubmitTimeout: time.Second, StagingTimeout: 3 * time.Second}, 0, "TAPIS_GAHP_STAGING_TIMEOUT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			g := newGate(uploadOf("big.dat"))
			g.fail = tc.fail
			c := gahp(t, e.gated(t.TempDir(), g, tc.cfg))
			id, err := c.Submit(context.Background(), stagingJob(t, t.TempDir()))
			if err != nil {
				t.Fatal(err)
			}
			hash := stagingHash(t, id)
			if tc.fail != 0 {
				g.Open()
			}
			ad := waitStatus(t, c, id, blah.StatusHeld)
			if r, _ := ad.EvaluateAttrString("HoldReason"); !strings.Contains(r, tc.reason) {
				t.Fatalf("HoldReason %q, want %q", r, tc.reason)
			}
			if ents := e.jobDirs(t); len(ents) != 0 {
				t.Errorf("remote job directories left behind: %v", ents)
			}
			// The gridmanager cancels a held job.
			if err := c.Cancel(context.Background(), id); err != nil {
				t.Fatal(err)
			}
			if jobs := e.tapisJobs(t, hash); len(jobs) != 0 {
				t.Errorf("Tapis jobs: %v", jobs)
			}
		})
	}
}

// Without its staging record (the state directory was lost), a provisional
// id still finds its Tapis job by the submit-key tag; with neither, the
// job is held.
func TestStagingRecordLost(t *testing.T) {
	e := newEnv(t)
	g := newGate(uploadOf("big.dat"))
	state := t.TempDir()
	first := e.gated(state, g, backend.Config{})
	iwd := t.TempDir()
	id, err := first.Submit(context.Background(), stagingJob(t, iwd))
	if err != nil {
		t.Fatal(err)
	}
	hash := stagingHash(t, id)
	g.Open()
	deadline := time.Now().Add(30 * time.Second)
	for !strings.Contains(readRecord(t, state, hash), `"state":"submitted"`) {
		if time.Now().After(deadline) {
			t.Fatal("staging did not finish")
		}
		time.Sleep(50 * time.Millisecond)
	}
	first.Close()

	if err := os.RemoveAll(state); err != nil {
		t.Fatal(err)
	}
	second := e.gated(state, nil, backend.Config{})
	t.Cleanup(second.Close)
	c2 := gahp(t, second)
	waitStatus(t, c2, id, blah.StatusCompleted)
	if got, _ := os.ReadFile(iwd + "/out"); string(got) != "BIG\n" {
		t.Fatalf("out = %q", got)
	}

	none := "tapis/staging/" + strings.Repeat("0", 40)
	ad := statusIs(t, c2, none, blah.StatusHeld)
	if r, _ := ad.EvaluateAttrString("HoldReason"); !strings.Contains(r, "no record") {
		t.Fatalf("HoldReason %q", r)
	}
	if err := c2.Cancel(context.Background(), none); err != nil {
		t.Fatalf("cancel of an unknown provisional id: %v", err)
	}
}

// A job whose staging fits in the submit deadline gets its Tapis job id,
// as always, and leaves no staging record.
func TestFastSubmitKeepsTapisID(t *testing.T) {
	e := newEnv(t)
	state := t.TempDir()
	c := gahp(t, e.gated(state, nil, backend.Config{SubmitTimeout: time.Minute}))
	id, err := c.Submit(context.Background(), stagingJob(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backend.ParseJobID(id); err != nil || strings.Contains(id, "staging") {
		t.Fatalf("job id %q (%v)", id, err)
	}
	waitStatus(t, c, id, blah.StatusCompleted)
	ents, _ := os.ReadDir(state)
	for _, e := range ents {
		if strings.Contains(e.Name(), ".staging") {
			t.Errorf("staging record %s for a fast submit", e.Name())
		}
	}
}

// Once its Tapis job is submitted, a provisional id is answered from the
// bulk status cache like any other job.
func TestStagedJobUsesBulkStatus(t *testing.T) {
	e := newEnv(t)
	g := newGate(uploadOf("big.dat"))
	state := t.TempDir()
	b := e.gated(state, g, backend.Config{})
	ct := &countingTransport{base: g.base, gets: map[string]int{}}
	g.base = ct // before any request
	c := gahp(t, b)
	iwd := t.TempDir()
	writeFile(t, iwd+"/big.dat", "BIG\n", 0o644)
	id, err := c.Submit(context.Background(), submitAd(t, iwd, `Cmd = "/bin/sleep"; StageCmd = false; Arguments = "300"; TransferInput = "big.dat"`))
	if err != nil {
		t.Fatal(err)
	}
	hash := stagingHash(t, id)
	g.Open()
	waitStatus(t, c, id, blah.StatusRunning)
	time.Sleep(300 * time.Millisecond) // past the cache's single-query window
	jobs, searches := ct.count("job"), ct.count("search")
	for range 10 {
		statusIs(t, c, id, blah.StatusRunning)
		time.Sleep(100 * time.Millisecond)
	}
	if n := ct.count("job") - jobs; n != 0 {
		t.Errorf("%d per-job GETs for 10 polls of a running staged job", n)
	}
	if n := ct.count("search") - searches; n < 1 {
		t.Errorf("no bulk searches for 10 polls over a second")
	}
	if err := c.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if jobs := e.tapisJobs(t, hash); len(jobs) != 1 {
		t.Fatalf("%d Tapis jobs", len(jobs))
	}
}
