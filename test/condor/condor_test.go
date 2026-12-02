// Package condor_test runs tapis_gahp under a real, miniature HTCondor
// pool (golang-htcondor's test harness: master, collector, schedd and
// credd), with condor_gridmanager driving the GAHP and minitapis standing
// in for Tapis. It skips when HTCondor is not installed.
package condor_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	htcondor "github.com/htcondor/golang-htcondor"

	"github.com/bbockelm/tapis-gahp/internal/testenv"
	"github.com/bbockelm/tapis-gahp/minitapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
	"github.com/bbockelm/tapis-gahp/tapiscred/credd"
)

// pool is a mini HTCondor with tapis_gahp configured.
type pool struct {
	t        *testing.T
	h        *htcondor.CondorTestHarness
	tenant   *testenv.Tenant
	bin      string // built tapis_gahp and htcondor-tapis
	oauthDir string // SEC_CREDENTIAL_DIRECTORY_OAUTH
	stateDir string // TAPIS_GAHP_STATE_DIR
	home     string // HOME and ~/.tapis for htcondor-tapis
}

// build compiles the module's commands into a temporary directory.
func build(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	cmd := exec.Command("go", "build", "-o", dir, "./cmd/tapis_gahp", "./cmd/htcondor-tapis")
	cmd.Dir = testenv.ModuleRoot()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return dir
}

func newPool(t *testing.T, extra string) *pool {
	t.Helper()
	if _, err := exec.LookPath("condor_gridmanager"); err != nil {
		t.Skip("condor_gridmanager not found in PATH")
	}
	if _, err := exec.LookPath("condor_credd"); err != nil {
		t.Skip("condor_credd not found in PATH")
	}
	p := &pool{t: t, bin: build(t), home: t.TempDir()}
	p.tenant = testenv.New(t, minitapis.Config{StepDelay: 5 * time.Millisecond})

	// Not t.TempDir: the credd writes here as the daemons wind down.
	root, err := os.MkdirTemp("", "tapis-gahp-pool-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	p.oauthDir = filepath.Join(root, "oauth_credentials")
	p.stateDir = filepath.Join(root, "gahp_state")
	for _, d := range []string{p.oauthDir, p.stateDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	p.h = htcondor.SetupCondorHarnessWithConfig(t, fmt.Sprintf(`
DAEMON_LIST = MASTER, COLLECTOR, SCHEDD, CREDD
SEC_CREDENTIAL_DIRECTORY_OAUTH = %s

# grid_resource = batch tapis runs tapis_gahp; nothing else is changed.
TAPIS_GAHP = %s
TAPIS_GAHP_BASE_URL = %s
TAPIS_GAHP_EXEC_SYSTEM = hpc
TAPIS_GAHP_APP_ID = htcondor-runner
TAPIS_GAHP_APP_VERSION = 1.0
TAPIS_GAHP_STATE_DIR = %s
TAPIS_GAHP_LOG = $(LOG)/TapisGahpLog
TAPIS_GAHP_DEBUG = true
TAPIS_GAHP_STATUS_CACHE_TTL = 1
# The GAHP runs as this user, whose real ~/.tapis must stay out of tests.
TAPIS_GAHP_USER_DIR = %s/.tapis

GRIDMANAGER_JOB_PROBE_INTERVAL = 1
GRIDMANAGER_JOB_PROBE_RATE = 50
GRIDMANAGER_RESOURCE_PROBE_INTERVAL = 5
GRIDMANAGER_DEBUG = D_FULLDEBUG
CREDD_DEBUG = D_FULLDEBUG D_SECURITY
%s
`, p.oauthDir, filepath.Join(p.bin, "tapis_gahp"), p.tenant.URL, p.stateDir, p.home, extra))
	t.Cleanup(func() {
		if t.Failed() {
			p.dumpLogs()
		}
	})
	return p
}

func (p *pool) env() []string {
	return append(os.Environ(),
		"CONDOR_CONFIG="+p.h.GetConfigFile(),
		"HOME="+p.home,
		"TAPIS_CREDENTIAL_FILE="+filepath.Join(p.home, ".tapis", "credential.json"),
	)
}

// run runs a command against the pool and returns its stdout.
func (p *pool) run(dir, name string, args ...string) string {
	p.t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = p.env()
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		p.t.Fatalf("%s %s: %v\nstdout: %s\nstderr: %s", name, strings.Join(args, " "), err, out, stderr.String())
	}
	return string(out)
}

func (p *pool) dumpLogs() {
	files, _ := filepath.Glob(filepath.Join(p.h.GetLogDir(), "*"))
	for _, f := range files {
		base := filepath.Base(f)
		if !strings.HasPrefix(base, "Gridmanager") && base != "TapisGahpLog" && base != "CreddLog" && base != "SchedLog" {
			continue
		}
		data, _ := os.ReadFile(f)
		if len(data) > 20000 {
			data = data[len(data)-20000:]
		}
		p.t.Logf("==== %s ====\n%s", base, data)
	}
}

// submit queues one job from dir and returns its cluster id.
func (p *pool) submit(dir, subFile string) string {
	p.t.Helper()
	out := p.run(dir, "condor_submit", subFile)
	m := regexp.MustCompile(`submitted to cluster (\d+)`).FindStringSubmatch(out)
	if m == nil {
		p.t.Fatalf("condor_submit output: %s", out)
	}
	return m[1]
}

// waitEvent waits until the job's user log has more than n events of the
// given code (e.g. "012" for held) and returns the log.
func (p *pool) waitEvent(logPath, code string, n int, timeout time.Duration) string {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	re := regexp.MustCompile(`(?m)^` + code + ` \(`)
	for {
		data, _ := os.ReadFile(logPath)
		if len(re.FindAllIndex(data, -1)) > n {
			return string(data)
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("no event %s in %s after %v; log:\n%s", code, logPath, timeout, data)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// waitStatus waits until the schedd reports JobStatus want for the job.
// The gridmanager writes user-log events before it updates the schedd.
func (p *pool) waitStatus(dir, cluster, want string, timeout time.Duration) {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got := strings.TrimSpace(p.run(dir, "condor_q", cluster, "-af", "JobStatus"))
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("job %s has JobStatus %q, want %s", cluster, got, want)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func (p *pool) creddStore() *credd.Store {
	p.t.Helper()
	cfg, err := p.h.GetConfig()
	if err != nil {
		p.t.Fatal(err)
	}
	return &credd.Store{Config: cfg}
}

func writeFile(t *testing.T, p, s string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(p, []byte(s), mode); err != nil {
		t.Fatal(err)
	}
}

// grepTree reports the files under root whose contents include secret.
func grepTree(root, secret string) []string {
	var hits []string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if data, err := os.ReadFile(path); err == nil && strings.Contains(string(data), secret) {
			hits = append(hits, path)
		}
		return nil
	})
	return hits
}

// TestCreddCredential is the credd-only flow: a job submitted before the
// user stores a credential is held with instructions; the user runs
// `htcondor-tapis login --credd`, releases the job, and it runs, with the GAHP
// refreshing the credential (its access token was revoked) and writing it
// back to the credd. No credential ever lands on disk as the user.
func TestCreddCredential(t *testing.T) {
	// The submit requirement docs/admin.md recommends.
	p := newPool(t, `TAPIS_GAHP_USE_CREDD = true
SUBMIT_REQUIREMENT_NAMES = $(SUBMIT_REQUIREMENT_NAMES) NoTapisCredential
SUBMIT_REQUIREMENT_NoTapisCredential = ! stringListMember("tapisgahp", OAuthServicesNeeded ?: "")
SUBMIT_REQUIREMENT_NoTapisCredential_REASON = "The Tapis credential cannot be sent to jobs."`)

	iwd := t.TempDir()
	writeFile(t, filepath.Join(iwd, "job.sh"), "#!/bin/sh\necho \"$1 $(cat input.txt)\" > result.txt\necho ran\n", 0o755)
	writeFile(t, filepath.Join(iwd, "input.txt"), "from the access point", 0o644)
	writeFile(t, filepath.Join(iwd, "job.sub"), `universe = grid
grid_resource = batch tapis
executable = job.sh
arguments = hello
transfer_input_files = input.txt
transfer_output_files = result.txt
output = job.out
error = job.err
log = job.log
queue
`, 0o644)
	logPath := filepath.Join(iwd, "job.log")

	// 1. No credential yet: the job is held, and the reason says what to do.
	cluster := p.submit(iwd, "job.sub")
	held := p.waitEvent(logPath, "012", 0, 2*time.Minute)
	if !strings.Contains(held, "no Tapis credential in the credd (service tapisgahp); store one with `htcondor-tapis login --credd`") {
		t.Fatalf("hold reason does not say how to store a credential:\n%s", held)
	}

	// 2. The user stores a credential in the credd (the password grant
	// from a file, as in CI; people use the device flow).
	writeFile(t, filepath.Join(p.home, "pw"), "secret\n", 0o600)
	p.run(iwd, filepath.Join(p.bin, "htcondor-tapis"), "login", "--credd",
		"--base-url", p.tenant.URL, "--username", "alice", "--password-file", filepath.Join(p.home, "pw"))
	if _, err := os.Stat(filepath.Join(p.home, ".tapis", "credential.json")); !os.IsNotExist(err) {
		t.Fatalf("login --credd wrote a credential file (stat: %v)", err)
	}
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	usePath := filepath.Join(p.oauthDir, me.Username, credd.DefaultService+".use")
	st, err := os.Stat(usePath)
	if err != nil {
		t.Fatalf("credd did not store the credential: %v", err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("%s has mode %v", usePath, st.Mode())
	}
	show := p.run(iwd, filepath.Join(p.bin, "htcondor-tapis"), "show", "--credd")
	if !strings.Contains(show, "alice") || !strings.Contains(show, "credd") {
		t.Fatalf("htcondor-tapis show --credd: %s", show)
	}

	ctx := context.Background()
	store := p.creddStore()
	stored, err := store.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Revoke the stored access token: the GAHP must notice, refresh, and
	// write the new token back to the credd.
	if err := p.tenant.RevokeToken(stored.AccessToken); err != nil {
		t.Fatal(err)
	}

	// 3. Release: the job runs and its output comes back.
	p.waitStatus(iwd, cluster, "5", time.Minute)
	p.run(iwd, "condor_release", cluster)
	done := p.waitEvent(logPath, "005", 0, 3*time.Minute)
	if !strings.Contains(done, "Normal termination (return value 0)") {
		t.Fatalf("job did not succeed:\n%s", done)
	}
	result, err := os.ReadFile(filepath.Join(iwd, "result.txt"))
	if err != nil || strings.TrimSpace(string(result)) != "hello from the access point" {
		t.Fatalf("result.txt = %q, %v", result, err)
	}

	after, err := store.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.AccessToken == stored.AccessToken {
		t.Fatal("the GAHP did not write the refreshed credential back to the credd")
	}

	// The credential exists only in the credd's directory.
	for _, secret := range []string{after.RefreshToken, after.AccessToken, after.ClientKey} {
		for _, root := range []string{p.home, iwd, p.stateDir, p.h.GetLogDir(), p.h.GetSpoolDir()} {
			if hits := grepTree(root, secret); len(hits) > 0 {
				t.Errorf("a credential secret was written outside the credd: %v", hits)
			}
		}
	}

	// A job asking for the credential in its sandbox is refused.
	writeFile(t, filepath.Join(iwd, "leak.sub"), `executable = job.sh
+OAuthServicesNeeded = "scitokens,tapisgahp"
queue
`, 0o644)
	cmd := exec.Command("condor_submit", "leak.sub")
	cmd.Dir, cmd.Env = iwd, p.env()
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "cannot be sent to jobs") {
		t.Fatalf("job requesting the tapisgahp credential was not refused (%v):\n%s", err, out)
	}

	// 4. revoke --credd removes it from the credd.
	p.run(iwd, filepath.Join(p.bin, "htcondor-tapis"), "revoke", "--credd")
	if _, err := store.Load(ctx); err == nil {
		t.Fatal("credential still in the credd after revoke")
	} else if !strings.Contains(err.Error(), "no Tapis credential") {
		t.Fatalf("after revoke: %v", err)
	}
}

// TestFileCredential is the original, file-based mode under the same pool:
// the GAHP refreshes the bundle file in place.
func TestFileCredential(t *testing.T) {
	home := t.TempDir()
	credPath := filepath.Join(home, ".tapis", "credential.json")
	p := newPool(t, "TAPIS_GAHP_CREDENTIAL_FILE = "+credPath)
	p.home = home

	writeFile(t, filepath.Join(home, "pw"), "secret\n", 0o600)
	p.run(home, filepath.Join(p.bin, "htcondor-tapis"), "login",
		"--base-url", p.tenant.URL, "--username", "alice", "--password-file", filepath.Join(home, "pw"))
	before, err := tapiscred.Load(credPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.tenant.RevokeToken(before.AccessToken); err != nil {
		t.Fatal(err)
	}

	iwd := t.TempDir()
	writeFile(t, filepath.Join(iwd, "job.sh"), "#!/bin/sh\necho done > result.txt\n", 0o755)
	writeFile(t, filepath.Join(iwd, "job.sub"), `universe = grid
grid_resource = batch tapis
executable = job.sh
transfer_output_files = result.txt
log = job.log
queue
`, 0o644)
	p.submit(iwd, "job.sub")
	done := p.waitEvent(filepath.Join(iwd, "job.log"), "005", 0, 3*time.Minute)
	if !strings.Contains(done, "Normal termination (return value 0)") {
		t.Fatalf("job did not succeed:\n%s", done)
	}
	after, err := tapiscred.Load(credPath)
	if err != nil {
		t.Fatal(err)
	}
	if after.AccessToken == before.AccessToken {
		t.Fatal("the GAHP did not refresh the revoked token in the bundle file")
	}
}

// A GlideinWMS factory's GAHP: no tenant or credential of its own. Each
// job names its tenant, its frontend's credential in the credd (by handle)
// and its staging directory.
func TestFactoryPerJobCredential(t *testing.T) {
	p := newPool(t, "TAPIS_GAHP_BASE_URL =\nTAPIS_GAHP_STAGING_DIR =")
	writeFile(t, filepath.Join(p.home, "pw"), "secret\n", 0o600)
	p.run(p.home, filepath.Join(p.bin, "htcondor-tapis"), "login", "--credd", "--credd-handle", "frontend_a",
		"--base-url", p.tenant.URL, "--username", "alice", "--password-file", filepath.Join(p.home, "pw"))
	if out := p.run(p.home, filepath.Join(p.bin, "htcondor-tapis"), "show", "--credd", "--credd-handle", "frontend_a"); !strings.Contains(out, p.tenant.URL) {
		t.Fatalf("show: %s", out)
	}

	iwd := t.TempDir()
	writeFile(t, filepath.Join(iwd, "job.sh"), "#!/bin/sh\necho factory > result.txt\n", 0o755)
	writeFile(t, filepath.Join(iwd, "job.sub"), `universe = grid
grid_resource = batch tapis
executable = job.sh
transfer_output_files = result.txt
log = job.log
+remote_TapisBaseUrl = "`+p.tenant.URL+`"
+remote_TapisCreddHandle = "frontend_a"
+remote_TapisStagingDir = "factory/entry_a"
queue
`, 0o644)
	cl := p.submit(iwd, "job.sub")
	done := p.waitEvent(filepath.Join(iwd, "job.log"), "005", 0, 3*time.Minute)
	if !strings.Contains(done, "Normal termination (return value 0)") {
		t.Fatalf("job did not succeed:\n%s", done)
	}
	if got, _ := os.ReadFile(filepath.Join(iwd, "result.txt")); string(got) != "factory\n" {
		t.Fatalf("result %q", got)
	}
	_ = cl

	// A job naming a handle nobody stored is held with the reason.
	writeFile(t, filepath.Join(iwd, "nohandle.sub"), `universe = grid
grid_resource = batch tapis
executable = job.sh
log = nohandle.log
+remote_TapisBaseUrl = "`+p.tenant.URL+`"
+remote_TapisCreddHandle = "frontend_missing"
queue
`, 0o644)
	cl = p.submit(iwd, "nohandle.sub")
	p.waitEvent(filepath.Join(iwd, "nohandle.log"), "012", 0, 3*time.Minute)
	p.waitStatus(iwd, cl, "5", time.Minute)
	if reason := strings.TrimSpace(p.run(iwd, "condor_q", cl, "-af", "HoldReason")); !strings.Contains(reason, "handle frontend_missing") || !strings.Contains(reason, "--credd-handle frontend_missing") {
		t.Fatalf("HoldReason %q", reason)
	}
}

// The documented path, assuming nothing of the administrator but
// TAPIS_GAHP: the user logs in, runs setup, submits the submit file setup
// printed, and verify finds nothing wrong.
func TestSubmitFileFromSetup(t *testing.T) {
	p := newPool(t, "TAPIS_GAHP_BASE_URL =\nTAPIS_GAHP_EXEC_SYSTEM =\nTAPIS_GAHP_APP_ID =\nTAPIS_GAHP_APP_VERSION =\nTAPIS_GAHP_STAGING_DIR =")
	cli := filepath.Join(p.bin, "htcondor-tapis")
	writeFile(t, filepath.Join(p.home, "pw"), "secret\n", 0o600)
	p.run(p.home, cli, "login", "--base-url", p.tenant.URL, "--username", "alice", "--password-file", filepath.Join(p.home, "pw"))
	sub := p.run(p.home, cli, "setup", "--host", "localhost", "--root", "/scratch/alice", "--system", "mine", "--project", "TG-0001")
	// The job names no credential, system or app: the GAHP finds the
	// owner's login and what setup recorded.
	for _, want := range []string{`#   +remote_TapisExecSystemId = "mine"`, `#   +remote_TapisAppId        = "htcondor-runner-alice"`,
		"batch_project = TG-0001", "queue\n"} {
		if !strings.Contains(sub, want) {
			t.Fatalf("setup's submit file lacks %q:\n%s", want, sub)
		}
	}
	for _, line := range strings.Split(sub, "\n") {
		if strings.HasPrefix(line, "+remote_Tapis") {
			t.Fatalf("setup's submit file names %q itself:\n%s", line, sub)
		}
	}
	iwd := t.TempDir()
	writeFile(t, filepath.Join(iwd, "hello.sub"), sub, 0o644)
	p.submit(iwd, "hello.sub")
	done := p.waitEvent(filepath.Join(iwd, "hello.log"), "005", 0, 3*time.Minute)
	if !strings.Contains(done, "Normal termination (return value 0)") {
		t.Fatalf("job did not succeed:\n%s", done)
	}
	if out, _ := os.ReadFile(filepath.Join(iwd, "hello.out")); len(strings.TrimSpace(string(out))) == 0 {
		t.Fatal("hello.out is empty")
	}
	if out := p.run(p.home, cli, "verify"); strings.Contains(out, "FAIL") {
		t.Fatalf("verify:\n%s", out)
	}
}

// A credd credential named by the job alone: no TAPIS_GAHP_USE_CREDD and no
// tenant in the configuration, as docs/admin.md shows it.
func TestCreddCredentialNamedByTheJob(t *testing.T) {
	p := newPool(t, "TAPIS_GAHP_BASE_URL =")
	writeFile(t, filepath.Join(p.home, "pw"), "secret\n", 0o600)
	p.run(p.home, filepath.Join(p.bin, "htcondor-tapis"), "login", "--credd",
		"--base-url", p.tenant.URL, "--username", "alice", "--password-file", filepath.Join(p.home, "pw"))
	iwd := t.TempDir()
	writeFile(t, filepath.Join(iwd, "job.sub"), `universe = grid
grid_resource = batch tapis
executable = /bin/echo
transfer_executable = false
arguments = from-the-credd
output = job.out
log = job.log
+remote_TapisBaseUrl      = "`+p.tenant.URL+`"
+remote_TapisCreddService = "tapisgahp"
+remote_TapisExecSystemId = "hpc"
+remote_TapisAppId        = "htcondor-runner"
queue
`, 0o644)
	p.submit(iwd, "job.sub")
	done := p.waitEvent(filepath.Join(iwd, "job.log"), "005", 0, 3*time.Minute)
	if !strings.Contains(done, "Normal termination (return value 0)") {
		t.Fatalf("job did not succeed:\n%s", done)
	}
	if got, _ := os.ReadFile(filepath.Join(iwd, "job.out")); string(got) != "from-the-credd\n" {
		t.Fatalf("job.out %q", got)
	}
}

// htcondor-tapis test drives the built tapis_gahp itself (no HTCondor
// daemons) through a job against minitapis, after login and setup.
func TestCLITestCommand(t *testing.T) {
	bin := build(t)
	tn := testenv.New(t, minitapis.Config{StepDelay: 5 * time.Millisecond})
	home := t.TempDir()
	env := append(os.Environ(), "HOME="+home, "TAPIS_CREDENTIAL_FILE="+filepath.Join(home, ".tapis", "credential.json"), "CONDOR_CONFIG=/dev/null")
	run := func(args ...string) string {
		t.Helper()
		cmd := exec.Command(filepath.Join(bin, "htcondor-tapis"), args...)
		cmd.Env = env
		cmd.Dir = home
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("htcondor-tapis %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	writeFile(t, filepath.Join(home, "pw"), "secret\n", 0o600)
	run("login", "--base-url", tn.URL, "--username", "alice", "--password-file", filepath.Join(home, "pw"))
	run("setup", "--host", "localhost", "--root", "/scratch/alice", "--system", "mine")
	out := run("test", "--gahp", filepath.Join(bin, "tapis_gahp"), "--timeout", "3m")
	t.Logf("htcondor-tapis test:\n%s", out)
	for _, want := range []string{"credential: alice on", "system mine, app htcondor-runner-alice", "ping: ok", "submitted: tapis/", "completed", "ran on ", "test passed"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
}
