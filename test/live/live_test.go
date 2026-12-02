// Package live runs one real job through a real Tapis tenant: a miniature
// HTCondor pool on this machine, the gridmanager driving tapis_gahp, and
// the job running under Slurm on the execution system. It costs allocation
// time, so it runs only when asked:
//
//	TAPIS_LIVE_BASE_URL=https://tacc.tapis.io \
//	TAPIS_LIVE_SYSTEM=stampede3-<you> \
//	TAPIS_LIVE_APP=htcondor-runner-<you> \
//	TAPIS_LIVE_PROJECT=<charge code> \
//	TAPIS_LIVE_QUEUE=skx-dev \
//	TAPIS_LIVE_CPUS=48 \
//	go test -v -timeout 3h ./test/live
//
// The credential is ~/.tapis/credential.json (htcondor-tapis login), or
// TAPIS_LIVE_CREDENTIAL_FILE. Setup: docs/tacc.md.
package live

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	htcondor "github.com/htcondor/golang-htcondor"

	"github.com/bbockelm/tapis-gahp/internal/testenv"
)

func env(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Skipf("%s not set; this test submits a real job (see the package comment)", name)
	}
	return v
}

func TestHelloOnTheExecutionSystem(t *testing.T) {
	base := env(t, "TAPIS_LIVE_BASE_URL")
	system := env(t, "TAPIS_LIVE_SYSTEM")
	app := env(t, "TAPIS_LIVE_APP")
	project := env(t, "TAPIS_LIVE_PROJECT")
	queue := os.Getenv("TAPIS_LIVE_QUEUE")
	if queue == "" {
		queue = "skx-dev"
	}
	cpus := os.Getenv("TAPIS_LIVE_CPUS")
	if cpus == "" {
		cpus = "48" // a whole skx node, which Stampede3 charges anyway
	}
	cred := os.Getenv("TAPIS_LIVE_CREDENTIAL_FILE")
	if cred == "" {
		home, _ := os.UserHomeDir()
		cred = filepath.Join(home, ".tapis", "credential.json")
	}
	if _, err := exec.LookPath("condor_gridmanager"); err != nil {
		t.Skip("condor_gridmanager not found in PATH")
	}

	bin := t.TempDir()
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/tapis_gahp")
	cmd.Dir = testenv.ModuleRoot()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	state := t.TempDir()
	// As the docs assume: the access point sets only TAPIS_GAHP, and the
	// job names its tenant, credential, system and app.
	h := htcondor.SetupCondorHarnessWithConfig(t, fmt.Sprintf(`
DAEMON_LIST = MASTER, COLLECTOR, SCHEDD
TAPIS_GAHP = %s
TAPIS_GAHP_STATE_DIR = %s
TAPIS_GAHP_LOG = $(LOG)/TapisGahpLog
TAPIS_GAHP_DEBUG = true
GRIDMANAGER_JOB_PROBE_INTERVAL = 10
GRIDMANAGER_DEBUG = D_FULLDEBUG
`, filepath.Join(bin, "tapis_gahp"), state))
	t.Cleanup(func() {
		for _, name := range []string{"TapisGahpLog", "SchedLog"} {
			if data, err := os.ReadFile(filepath.Join(h.GetLogDir(), name)); err == nil {
				if len(data) > 30000 {
					data = data[len(data)-30000:]
				}
				t.Logf("==== %s ====\n%s", name, data)
			}
		}
		files, _ := filepath.Glob(filepath.Join(h.GetLogDir(), "GridmanagerLog*"))
		for _, f := range files {
			data, _ := os.ReadFile(f)
			if len(data) > 20000 {
				data = data[len(data)-20000:]
			}
			t.Logf("==== %s ====\n%s", filepath.Base(f), data)
		}
	})

	dir := t.TempDir()
	write := func(name, s string, mode os.FileMode) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(s), mode); err != nil {
			t.Fatal(err)
		}
	}
	write("hello.sh", `#!/bin/sh
echo "hello from $(hostname) at $(date -u +%FT%TZ)"
echo "slurm job ${SLURM_JOB_ID:-none} on ${SLURM_JOB_PARTITION:-?}, $(nproc) cpus"
echo "args: $*"
tr a-z A-Z < input.txt > result.txt
exit 0
`, 0o755)
	write("input.txt", "sent from the access point\n", 0o644)
	write("hello.sub", fmt.Sprintf(`universe = grid
grid_resource = batch tapis
executable = hello.sh
arguments = "first 'second arg'"
transfer_input_files = input.txt
transfer_output_files = result.txt
output = hello.out
error = hello.err
log = hello.log
batch_queue = %s
batch_project = %s
batch_runtime = 600
+remote_RequestCpus = %s
+remote_TapisBaseUrl      = "%s"
+remote_TapisTokenFile    = "%s"
+remote_TapisExecSystemId = "%s"
+remote_TapisAppId        = "%s"
queue
`, queue, project, cpus, base, cred, system, app), 0o644)

	run := func(name string, args ...string) string {
		c := exec.Command(name, args...)
		c.Dir = dir
		c.Env = append(os.Environ(), "CONDOR_CONFIG="+h.GetConfigFile())
		out, err := c.CombinedOutput()
		if err != nil {
			t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	out := run("condor_submit", "hello.sub")
	if !regexp.MustCompile(`submitted to cluster \d+`).MatchString(out) {
		t.Fatalf("condor_submit: %s", out)
	}

	deadline := time.Now().Add(150 * time.Minute)
	logPath := filepath.Join(dir, "hello.log")
	last := ""
	for {
		data, _ := os.ReadFile(logPath)
		s := string(data)
		if s != last {
			t.Logf("user log now:\n%s", s[len(last):])
			last = s
		}
		if strings.Contains(s, "\n005 (") || strings.HasPrefix(s, "005 (") {
			break
		}
		if strings.Contains(s, "\n012 (") || strings.HasPrefix(s, "012 (") {
			t.Fatalf("job held:\n%s\nHoldReason: %s", s, run("condor_q", "-af", "HoldReason"))
		}
		if time.Now().After(deadline) {
			t.Fatalf("job did not finish in time; GridJobId: %s", run("condor_q", "-af", "GridJobId", "JobStatus"))
		}
		time.Sleep(15 * time.Second)
	}
	if !strings.Contains(last, "(return value 0)") {
		t.Fatalf("job did not exit 0:\n%s", last)
	}
	stdout, _ := os.ReadFile(filepath.Join(dir, "hello.out"))
	stderr, _ := os.ReadFile(filepath.Join(dir, "hello.err"))
	result, _ := os.ReadFile(filepath.Join(dir, "result.txt"))
	t.Logf("stdout:\n%s\nstderr:\n%s", stdout, stderr)
	if !strings.Contains(string(stdout), "args: first second arg") {
		t.Errorf("stdout %q", stdout)
	}
	if !strings.Contains(string(stdout), ", "+cpus+" cpus") {
		t.Errorf("the job did not get the %s CPUs it asked for: %q", cpus, stdout)
	}
	if string(result) != "SENT FROM THE ACCESS POINT\n" {
		t.Errorf("result.txt %q", result)
	}
}
