// Package annex holds the annex glidein, glidein.sh; these tests check it
// without starting HTCondor.
package annex

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestGlideinSyntax(t *testing.T) {
	if out, err := exec.Command("bash", "-n", "glidein.sh").CombinedOutput(); err != nil {
		t.Fatalf("bash -n: %v\n%s", err, out)
	}
	if out, err := exec.Command("sh", "-n", "probe.sh").CombinedOutput(); err != nil {
		t.Fatalf("sh -n probe.sh: %v\n%s", err, out)
	}
	if _, err := exec.LookPath("shellcheck"); err != nil {
		t.Log("shellcheck not found; skipping it")
		return
	}
	if out, err := exec.Command("shellcheck", "glidein.sh", "probe.sh").CombinedOutput(); err != nil {
		t.Fatalf("shellcheck: %v\n%s", err, out)
	}
}

// dryRun runs glidein.sh --dry-run with args and env, and returns the
// configuration directory.
func dryRun(t *testing.T, env []string, args ...string) (string, string, error) {
	t.Helper()
	dir := t.TempDir()
	tok := filepath.Join(dir, "idtoken")
	if err := os.WriteFile(tok, []byte("header.payload.signature\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "out")
	cmd := exec.Command("bash", append([]string{"glidein.sh", "--token", tok, "--dry-run", out,
		"--tarball-url", "https://example.org/condor.tar.gz"}, args...)...)
	// No SLURM_* from the environment running the test.
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir}, env...)
	var b bytes.Buffer
	cmd.Stdout, cmd.Stderr = &b, &b
	err := cmd.Run()
	return out, b.String(), err
}

func read(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestGlideinDryRun(t *testing.T) {
	end := time.Now().Add(2 * time.Hour).Unix()
	out, log, err := dryRun(t, []string{"SLURM_JOB_END_TIME=" + strconv.FormatInt(end, 10), "SLURM_CPUS_ON_NODE=1", "SLURM_JOB_ID=1234"},
		"--schedd", "ap.example.edu", "--pool", "cm.example.edu:9618", "--owner", "alice", "--idle", "600")
	if err != nil {
		t.Fatalf("%v\n%s", err, log)
	}
	base := read(t, filepath.Join(out, "config.d", "00-annex-glidein-base"))
	inst := read(t, filepath.Join(out, "config.d", "20-annex-glidein-instance"))
	node := read(t, filepath.Join(out, "config.d", "30-annex-node"))
	for _, want := range []string{
		"STARTD_DIRECT_ATTACH_SCHEDD_NAME = $(ANNEX_GLIDEIN_SCHEDD_NAME)",
		"STARTD_DIRECT_ATTACH_SCHEDD_POOL = $(ANNEX_GLIDEIN_COLLECTOR)",
		"CCB_ADDRESS = $(ANNEX_GLIDEIN_CCB)",
		"MASTER.COLLECTOR_HOST =\n",
		"SEC_CLIENT_AUTHENTICATION_METHODS = IDTOKENS",
		"SEC_TOKEN_DIRECTORY = $(LOCAL_DIR)/tokens.d",
		`START = $(START) && stringListMember( Owner, "$(ANNEX_GLIDEIN_OWNERS)" )`,
		"STARTD_NOCLAIM_SHUTDOWN = $(ANNEX_GLIDEIN_IDLE)",
	} {
		if !strings.Contains(base, want) {
			t.Errorf("00-annex-glidein-base lacks %q", want)
		}
	}
	for _, want := range []string{
		"ANNEX_GLIDEIN_COLLECTOR = cm.example.edu:9618", "ANNEX_GLIDEIN_CCB = cm.example.edu:9618",
		"ANNEX_GLIDEIN_OWNERS = alice", "ANNEX_GLIDEIN_SCHEDD_NAME = ap.example.edu",
		"ANNEX_GLIDEIN_JOB_NAME = tapis-alice", "ANNEX_GLIDEIN_REQUEST_ID = 1234", "ANNEX_GLIDEIN_IDLE = 600",
		"ANNEX_GLIDEIN_TARGET = (TARGET.TargetAnnexName =?= undefined || MY.AnnexName == TARGET.TargetAnnexName)",
	} {
		if !strings.Contains(inst, want+"\n") {
			t.Errorf("20-annex-glidein-instance lacks %q:\n%s", want, inst)
		}
	}
	stop := end - 300
	for _, want := range []string{fmt.Sprintf("MASTER.DAEMON_SHUTDOWN_FAST = time() > %d", stop), fmt.Sprintf("DaemonStopTime = %d", stop)} {
		if !strings.Contains(node, want+"\n") {
			t.Errorf("30-annex-node lacks %q:\n%s", want, node)
		}
	}
	// The whole node: Slurm's one core (what Tapis asks for) is not the
	// node's size, so HTCondor counts the cores.
	if strings.Contains(node, "NUM_CPUS") {
		t.Errorf("30-annex-node limits the cores:\n%s", node)
	}
	tokPath := filepath.Join(out, "tokens.d", "ap.idtoken")
	st, err := os.Stat(tokPath)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("token %v %v", st, err)
	}
	if read(t, tokPath) != "header.payload.signature\n" {
		t.Error("the token was not copied intact")
	}
	if !strings.Contains(log, "https://example.org/condor.tar.gz") {
		t.Errorf("log: %s", log)
	}
	checkWithCondor(t, out)
}

// checkWithCondor reads the configuration with condor_config_val, when
// HTCondor is installed.
func checkWithCondor(t *testing.T, dir string) {
	t.Helper()
	ccv, err := exec.LookPath("condor_config_val")
	if err != nil {
		t.Log("condor_config_val not found; not parsing the configuration with HTCondor")
		return
	}
	cfg := filepath.Join(dir, "condor_config")
	if err := os.WriteFile(cfg, []byte("LOCAL_DIR = "+dir+"\nLOCAL_CONFIG_DIR = "+dir+"/config.d\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	get := func(args ...string) string {
		cmd := exec.Command(ccv, args...)
		cmd.Env = []string{"CONDOR_CONFIG=" + cfg, "PATH=" + os.Getenv("PATH")}
		out, _ := cmd.CombinedOutput()
		return strings.TrimSpace(string(out))
	}
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"STARTD_DIRECT_ATTACH_SCHEDD_NAME"}, "ap.example.edu"},
		{[]string{"-subsystem", "startd", "COLLECTOR_HOST"}, "cm.example.edu:9618"},
		{[]string{"-subsystem", "startd", "START"}, `stringListMember( Owner, "alice" )`},
		{[]string{"-subsystem", "master", "COLLECTOR_HOST"}, "Not defined"},
		{[]string{"-subsystem", "master", "DAEMON_SHUTDOWN_FAST"}, "time() > "},
		{[]string{"SEC_DEFAULT_AUTHENTICATION_METHODS"}, "IDTOKENS"},
	} {
		if got := get(c.args...); !strings.Contains(got, c.want) {
			t.Errorf("condor_config_val %v = %q, want %q", c.args, got, c.want)
		}
	}
}

func TestGlideinOptions(t *testing.T) {
	out, log, err := dryRun(t, nil, "--schedd", "ap", "--pool", "cm", "--ccb", "annex-cm:9619", "--owner", "bob",
		"--annex-name", "my-annex", "--require-target", "--lifetime", "3600", "--cpus", "8", "--memory", "16000")
	if err != nil {
		t.Fatalf("%v\n%s", err, log)
	}
	inst := read(t, filepath.Join(out, "config.d", "20-annex-glidein-instance"))
	for _, want := range []string{"ANNEX_GLIDEIN_CCB = annex-cm:9619", "ANNEX_GLIDEIN_COLLECTOR = cm", "ANNEX_GLIDEIN_JOB_NAME = my-annex",
		"ANNEX_GLIDEIN_TARGET = MY.AnnexName == TARGET.TargetAnnexName"} {
		if !strings.Contains(inst, want+"\n") {
			t.Errorf("lacks %q:\n%s", want, inst)
		}
	}
	node := read(t, filepath.Join(out, "config.d", "30-annex-node"))
	for _, want := range []string{"NUM_CPUS = 8", "MEMORY = 16000", "MASTER.DAEMON_SHUTDOWN_FAST = time() > "} {
		if !strings.Contains(node, want) {
			t.Errorf("lacks %q:\n%s", want, node)
		}
	}
}

func TestGlideinRefuses(t *testing.T) {
	good := []string{"--schedd", "ap", "--pool", "cm", "--owner", "alice"}
	with := func(k, v string) []string {
		args := append([]string(nil), good...)
		for i := 0; i < len(args); i += 2 {
			if args[i] == k {
				args[i+1] = v
				return args
			}
		}
		return append(args, k, v)
	}
	for name, args := range map[string][]string{
		"no schedd":       good[2:],
		"quote in owner":  with("--owner", `al"ice`),
		"space in pool":   with("--pool", "cm example"),
		"macro in schedd": with("--schedd", "$(FOO)"),
		"bad idle":        with("--idle", "ten"),
		"unknown option":  with("--frobnicate", "1"),
		"ends too soon":   with("--lifetime", "200"),
		"missing value":   append(append([]string(nil), good...), "--cpus"),
	} {
		if _, log, err := dryRun(t, nil, args...); err == nil {
			t.Errorf("%s: accepted\n%s", name, log)
		}
	}
	// No token.
	cmd := exec.Command("bash", "glidein.sh", "--schedd", "ap", "--pool", "cm", "--owner", "alice",
		"--token", filepath.Join(t.TempDir(), "none"), "--dry-run", t.TempDir())
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "no IDTOKEN") {
		t.Errorf("missing token: %v %s", err, out)
	}
}
